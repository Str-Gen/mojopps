"""Private device state for a bounded, single-pass flow transaction."""

from std.bit import next_power_of_two
from std.math import ceildiv
from std.sys import is_defined, size_of
from std.traits import is_trivially_deinitable, is_trivially_copyable
from max.gpu.host import DeviceContext, DeviceBuffer
from backend import Staging
from capture import Tick
from continuation import (
    Saved,
    FRESH,
    PARTIAL,
    REJECTED,
    side_runs,
    continue_runs,
    close_tile,
    CLOSE_LANES,
    SHORT,
    LONG,
    WORDS,
    KEYS,
    ERROR,
    LARGE,
)
from device import Runs, BLOCK, RecordSet, write_results
from exchange import Buffer
from features import Detailed
from group import RUN_WORDS
from history import Interval
from options import Options
from packet import Packet
from parquet import Output
from profile import Stages
from reduce import Result
from session import Metrics, Policy


struct Layout[M: Metrics](TrivialRegisterPassable):
    """Sizes per owner. All arithmetic precedes allocation."""

    var keys: Int
    var slots: Int
    var rows: Int
    var pages: Int
    var intervals: Int
    var fixed: Int

    def __init__(out self, keys: Int, discard: Bool):
        # No destructor runs in the device byte arena. Copies of either
        # record must never duplicate ownership of a heap allocation.
        comptime assert is_trivially_deinitable[Saved[Self.M]]
        comptime assert is_trivially_copyable[Saved[Self.M]]
        comptime assert is_trivially_deinitable[Result[Self.M]]
        comptime assert is_trivially_copyable[Result[Self.M]]
        self.keys = keys
        self.slots = Int(next_power_of_two(UInt32(keys * 2)))
        self.rows = 0 if discard else 2 * keys
        self.pages = 0
        self.intervals = 1
        comptime if Self.M == Detailed:
            self.pages = min(keys, max(32, keys // 128))
            self.intervals = (
                2 * SHORT * keys + 2 * LONG * self.pages
            ) * size_of[Interval]()
        self.fixed = (
            (WORDS + 1 + self.slots) * size_of[UInt32]()
            + (size_of[Packet]() + size_of[Saved[Self.M]]()) * keys
            + self.intervals
            + max(1, self.rows * size_of[Result[Self.M]]())
        )

    def table(self) -> Int:
        return (RUN_WORDS + 3 * self.slots) * size_of[UInt32]()

    def fits(self, storage: Int, n: Int, events: Int, available: Int) -> Bool:
        # Temporary arrays in Runs, plus the captured packet store and
        # scan timestamps. Leave room for one dummy byte on empty scans.
        var need = storage + self.table() + n * (4 * size_of[UInt32]() + 1)
        return need + max(1, events * size_of[Tick]()) <= available


struct Ledger[M: Metrics](Movable):
    """One persistent table per owner. No row escapes before the last tile."""

    var shape: Layout[Self.M]
    var slots: DeviceBuffer[.uint32]
    var keys: Buffer
    var states: Buffer
    var scratch: Buffer
    var control: DeviceBuffer[.uint32]
    var rows: DeviceBuffer[.uint32]
    var results: Buffer
    var known: Int
    var promoted: Int
    var candidates: Int
    var grouped: Int
    var separated: Int
    var partial: Int
    var emitted: Int

    def __init__(out self, ctx: DeviceContext[], shape: Layout[Self.M]) raises:
        self.shape = shape
        self.known = 0
        self.promoted = 0
        self.candidates = 0
        self.grouped = 0
        self.separated = 0
        self.partial = 0
        self.emitted = 0
        self.slots = ctx.enqueue_create_buffer[.uint32](shape.slots)
        self.keys = ctx.enqueue_create_buffer[.uint8](
            shape.keys * size_of[Packet]()
        )
        self.states = ctx.enqueue_create_buffer[.uint8](
            shape.keys * size_of[Saved[Self.M]]()
        )
        self.scratch = ctx.enqueue_create_buffer[.uint8](shape.intervals)
        self.control = ctx.enqueue_create_buffer[.uint32](WORDS)
        self.rows = ctx.enqueue_create_buffer[.uint32](1)
        self.results = ctx.enqueue_create_buffer[.uint8](
            max(1, shape.rows * size_of[Result[Self.M]]())
        )
        self.slots.enqueue_fill(0)
        # A later kernel may copy a whole Flow from Saved, including
        # alignment padding omitted by the field stores in continue_runs.
        self.states.enqueue_fill(0)
        self.control.enqueue_fill(0)
        self.rows.enqueue_fill(0)
        if shape.rows:
            # Result padding crosses the DMA boundary with the numeric fields.
            self.results.enqueue_fill(0)

    def advance(
        mut self,
        ctx: DeviceContext[],
        runs: Runs,
        data: RecordSet,
        last: Int64,
        final: Bool,
        policy: Policy,
        mut stages: Stages,
    ) raises:
        var start = stages.now()
        var count = len(data.ticks)
        var scans = ctx.enqueue_create_buffer[.uint8](
            max(1, count * size_of[Tick]())
        )
        if count:
            # SAFETY: the owner lends these local scan positions only
            # until the upload completes. No pointer enters Saved.
            ctx.enqueue_copy(
                scans, data.ticks.unsafe_ptr().unsafe_bitcast[UInt8]()
            )
            ctx.synchronize()
        if not self.shape.rows:
            # Count mode accumulates per-tile counts into a host Int.
            self.rows.enqueue_fill(0)
        start = stages.wait["prepare_reduce"](ctx, start)
        comptime stride = size_of[Saved[Self.M]]()
        self.candidates = 0
        self.grouped += runs.distinct
        if runs.distinct:
            # Grouping released two n-word arrays, enough for two
            # mapping words per regular run. resume has consumed every
            # spill tag. Reuse its n bytes for directions, one bit per
            # packet within each disjoint range of runs.order.
            var routed = runs.spill.copy()
            var mapping = runs.totals.copy()
            var split = False
            comptime if Self.M == Detailed:
                split = (
                    not is_defined["MOJOPPS_ORDERED_RUNS"]()
                    and self.shape.keys < Int(FRESH)
                    and not policy.early
                )
                if split:
                    mapping = ctx.enqueue_create_buffer[.uint32](
                        2 * runs.distinct
                    )
                    self.candidates = runs.distinct
                    self.control.create_sub_buffer[.uint32](
                        REJECTED, 2
                    ).enqueue_fill(0)
            comptime for turn in range(2 if Self.M == Detailed else 1):
                comptime fast = Self.M == Detailed and turn == 0
                if not fast or split:
                    var part = stages.now()
                    ctx.enqueue_function[continue_runs[Self.M, stride, fast]](
                        data.packets,
                        runs.order,
                        runs.groups,
                        runs.counts,
                        runs.starts,
                        scans,
                        self.slots,
                        self.keys,
                        self.states,
                        self.scratch,
                        self.control,
                        self.results,
                        self.rows,
                        mapping,
                        routed,
                        UInt32(split),
                        UInt32(runs.distinct),
                        UInt32(count),
                        UInt32(self.known),
                        UInt32(self.shape.keys),
                        UInt32(self.shape.slots - 1),
                        UInt32(self.shape.pages),
                        UInt32(self.shape.rows),
                        policy.active,
                        policy.idle,
                        policy.early,
                        grid_dim=ceildiv(runs.distinct, BLOCK),
                        block_dim=BLOCK,
                    )
                    comptime if not fast:
                        _ = stages.wait["ordered"](ctx, part)
                    comptime if fast:
                        part = stages.wait["core"](ctx, part)
                        ctx.enqueue_function[side_runs](
                            data.packets,
                            runs.order,
                            runs.groups,
                            routed,
                            runs.starts,
                            mapping,
                            self.states,
                            UInt32(runs.distinct),
                            grid_dim=ceildiv(2 * runs.distinct, BLOCK),
                            block_dim=BLOCK,
                        )
                        _ = stages.wait["sides"](ctx, part)
        # Newly bound long runs are absent from runs.distinct, but still
        # own rows. Include them even on the first and only tile.
        var upper = min(
            self.known + runs.distinct + runs.long_keys, self.shape.keys
        )
        if upper and (count or final):
            var stamp = stages.now()
            # Most non-final sweeps close very few sessions. Reserve
            # cooperative copies for large, dense results at shutdown.
            comptime wide = Self.M == Detailed and CLOSE_LANES > 1 and not is_defined[
                "MOJOPPS_SCALAR_CLOSE"
            ]()
            var share = wide and final and self.shape.rows != 0
            comptime for turn in range(2 if wide else 1):
                comptime lanes = CLOSE_LANES if turn else 1
                comptime assert BLOCK % lanes == 0
                if share == Bool(turn):
                    ctx.enqueue_function[close_tile[Self.M, stride, lanes]](
                        self.states,
                        self.control,
                        scans,
                        self.results,
                        self.rows,
                        UInt32(self.shape.rows),
                        UInt32(count),
                        last,
                        UInt32(final),
                        policy.active,
                        policy.idle,
                        policy.early,
                        grid_dim=ceildiv(upper, BLOCK // lanes),
                        block_dim=BLOCK,
                    )
            _ = stages.wait["close_runs"](ctx, stamp)
        _ = stages.wait["reduce"](ctx, start)

    def collect(mut self, ctx: DeviceContext[]) raises -> Int:
        var info = List[UInt32](unsafe_uninit_length=WORDS)
        var rows: UInt32 = 0
        try:
            ctx.enqueue_copy(info.unsafe_ptr(), self.control)
            ctx.enqueue_copy(Pointer(to=rows), self.rows)
        finally:
            ctx.synchronize()
        if info[ERROR]:
            return Int(info[ERROR])
        if self.candidates:
            # collect() waits for all passes. Only this tile's eligible
            # launches reset the counter, so ignore it on all other tiles.
            if (
                info[PARTIAL] > info[REJECTED]
                or Int(info[REJECTED]) > self.candidates
            ):
                raise Error("Invalid fallback run count")
            self.partial += Int(info[PARTIAL])
            self.separated += self.candidates - Int(info[REJECTED])
            self.candidates = 0
        self.known = Int(info[KEYS])
        self.promoted = Int(info[LARGE])
        if self.shape.rows:
            if Int(rows) > self.shape.rows:
                return 3
            self.emitted = Int(rows)
        else:
            self.emitted += Int(rows)
        return 0

    def publish(
        self,
        ctx: DeviceContext[],
        opt: Options,
        mut file: Output,
        mut stages: Stages,
    ) raises:
        if self.emitted and self.shape.rows:
            var host = Staging[Result[Self.M]](
                ctx, min(self.emitted, opt.workers * 1024)
            )
            write_results[Self.M](
                ctx,
                self.results,
                host,
                self.emitted,
                opt.workers,
                opt.projection,
                file,
                stages,
            )
