"""Read and validate a contiguous range before publishing any flow."""

from std.sys import size_of
from std.time import perf_counter
from max.gpu.host import DeviceContext
from backend import GPU, Staging
from capture import Frame, Reader, Tick
from exchange import Buffer
from flywheel import FileWindows
from framing import try_window
from packet import Packet
from profile import Stages


@fieldwise_init
struct ReadPlan(TrivialRegisterPassable):
    var limit: Int
    var budget: Int
    var batch: Int
    var workers: Int
    var scan: Int64
    var auto: Bool


struct Fragment(Movable):
    """Own the initialized packet prefix and all local capture events."""

    var packets: Buffer
    var ticks: List[Tick]
    var end: Int
    var last: Int64
    var next_scan: Int64
    var truncated: Bool
    var records: Int
    var largest_batch: Int
    var staged: Int
    var indexed: Int
    var read_time: Float64
    var decode_time: Float64
    var stages: Stages

    def __init__(out self, ctx: DeviceContext[], profile: Bool) raises:
        self.packets = ctx.enqueue_create_buffer[.uint8](size_of[Packet]())
        self.ticks = []
        self.end = 0
        self.last = 0
        self.next_scan = 0
        self.truncated = False
        self.records = 0
        self.largest_batch = 0
        self.staged = 0
        self.indexed = 0
        self.read_time = 0
        self.decode_time = 0
        self.stages = Stages(profile)

    def read(
        mut self,
        gpu: GPU,
        mut file: FileWindows,
        plan: ReadPlan,
        first: Int,
        stop: Int,
    ) raises -> Bool:
        """Read complete records whose headers start before the aligned stop."""
        comptime stride = size_of[Packet]()
        var reader = Reader(file)
        var limit = plan.limit
        var budget = plan.budget
        if first or stop < file.size:
            if not reader.can_segment() or file.method == "mmap":
                return False
        if first:
            reader.pos = first
            # The predecessor's scan threshold is unknown until both reads
            # complete. Resolve it from the validated timestamps at the join.
            reader.next_scan = Int64.max
        var storage = Staging[Frame](gpu.ctx, min(limit, plan.batch))
        ref frames = storage.data
        var staging = List[Packet]()
        var dense = False
        while reader.pos < stop:
            var base = reader.pos
            var now = perf_counter()
            if dense:
                if self.stages.enabled:
                    file.select(base)
                    _ = self.stages.lap["read"](now)
                var upload = self.stages.now()
                file.prefetch(base)
                _ = self.stages.wait["prefetch"](gpu.ctx, upload)
                if reader.can_segment() and plan.scan:
                    var count = try_window(
                        gpu.ctx,
                        file,
                        reader,
                        self.packets,
                        min(limit, plan.batch),
                        self.records,
                        plan.scan,
                        self.ticks,
                        self.stages,
                    )
                    if count:
                        self.indexed += count
                        self.records += count
                        self.largest_batch = max(self.largest_batch, count)
                        self.decode_time += perf_counter() - now
                        continue
            var host_start = self.stages.now()
            try:
                reader.fill(
                    file,
                    frames,
                    min(plan.batch, limit),
                    plan.scan,
                    plan.workers,
                )
            except:
                # Replay on the streaming path to export the valid prefix.
                return False
            _ = self.stages.lap["host_index"](host_start)
            self.read_time += perf_counter() - now
            if self.records + len(frames) > limit:
                return False
            if len(frames):
                for tick in reader.ticks:
                    self.ticks.append(Tick(tick.index + self.records, tick.ts))
                now = perf_counter()
                var needed = self.records + len(frames)
                if needed * stride > len(self.packets):
                    # Estimate from validated records, grow geometrically if
                    # later records are shorter. Never trust a sampled count.
                    var estimate = (stop - first) // max(
                        1, (reader.pos - first) // needed
                    )
                    # Avoid filling the device only to replay a clearly oversized
                    # file. The estimate affects scheduling, never record validity.
                    if estimate > limit + limit // 4:
                        if needed >= 65536 or reader.pos - first >= 8 << 20:
                            return False
                        estimate = min(estimate, 65536)
                    # Resize only if both allocations fit. A good first estimate
                    # no longer reserves a duplicate of the whole capture.
                    var room = min(
                        limit, (budget - len(self.packets)) // stride
                    )
                    if room < needed:
                        return False
                    var capacity = min(
                        room,
                        max(
                            needed,
                            max(
                                2 * len(self.packets) // stride,
                                estimate + estimate // 8,
                            ),
                        ),
                    )
                    var larger = gpu.ctx.enqueue_create_buffer[DType.uint8](
                        capacity * stride
                    )
                    if self.records:
                        var used = self.records * stride
                        gpu.ctx.enqueue_copy(
                            larger.create_sub_buffer[DType.uint8](0, used),
                            self.packets.create_sub_buffer[DType.uint8](
                                0, used
                            ),
                        )
                    self.packets = larger^
                var dst = self.packets.create_sub_buffer[DType.uint8](
                    self.records * size_of[Packet](),
                    len(frames) * size_of[Packet](),
                )
                # SAFETY: the window is validated and the copy finishes before refill.
                var host_count = gpu.stage(
                    file,
                    base,
                    frames,
                    dst,
                    staging,
                    plan.workers,
                )
                _ = self.stages.lap["stage"](now)
                dense = host_count == 0
                if (
                    not self.records
                    and host_count >= 1024
                    and plan.auto
                    and not first
                    and stop == file.size
                    and reader.pos < file.size
                ):
                    # The host can skip payload pages when gathering sparse
                    # headers. Reuse this descriptor and the current position.
                    file.use_mapping()
                self.staged += host_count
                self.records += len(frames)
                self.largest_batch = max(self.largest_batch, len(frames))
                self.decode_time += perf_counter() - now
            if reader.truncated:
                break
        self.end = reader.pos
        self.last = reader.last
        self.next_scan = reader.next_scan
        self.truncated = reader.truncated
        return True
