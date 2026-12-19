"""Opt-in wall timers with explicit device fences for bottleneck diagnosis."""

from std.sys import stderr
from std.time import perf_counter
from max.gpu.host import DeviceContext

comptime _STAGES = [
    StaticString("open"),
    "read",
    "prefetch",
    "index_setup",
    "inspect",
    "copy_meta",
    "verify",
    "decode",
    "host_index",
    "stage",
    "sketch",
    "reserve",
    "assign",
    "allocate_runs",
    "scatter",
    "counts",
    "reorder",
    "prepare_reduce",
    "core",
    "sides",
    "ordered",
    "close_runs",
    "reduce",
    "copy_results",
    "format",
    "write",
    "spill",
    "close",
]


def _index[name: StaticString]() -> Int:
    comptime for i in range(len(_STAGES)):
        comptime if _STAGES[i] == name:
            return i
    return -1


struct Stages(Movable):
    """Accumulate serialized phase times separately from overlapping runs.

    No fence or clock read occurs in this type without --profile. Index
    stage names at compile time so no strings enter the per-window loop.
    """

    var enabled: Bool
    var seconds: Array[Float64, len(_STAGES)]

    def __init__(out self, enabled: Bool = False):
        self.enabled = enabled
        self.seconds = Array[Float64, len(_STAGES)](fill=0)

    def now(self) -> Float64:
        return perf_counter() if self.enabled else 0

    def lap[name: StaticString](mut self, start: Float64) -> Float64:
        comptime i = _index[name]()
        comptime assert i >= 0, "Unknown stage"
        if not self.enabled:
            return 0
        var end = perf_counter()
        self.seconds[i] += end - start
        return end

    def wait[
        name: StaticString
    ](mut self, ctx: DeviceContext[], start: Float64) raises -> Float64:
        if self.enabled:
            ctx.synchronize()
        return self.lap[name](start)

    def add(mut self, other: Self):
        comptime for i in range(len(_STAGES)):
            self.seconds[i] += other.seconds[i]

    def show(self):
        if self.enabled:
            var message = String("stages")
            comptime for i in range(len(_STAGES)):
                comptime label = _STAGES[i]
                message.write(" ", label, "_s ", self.seconds[i])
            print(message, file=stderr)
