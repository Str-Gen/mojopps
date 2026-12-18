"""Allow workers to claim another independent task as soon as they finish."""

from std.atomic import Atomic
from max.algorithm import parallelize


@inline(.always)
def distribute[F: def(Int) -> None](work: F, count: Int, workers: Int):
    if workers == 1:
        for i in range(count):
            work(i)
        return
    if count <= workers:
        parallelize(work, count, count)
        return
    var next = Int64(workers)
    var ptr = Pointer(to=next)

    def run(w: Int) {imm}:
        var task = w
        while task < count:
            work(task)
            # Work items are independent. The counter only supplies unique
            # IDs and the synchronous join publishes all writes.
            task = Int(Atomic[Int64].fetch_add[ordering=.relaxed](ptr, 1))

    parallelize(run, workers, workers)
