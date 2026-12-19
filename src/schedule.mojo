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


def try_pair[F: def(Int) raises -> Bool](work: F) raises -> Bool:
    """Finish both independent tasks before propagating errors or refusals."""
    var accepted = Array[Bool, 2](fill=False)
    var failures: Array[Optional[Error], 2] = [None, None]
    var done = accepted.unsafe_ptr()
    var errors = failures.unsafe_ptr()

    def run(i: Int) {imm}:
        # SAFETY: each task writes only its own slot. Both arrays and
        # all borrowed captures remain live until the synchronous join.
        try:
            done.unsafe_offset(i)[] = work(i)
        except err:
            errors.unsafe_offset(i)[] = err^

    parallelize(run, 2, 2)
    for i in range(2):
        if failures[i]:
            raise failures[i].take()
    return accepted[0] and accepted[1]
