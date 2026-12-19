"""Check that the result writer leases the right storage through failure."""

from max.gpu.host import DeviceContext
from std.sys import size_of
from std.tempfile import TemporaryDirectory
from std.testing import assert_equal, assert_raises
from backend import Staging
from device import write_results
from export import Projection
from features import Detailed
from parquet import INTEGER, Output, RowBuffer
from profile import Stages
from reduce import Result
from schema import RUSTIFLOW


def main() raises:
    comptime Row = Result[Detailed]
    comptime stride = size_of[Row]()
    comptime capacity = 1024
    comptime n = 2049
    var ctx = DeviceContext()
    var other = DeviceContext(Int(ctx.device().id), api=ctx.api())
    var results = ctx.enqueue_create_buffer[.uint8](n * stride)
    results.enqueue_fill(0)
    var host = Staging[Row](ctx, capacity)
    var small = Staging[Row](ctx, capacity - 1)
    var wrong = Staging[Row](other, capacity)
    var csv = Projection(RUSTIFLOW, False, False, False)
    var stages = Stages(False)
    with TemporaryDirectory() as folder:
        var path = folder + "/rows"
        var file = Output(path, "", [], False, 1)
        for count in [-1, n + 1]:
            with assert_raises(contains="dimensions"):
                write_results[Detailed](
                    ctx, results, host, count, 1, csv, file, stages
                )
        with assert_raises(contains="capacity"):
            write_results[Detailed](
                ctx, results, small, n, 1, csv, file, stages
            )
        with assert_raises(contains="staging stream"):
            write_results[Detailed](
                ctx, results, wrong, n, 1, csv, file, stages
            )
        with assert_raises(contains="different stream"):
            write_results[Detailed](
                other, results, wrong, n, 1, csv, file, stages
            )
        write_results[Detailed](ctx, results, host, 0, 1, csv, file, stages)
        assert_equal(len(host.data), 0)
        file^.close()

        for turn in range(4):
            # Present CSV bytes to a numeric-only sink. Reject the first
            # half while the next half may still be copying onto the host.
            var bad = Output(path, "number", [INTEGER], True, 1)
            with assert_raises():
                write_results[Detailed](
                    ctx, results, host, n, 1, csv, bad, stages
                )
            with assert_raises(contains="already failed"):
                bad.write(RowBuffer())
            assert_equal(len(host.data), capacity)
            for i in range(capacity):
                host.data[i].cause = Int64(i + turn)
            ctx.synchronize()
            for i in range(capacity):
                assert_equal(host.data[i].cause, Int64(i + turn))
            # No retry of the invalid row group and no success footer.
            bad^.close()
            with open(path, "r") as saved:
                assert_equal(saved.read(), "PAR1")
        var good = Output(path, "", [], False, 1)
        write_results[Detailed](ctx, results, host, n, 1, csv, good, stages)
        good^.close()
        for i in range(capacity):
            assert_equal(host.data[i].cause, Int64(0))
    print("Result bounds, stream checks, interrupted copies and reuse passed")
