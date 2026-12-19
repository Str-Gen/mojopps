"""Run independent per-file requests with a single GPU backend."""

from std.pathlib import Path
from std.stat import S_ISFIFO
from std.sys import argv, stderr
from std.time import perf_counter
from backend import GPU
from main import run
from options import Options


def main() raises:
    var opt = Options(argv())
    if opt.backend != "gpu" or not opt.stats:
        raise Error("Use --backend gpu --stats")
    # Each call opens its output. Reopening redirected stdout would
    # truncate previous requests if stdout were a regular file.
    if opt.path != "/dev/null" and (
        opt.path != "/dev/stdout"
        or opt.projection.binary
        or not S_ISFIFO(Path(opt.path).stat().st_mode)
    ):
        raise Error("Choose /dev/null or pipe the output to a verifier")
    var paths = List[String]()
    swap(paths, opt.inputs)
    var start = perf_counter()
    var gpu = GPU(opt.gpus, opt.exchange)
    print("device_init_s", perf_counter() - start, file=stderr)
    var failure = Optional[Error]()
    for i in range(len(paths)):
        opt.inputs.clear()
        opt.inputs.append(paths[i])
        start = perf_counter()
        var ok = False
        try:
            # Fresh capture, flow state, clocks, output and counters.
            run(opt, gpu)
            ok = True
        except err:
            print("request_error", i, err, file=stderr)
            if not failure:
                failure = err^
        print(
            "request",
            i,
            "ok",
            Int(ok),
            "elapsed_s",
            perf_counter() - start,
            file=stderr,
        )
    if failure:
        raise failure.take()
