"""Run one capture worker on a named device without changing device visibility."""

from std.sys import argv, stderr
from std.time import perf_counter_ns
from max.gpu.host import DeviceContext
from backend import GPU
from main import run
from options import Options


def main() raises:
    var args = argv()
    if len(args) < 3:
        raise Error(
            "Usage: ordinal DEVICE --backend gpu --stats [OPTIONS] FILE..."
        )
    var device = Int(args[1])
    var opt = Options(args[1:])
    if opt.backend != "gpu" or not opt.stats or device < 0:
        raise Error(
            "Select an accelerator ordinal and use --backend gpu --stats"
        )
    if opt.gpus == 2 and device != 0:
        raise Error("The shared capture starts on device 0")
    var start = perf_counter_ns()
    var gpu = GPU(DeviceContext(device)) if opt.gpus == 1 else GPU(
        2, opt.exchange
    )
    if Int(gpu.ctx.device().id) != device:
        raise Error("Requested device differs from active device")
    var begin = perf_counter_ns()
    run(opt, gpu)
    var end = perf_counter_ns()
    print("device_init_s", Float64(begin - start) / 1e9, file=stderr)
    print("ordinal", device, "begin_ns", begin, "end_ns", end, file=stderr)
