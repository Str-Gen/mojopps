"""Rotate resilient tiled runs against the whole-file retry at revision 97a19a3."""

import argparse
import json
from pathlib import Path
import statistics
import tempfile

from families import digest
from run import check_stream, command, parse_stats, timed
from sweep import identity, variant


def plans(args):
    def make(path, tile=None):
        opts = dict(exe=path, gpu_memory_mib=args.memory, gpus=args.devices)
        if args.devices == 2:
            opts["gpu_exchange"] = "peer"
        if tile:
            opts.update(gpu_stream_keys=args.keys, gpu_tile_mib=tile)
        return variant(opts, args)

    yield "cpu", "cpu", make(args.previous)
    yield "resident", "gpu", make(args.previous)
    yield "retry", "gpu", make(args.previous, 512)
    for path in args.current:
        for tile in args.tiles:
            yield f"{path.name}_{tile}", "gpu", make(path, tile)


def benchmark(args, out):
    cases = {}
    for name, backend, opt in plans(args):
        if name in cases:
            raise ValueError(f"duplicate variant {name}")
        cases[name] = (backend, opt)
    plan = {k: dict(backend=backend, **identity(opt)) for k, (backend, opt) in cases.items()}
    print(json.dumps(dict(plan=plan, args=vars(args)), default=str), file=out, flush=True)
    reference = None
    for name, (backend, opt) in cases.items():
        sha = digest(opt, backend, args.scratch)
        reference = reference or sha
        if reference != sha:
            raise RuntimeError(f"Sorted CSV differs for {name} vs CPU")
        print(name, sha, flush=True)
    order = list(cases)
    values = {k: [] for k in order}
    for trial in range(args.runs + 1):
        for name in order:
            backend, opt = cases[name]
            log, sample = timed(command(opt, backend, opt.threads))
            stat = parse_stats(log)
            if (stat["records"] != args.records or stat["packets"] != args.records or
                    stat["rows"] != args.keys or stat["length_source"] != "wire"):
                raise RuntimeError(f"Wrong work in {name}: {stat}")
            if stat["gpu_packets"] + stat["host_packets"] != args.records:
                raise RuntimeError("Missing or repeated aggregation")
            if name == "retry":
                if "stream_rejected spill" not in log or stat["stream_files"] or stat["gpu_packets"]:
                    raise RuntimeError(f"Expected whole-file retry in {name}: {stat}")
            elif name == "resident":
                if not stat["gpu_packets"]:
                    raise RuntimeError("Resident comparator must use device aggregation")
            elif name != "cpu":
                check_stream(stat, opt)
            row = dict(name=name, trial=trial, sha=reference, **sample, **stat)
            print(json.dumps(row), file=out, flush=True)
            if trial:
                values[name].append(row)
        order = order[1:] + order[:1]
    print("variant median_s stdev_s wall_Mpps host_packets")
    for name, rows in values.items():
        wall = [r["wall"] for r in rows]
        print(name, round(statistics.median(wall), 4), round(statistics.stdev(wall), 4),
              round(args.records / 1e6 / statistics.median(wall), 2),
              {r["host_packets"] for r in rows})


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("capture", type=Path)
    cli.add_argument("jsonl", type=Path)
    cli.add_argument("previous", type=Path, help="97a19a3 executable")
    cli.add_argument("current", nargs="+", type=Path)
    cli.add_argument("--devices", type=int, choices=[1, 2], default=1)
    cli.add_argument("--threads", type=int, default=16)
    cli.add_argument("--keys", type=int, default=100_000)
    cli.add_argument("--memory", type=int, default=24576, help="MiB per device")
    cli.add_argument("--records", type=int, default=10_000_000)
    cli.add_argument("--tiles", type=int, nargs="+", default=[512, 128])
    cli.add_argument("--runs", type=int, default=7)
    cli.add_argument("--scratch", type=Path, default=Path(tempfile.gettempdir()))
    cli.set_defaults(io="pread", window_mib=16, output="csv", features="rustiflow", copies=1,
                     profile=False, length_source="wire", allow_spill=True)
    args = cli.parse_args()
    args.exe = args.previous
    if args.runs < 2 or min(args.tiles) < 1:
        cli.error("Use positive tile sizes and at least two measured runs")
    with args.jsonl.open("x") as stream:
        benchmark(args, stream)
