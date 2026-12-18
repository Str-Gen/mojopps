"""Rotate fresh subprocesses, warm the input, and report median wall and pipeline times."""

import argparse
import json
import subprocess
from pathlib import Path
from statistics import median
from time import perf_counter

ROOT = Path(__file__).resolve().parents[1]


def measure(args, backend, workers):
    rust = backend == "rust"
    cmd = [args.rust if rust else args.exe, "-f", args.features]
    if workers:
        cmd.extend(["--threads", str(workers)])
    if not rust:
        cmd.extend(["--backend", backend, "--stats"])
    if args.no_csv:
        cmd.extend(["--output", "none"])
    else:
        cmd.extend(["--header", "--output", "csv", "--export-path", "/dev/null"])
    start = perf_counter()
    p = subprocess.run(
        [*cmd, "pcap", *([args.capture] * args.copies)],
        stdout=subprocess.DEVNULL,
        stderr=subprocess.PIPE,
        text=True,
        check=True,
    )
    wall = perf_counter() - start
    if rust:
        return {"wall": wall}
    line = next(s for s in p.stderr.splitlines() if s.startswith("backend "))
    fields = line.split()
    row = dict(zip(fields[::2], fields[1::2]))
    for key in (
        "workers",
        "records",
        "packets",
        "rows",
        "lanes",
        "host_decoded",
        "gpu_packets",
        "files",
    ):
        row[key] = int(row[key])
    for key in ("seconds", "frame_s", "decode_s", "Mpps"):
        row[key] = float(row[key])
    return {"wall": wall, **row}


def bench(args):
    targets = args.backends
    if args.runs < 1 or not targets or targets[0] == "rust":
        raise ValueError("Start with a Mojo backend and request at least one measured run")
    if args.copies < 1 or (args.copies > 1 and "rust" in targets):
        raise ValueError("Multiple inputs per process require --backends cpu gpu")
    if args.no_csv and "rust" in targets:
        raise ValueError("Rust has no equivalent extraction-only mode")
    runs = {b: [] for b in targets}
    workers = args.threads
    counts = None
    for i in range(args.runs + 1):
        rotation = i % len(targets)
        for backend in targets[rotation:] + targets[:rotation]:
            sample = measure(args, backend, workers)
            if backend != "rust":
                workers = workers or sample["workers"]
                actual = tuple(sample[k] for k in ("records", "packets", "rows"))
                counts = counts or actual
                if actual != counts:
                    raise RuntimeError(f"{backend} counters changed from {counts} to {actual}")
                if args.require_gpu and backend == "gpu" and sample["reducer"] != "gpu":
                    raise RuntimeError("Some flow aggregation ran on the CPU")
            if i:
                runs[backend].append(sample)
    print(
        f"{args.capture.name} x {args.copies}, {workers} workers, {args.features}, "
        f"{'no CSV' if args.no_csv else 'CSV'}, medians of {args.runs}"
    )
    print(f"{counts[0]} records, {counts[1]} decoded, {counts[2]} rows")
    for backend, samples in runs.items():
        wall = median(x["wall"] for x in samples)
        summary = f"{backend:>4} wall {wall:.4f} s ({counts[1] / wall / 1e6:.2f} Mpps)"
        if backend != "rust":
            pipeline = median(x["seconds"] for x in samples)
            reducers = sorted({x["reducer"] for x in samples})
            summary += (
                f", pipeline {pipeline:.4f} s ({counts[1] / pipeline / 1e6:.2f} Mpps)"
                f", reducer {'/'.join(reducers)}"
            )
        print(summary)
    if args.json:
        with args.json.open("x") as f:
            json.dump(
                {
                    "capture": args.capture.name,
                    "features": args.features,
                    "copies": args.copies,
                    "csv": not args.no_csv,
                    "samples": runs,
                },
                f,
                indent=2,
            )


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("capture", type=Path)
    cli.add_argument("--exe", type=Path, default=ROOT / "build/mojopps")
    cli.add_argument(
        "--rust", type=Path, default=ROOT / "rf-offline-processing/target/release/rustiflow"
    )
    cli.add_argument("--threads", type=int)
    cli.add_argument(
        "--backends", choices=["cpu", "gpu", "rust"], nargs="+", default=["cpu", "gpu", "rust"]
    )
    cli.add_argument("--features", default="rustiflow")
    cli.add_argument("--runs", type=int, default=5)
    cli.add_argument("--copies", type=int, default=1, help="Independent inputs per invocation")
    cli.add_argument("--no-csv", action="store_true")
    cli.add_argument("--require-gpu", action="store_true")
    cli.add_argument("--json", type=Path, help="Store raw measured samples in a new file")
    options = cli.parse_args()
    options.exe = options.exe.resolve()
    options.rust = options.rust.resolve()
    bench(options)
