"""Rotate compiled GPU variants over identical inputs and preserve each trial."""

import argparse
import hashlib
import json
import os
import platform
from pathlib import Path
from statistics import median, stdev

from run import check_split, measure


def variant(spec, args):
    """Only allow independent performance knobs. Never vary the workload."""
    settings = dict(
        exe=str(args.exe), threads=args.threads, io=args.io, batch=None,
        window_mib=args.window_mib, gpu_partitions=None, gpu_memory_mib=None, gpu_stripes=None,
        gpu_stream_keys=None, gpu_tile_mib=None,
        gpus=1, gpu_routing=None, gpu_exchange=None, gpu_decode=None,
    )
    if extra := spec.keys() - settings.keys():
        raise ValueError(f"Unknown settings {sorted(extra)}")
    settings.update(spec)
    settings["exe"] = Path(settings["exe"]).resolve(strict=True)
    if settings["gpus"] not in (1, 2):
        raise ValueError("Select one or two devices")
    return argparse.Namespace(
        **settings, capture=args.capture, output=args.output, features=args.features,
        copies=args.copies, profile=args.profile, length_source=args.length_source,
        allow_spill=getattr(args, "allow_spill", False),
    )


def identity(options):
    path = options.exe
    return dict(
        **vars(options), executable_bytes=path.stat().st_size,
        sha256=hashlib.sha256(path.read_bytes()).hexdigest(),
    )


def check(row, gpus, allow_spill):
    records, packets, rows = (row[k] for k in ("records", "packets", "rows"))
    if not packets or packets > records or row["backend"] != "gpu":
        raise RuntimeError(f"Invalid accelerator sample {row}")
    aggregate = row["gpu_packets"]
    if not allow_spill and (row["reducer"] != "gpu" or aggregate != packets):
        raise RuntimeError(f"Host reduction in sample {row}")
    if gpus == 2:
        a, b = row["gpu0_packets"], row["gpu1_packets"]
        if min(a, b) <= 0 or a + b != aggregate:
            raise RuntimeError(f"Bad device split {a} + {b} vs {aggregate}")
    return records, packets, rows


def main():
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("capture", type=Path)
    cli.add_argument("variants", type=Path, help="JSON object of named option overrides")
    cli.add_argument("--jsonl", type=Path, required=True, help="New checkpoint file")
    cli.add_argument("--exe", type=Path, default=Path("build/mojopps"))
    cli.add_argument("--threads", type=int, default=16)
    cli.add_argument("--window-mib", type=int, default=16)
    cli.add_argument("--io", default="auto")
    cli.add_argument("--features", default="rustiflow")
    cli.add_argument("--length-source", choices=["captured", "wire"], default="captured")
    cli.add_argument("--output", choices=("none", "csv", "parquet"), default="csv")
    cli.add_argument("--copies", type=int, default=1)
    cli.add_argument("--runs", type=int, default=5, help="Repetitions after one warm-up per variant")
    cli.add_argument("--profile", action="store_true")
    cli.add_argument("--allow-spill", action="store_true")
    args = cli.parse_args()
    specs = json.loads(args.variants.read_text())
    if not specs or args.copies < 1 or args.runs < 2:
        cli.error("Supply variants, a positive copy count and at least two measured runs")
    options = {k: variant(v, args) for k, v in specs.items()}
    plan = {k: identity(v) for k, v in options.items()}
    order = list(plan)
    samples = {k: [] for k in order}
    expected = None
    with args.jsonl.open("x") as stream:
        metadata = dict(
            plan=plan, capture_bytes=args.capture.stat().st_size, system=platform.platform(),
            affinity=sorted(os.sched_getaffinity(0)) if hasattr(os, "sched_getaffinity") else None,
            runs=args.runs, allow_spill=getattr(args, "allow_spill", False),
        )
        print(json.dumps(metadata, default=str), file=stream, flush=True)
        for trial in range(args.runs + 1):
            for name in order:
                opt = options[name]
                row = measure(opt, "gpu", opt.threads)
                count = check(row, opt.gpus, args.allow_spill)
                if opt.gpu_routing == "split":
                    check_split(row, opt.gpu_decode)
                expected = expected or count
                if count != expected:
                    raise RuntimeError(f"{name} performed different work {count} vs {expected}")
                print(json.dumps(dict(trial=trial, name=name, **row)), file=stream, flush=True)
                if trial:
                    samples[name].append(row)
            order = order[1:] + order[:1]
    print("variant  median_s  stdev_s   wall_Mpps   pipeline_Mpps")
    for name, rows in samples.items():
        times = [r["wall"] for r in rows]
        wall = median(times)
        core = median(r["seconds"] for r in rows)
        rate = expected[1] / 1e6
        print(f"{name:12} {wall:.4f} {stdev(times):.4f} {rate/wall:.2f} {rate/core:.2f}")


if __name__ == "__main__":
    main()
