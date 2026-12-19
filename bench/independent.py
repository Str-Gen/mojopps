"""Measure independent files, sequential processing and split GPU ownership."""

import argparse
import hashlib
import json
import math
import os
import subprocess
import sys
from collections import defaultdict
from contextlib import ExitStack
from pathlib import Path
from statistics import median, stdev
from tempfile import TemporaryFile
from time import perf_counter_ns

if __package__:
    from .run import check_stream, parse_stats
else:
    from run import check_stream, parse_stats


def configurations(args):
    """Each tuple specifies first device, GPU count, threads and input copies."""
    one = (0, 1, args.threads, 1)
    plans = {"single": [one], "pair": [one, (1, 1, args.threads, 1)]}
    if args.routed_keys:
        total = 2 * args.threads
        plans.update(
            sequential=[(0, 1, total, 2)],
            one=[(0, 1, total, 1)],
            routed=[(0, 2, total, 1)],
            routed_twice=[(0, 2, total, 2)],
        )
    return plans


def launch(args, spec):
    device, gpus, threads, copies = spec
    cmd = [args.worker, device] if args.worker else [args.exe]
    cmd += [
        "--backend", "gpu", "--stats", "--threads", threads,
        "--window-mib", args.window_mib, "--io", args.io,
        "--length-source", args.length_source, "-f", args.features,
        "-o", args.output, "--export-path", os.devnull,
    ]
    if args.output != "none":
        cmd.append("--header")
    if args.gpu_stream_keys:
        cmd += ["--gpu-stream-keys", args.routed_keys if gpus == 2 else args.gpu_stream_keys]
    if gpus == 2:
        cmd += ["--gpus", 2, "--gpu-exchange", args.exchange]
    for key in ("gpu_memory_mib", "gpu_tile_mib", "batch"):
        if v := getattr(args, key):
            cmd += ["--" + key.replace("_", "-"), v]
    env = None if args.worker else dict(os.environ, CUDA_VISIBLE_DEVICES=args.visible[device])
    return list(map(str, cmd + [args.capture] * copies)), env


def validate(args, spec, log):
    stats = parse_stats(log)
    if args.worker:
        line, = [s for s in log.splitlines() if s.startswith("ordinal ")]
        fields = line.split()
        if fields[::2] != ["ordinal", "begin_ns", "end_ns"]:
            raise RuntimeError("Unexpected worker timing fields")
        stats.update(dict(zip(fields[::2], map(int, fields[1::2]), strict=True)))
    check_sample(args, spec, stats)
    return stats


def check_sample(args, spec, stats):
    device, gpus, threads, copies = spec
    if (stats["backend"] != "gpu" or stats["reducer"] != "gpu" or
            not 0 < stats["gpu_packets"] == stats["packets"] <= stats["records"] or
            stats["workers"] != threads or stats["files"] != copies or
            stats.get("length_source", "captured") != args.length_source):
        raise RuntimeError(f"Different worker or reduction path for {spec} {stats}")
    if args.gpu_stream_keys:
        plan = argparse.Namespace(
            gpus=gpus, threads=threads, gpu_exchange=args.exchange if gpus == 2 else None,
            gpu_stream_keys=args.routed_keys if gpus == 2 else args.gpu_stream_keys,
        )
        check_stream(stats, plan)
        if stats["gpu0_packets"] + stats["gpu1_packets"] != stats["gpu_packets"]:
            raise RuntimeError("Device packet sum disagrees with aggregation")
        if gpus == 1 and (stats["gpu1_packets"] or stats["peer_bytes"] or
                          stats["staged_exchange_bytes"]):
            raise RuntimeError("Unexpected second owner for independent input")
    if args.worker and (stats["ordinal"] != device or stats["end_ns"] <= stats["begin_ns"]):
        raise RuntimeError("Invalid reported device or interval")


def intervals(samples):
    start = min(s["begin_ns"] for s in samples)
    stop = max(s["end_ns"] for s in samples)
    overlap = 0
    if len(samples) > 1:
        overlap = max(0, min(s["end_ns"] for s in samples) - max(s["begin_ns"] for s in samples))
    return start, stop, overlap


def measure(args, jobs):
    # A slow child cannot fill a pipe and block the sibling's wait.
    with ExitStack() as stack:
        logs = [stack.enter_context(TemporaryFile()) for _ in jobs]
        commands = [launch(args, spec) for spec in jobs]
        children, resources = [], []
        start = perf_counter_ns()
        try:
            for (cmd, env), log in zip(commands, logs, strict=True):
                children.append(subprocess.Popen(cmd, env=env, stderr=log, stdout=subprocess.DEVNULL))
            for child in children:
                _, status, usage = os.wait4(child.pid, 0)
                child.returncode = os.waitstatus_to_exitcode(status)
                resources.append(dict(user_s=usage.ru_utime, system_s=usage.ru_stime,
                                      peak_rss_bytes=usage.ru_maxrss *
                                      (1 if sys.platform == "darwin" else 1024)))
            stop = perf_counter_ns()
        finally:
            for child in children:
                if child.poll() is None:
                    child.kill()
                    child.wait()
        samples = []
        for child, log, spec, usage in zip(children, logs, jobs, resources, strict=True):
            log.seek(0)
            raw = log.read().decode(errors="replace")
            if child.returncode:
                raise RuntimeError(f"Child exited with {child.returncode}\n{raw}")
            samples.append({**validate(args, spec, raw), **usage})
    result = dict(wall=(stop - start) / 1e9, samples=samples)
    if args.worker:
        # The native workers share a monotonic clock. Include any skew in
        # first touch and tail work between the first and last pipeline.
        first, last, common = intervals(samples)
        if not start <= first < last <= stop:
            raise RuntimeError("Inconsistent clocks between worker processes")
        result["span_s"] = (last - first) / 1e9
        result["overlap_s"] = common / 1e9
    return result


def per_input(sample):
    fields = ("records", "packets", "rows")
    copies = sample["files"]
    if copies <= 0 or any(sample[k] % copies for k in fields):
        raise RuntimeError("Unequal work between input copies")
    return tuple(sample[k] // copies for k in fields)


def summarize_workers(report):
    """Recheck the rotated measurements and keep each scaling comparison explicit."""
    opts = {"worker": None, "routed_keys": None, **report["options"]}
    args = argparse.Namespace(**opts)
    # Only the commands are reconstructed. No saved device identifier
    # or environment is needed to check the visible-device variant.
    args.visible = ["0", "1"]
    plans = configurations(args)
    if args.runs < 2 or any(report[k].keys() != plans.keys()
                           for k in ("runs", "commands", "warmup")):
        raise ValueError("Incomplete independent capture report")
    counts = None
    cases = {}
    for name, specs in plans.items():
        runs = report["runs"][name]
        if (len(runs) != args.runs or
                report["commands"][name] != [launch(args, spec)[0] for spec in specs]):
            raise ValueError(f"Incomplete or inconsistent commands for {name}")
        for sample in [report["warmup"][name], *runs]:
            wall = sample["wall"]
            if not math.isfinite(wall) or wall <= 0:
                raise ValueError("Invalid elapsed time")
            for spec, child in zip(specs, sample["samples"], strict=True):
                check_sample(args, spec, child)
                counts = counts or per_input(child)
                if per_input(child) != counts:
                    raise ValueError("Unequal input work")
            if args.worker:
                first, last, common = intervals(sample["samples"])
                if (sample["span_s"] != (last - first) / 1e9 or
                        sample["overlap_s"] != common / 1e9 or sample["span_s"] > wall):
                    raise ValueError("Inconsistent worker clocks")
        packets = sum(child["packets"] for child in runs[0]["samples"])
        times = [s["wall"] for s in runs]
        result = dict(packets=packets, wall_s=median(times), wall_sd_s=stdev(times),
                      wall_Mpps=packets / median(times) / 1e6)
        if args.worker:
            spans = [s["span_s"] for s in runs]
            result.update(span_s=median(spans), span_sd_s=stdev(spans),
                          overlap_s=median(s["overlap_s"] for s in runs),
                          span_Mpps=packets / median(spans) / 1e6)
        cases[name] = result
    comparisons = dict(weak=("single", "pair"))
    if args.routed_keys:
        comparisons.update(one_file=("one", "routed"),
                           two_independent=("sequential", "pair"),
                           two_routed=("sequential", "routed_twice"))
    efficiency = {}
    for name, (base, pair) in comparisons.items():
        efficiency[name] = {
            rate: cases[pair][rate + "_Mpps"] / (2 * cases[base][rate + "_Mpps"])
            for rate in (("wall", "span") if args.worker else ("wall",))
        }
    return dict(cases=cases, efficiency=efficiency)


def main():
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("capture", type=Path)
    tools = cli.add_mutually_exclusive_group()
    tools.add_argument("--exe", type=Path, default=Path("build/mojopps"))
    tools.add_argument("--worker", type=Path, help="Native ordinal worker, keep both GPUs visible")
    cli.add_argument("--threads", type=int, default=16, help="Workers per independent device")
    cli.add_argument("--window-mib", type=int, default=32)
    cli.add_argument("--io", default="auto")
    cli.add_argument("--batch", type=int)
    cli.add_argument("--gpu-stream-keys", type=int)
    cli.add_argument("--gpu-memory-mib", type=int)
    cli.add_argument("--gpu-tile-mib", type=int)
    cli.add_argument("--routed-keys", type=int, help="Also test one or two files on two owners")
    cli.add_argument("--exchange", choices=("peer", "staged", "auto"), default="peer")
    cli.add_argument("--features", default="rustiflow")
    cli.add_argument("--length-source", choices=("captured", "wire"), default="captured")
    cli.add_argument("--output", choices=["none", "csv", "parquet"], default="csv")
    cli.add_argument("--runs", type=int, default=7)
    cli.add_argument("--json", type=Path, required=True)
    args = cli.parse_args()
    args.visible = [] if args.worker else os.getenv("CUDA_VISIBLE_DEVICES", "0,1").split(",")
    if not args.worker and (len(args.visible) != 2 or not all(args.visible) or len(set(args.visible)) != 2):
        cli.error("Expose exactly two distinct devices")
    if args.routed_keys and not (args.worker and args.gpu_stream_keys):
        cli.error("--routed-keys requires --worker and --gpu-stream-keys")
    if args.runs < 2 or not 1 <= args.threads <= (128 if args.routed_keys else 256):
        cli.error("Choose at least two trials and a valid worker count")
    for value in (args.window_mib, args.gpu_stream_keys, args.gpu_tile_mib,
                  args.gpu_memory_mib, args.routed_keys, args.batch):
        if value is not None and value <= 0:
            cli.error("Sizes must be positive")
    plans = configurations(args)
    options = vars(args).copy()
    options.pop("visible")  # Do not record device UUIDs.
    options.pop("exe" if args.worker else "worker")
    program = args.worker or args.exe
    report = dict(options=options, sha256=hashlib.sha256(program.read_bytes()).hexdigest(),
                  commands={k: [launch(args, s)[0] for s in jobs] for k, jobs in plans.items()},
                  warmup={}, runs=defaultdict(list))
    counts = None
    with args.json.open("x") as stream:
        names = list(plans)
        for trial in range(1 + args.runs):
            for name in names:
                sample = measure(args, plans[name])
                for stats in sample["samples"]:
                    actual = per_input(stats)
                    counts = counts or actual
                    if counts != actual:
                        raise RuntimeError(f"Different work: {actual} vs {counts}")
                if trial:
                    report["runs"][name].append(sample)
                else:
                    report["warmup"][name] = sample
            names = names[1:] + names[:1]
            stream.seek(0)
            json.dump(report, stream, default=str, indent=2)
            stream.truncate()
            stream.flush()
    for name, runs in report["runs"].items():
        times = [r["wall"] for r in runs]
        total = sum(s["packets"] for s in runs[0]["samples"])
        print(name, f"{median(times):.5f} ± {stdev(times):.5f} s",
              f"{total / median(times) / 1e6:.2f} Mpps")


if __name__ == "__main__":
    main()
