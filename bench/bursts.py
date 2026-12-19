"""Rotate fresh CLI processes, one combined output and independent warm requests."""

import argparse
import hashlib
import json
import os
import platform
from pathlib import Path
from statistics import median, stdev

from run import check_stream, parse_stats, timed


def execute(args, mode, paths):
    program = args.requests if mode == "requests" else args.exe
    cmd = [program, "--stats", "--backend", "gpu", "--length-source", "wire", "-f",
           "rustiflow", "--header", "--output", "csv", "--export-path", os.devnull, "--io",
           "pread", "--window-mib", str(args.window_mib), "--threads", str(args.threads),
           "--gpu-memory-mib", str(args.gpu_memory_mib), "--gpu-tile-mib", str(args.gpu_tile_mib),
           "--gpu-stream-keys", str(args.gpu_stream_keys), "--gpus", str(args.gpus),
           "--gpu-exchange", args.gpu_exchange, "--", *paths]
    log, resources = timed(cmd)
    rows = []
    initialized = []
    durations = []
    for line in log.splitlines():
        if line.startswith("device_init_s "):
            initialized.append(float(line.split()[1]))
        if line.startswith("backend "):
            row = parse_stats(line)
            check_stream(row, args)
            if row["length_source"] != "wire" or row["backend"] != "gpu":
                raise RuntimeError(f"Unexpected execution mode: {row}")
            rows.append(row)
        if line.startswith("request "):
            _, i, marker, ok, label, duration = line.split()
            if (int(i), marker, ok, label) != (len(durations), "ok", "1", "elapsed_s"):
                raise RuntimeError(f"Request failed: {line}")
            durations.append(float(duration))
    separate = mode == "requests"
    if (len(initialized) != 1 or len(rows) != (len(paths) if separate else 1)
            or len(durations) != (len(paths) if separate else 0)
            or any(r["files"] != (1 if separate else len(paths)) for r in rows)):
        raise RuntimeError("Missing or repeated request, initialization or report")
    return dict(**resources, device_init_s=initialized[0], stats=rows,
                request_s=durations, cmd=cmd)


def sample(args, mode):
    captures = args.captures * args.copies
    groups = [[path] for path in captures] if mode == "fresh" else [captures]
    runs = [execute(args, mode, group) for group in groups]
    rows = [r for result in runs for r in result["stats"]]
    return dict(
        name=mode, runs=runs,
        **{key: sum(run[key] for run in runs)
           for key in ("wall", "device_init_s", "user_s", "system_s")},
        peak_rss_bytes=max(run["peak_rss_bytes"] for run in runs),
        **{key: sum(r[key] for r in rows)
           for key in ("files", "records", "packets", "rows", "seconds")},
    )


def main():
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("captures", nargs="+", type=Path)
    cli.add_argument("--exe", type=Path, default=Path("build/mojopps"))
    cli.add_argument("--requests", type=Path, default=Path("build/requests"))
    cli.add_argument("--jsonl", required=True, type=Path)
    cli.add_argument("--copies", type=int, default=1)
    cli.add_argument("--runs", type=int, default=7)
    cli.add_argument("--gpus", type=int, choices=[1, 2], default=1)
    cli.add_argument("--threads", type=int, default=16)
    cli.add_argument("--window-mib", type=int, default=16)
    cli.add_argument("--gpu-memory-mib", type=int, required=True)
    cli.add_argument("--gpu-tile-mib", type=int, required=True)
    cli.add_argument("--gpu-stream-keys", type=int, required=True)
    cli.add_argument("--gpu-exchange", choices=["auto", "peer", "staged"], default="auto")
    args = cli.parse_args()
    if args.copies < 1 or args.copies * len(args.captures) < 2 or args.runs < 2:
        cli.error("Supply at least two requests and two measured runs")
    info = dict(options=vars(args), system=platform.platform(),
                programs={str(exe): hashlib.sha256(exe.read_bytes()).hexdigest()
                          for exe in (args.exe, args.requests)})
    order = ["fresh", "combined", "requests"]
    times = {key: [] for key in order}
    expected = None
    with args.jsonl.open("x") as stream:
        print(json.dumps(info, default=str), file=stream, flush=True)
        for trial in range(1 + args.runs):
            for mode in order:
                row = sample(args, mode)
                work = tuple(row[key] for key in ("files", "records", "packets", "rows"))
                expected = expected or work
                if work != expected:
                    raise RuntimeError(f"Different work: {mode} {work} vs {expected}")
                print(json.dumps(dict(trial=trial, **row), default=str), file=stream, flush=True)
                if trial:
                    times[mode].append(row["wall"])
            order = order[1:] + order[:1]
    for mode, values in times.items():
        print(f"{mode:10} {median(values):.4f} ± {stdev(values):.4f} s")


if __name__ == "__main__":
    main()
