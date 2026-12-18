"""Measure independent captures with one GPU per fresh process."""

import argparse
import json
import os
import subprocess
from pathlib import Path
from statistics import median
from time import perf_counter


def measure(args, devices):
    cmd = [
        str(args.exe.resolve()), "--backend", "gpu", "--stats",
        "--threads", str(args.threads), "--window-mib", str(args.window_mib),
        "-o", args.output, "--export-path", os.devnull, str(args.capture),
    ]
    children = []
    start = perf_counter()
    try:
        for device in devices:
            env = dict(os.environ, CUDA_VISIBLE_DEVICES=device)
            children.append(subprocess.Popen(cmd, env=env, stderr=subprocess.PIPE, text=True))
        logs = [child.communicate()[1] for child in children]
        wall = perf_counter() - start
    finally:
        for child in children:
            if child.poll() is None:
                child.kill()
                child.wait()
    samples = []
    for child, log in zip(children, logs):
        if child.returncode:
            raise RuntimeError(log)
        fields = next(line.split() for line in log.splitlines() if line.startswith("backend "))
        stats = dict(zip(fields[::2], fields[1::2]))
        if stats["reducer"] != "gpu" or stats["gpu_packets"] != stats["packets"]:
            raise RuntimeError(log)
        samples.append(stats)
    return dict(wall=wall, samples=samples)


def main():
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("capture", type=Path)
    cli.add_argument("--exe", type=Path, default=Path("build/mojopps"))
    cli.add_argument("--threads", type=int, default=16)
    cli.add_argument("--window-mib", type=int, default=32)
    cli.add_argument("--output", choices=["none", "csv", "parquet"], default="csv")
    cli.add_argument("--json", type=Path, required=True)
    args = cli.parse_args()
    devices = os.getenv("CUDA_VISIBLE_DEVICES", "0,1").split(",")
    if len(devices) != 2 or not all(devices) or len(set(devices)) != 2:
        cli.error("Expose exactly two distinct devices")
    results = {"single": [], "pair": []}
    counts = None
    for trial in range(6):
        for name in (["single", "pair"] if trial % 2 == 0 else ["pair", "single"]):
            sample = measure(args, devices[:1] if name == "single" else devices)
            for stats in sample["samples"]:
                actual = tuple(int(stats[k]) for k in ("records", "packets", "rows"))
                counts = counts or actual
                if counts != actual:
                    raise RuntimeError(f"Different work: {actual} vs {counts}")
            if trial:
                results[name].append(sample)
    for name, runs in results.items():
        seconds = median(x["wall"] for x in runs)
        print(name, seconds, counts[1] * len(runs[0]["samples"]) / seconds / 1e6, "Mpps")
    with args.json.open("x") as stream:
        json.dump({"options": vars(args), "runs": results}, stream, default=str, indent=2)


if __name__ == "__main__":
    main()
