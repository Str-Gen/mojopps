"""Rotate fresh subprocesses, warm the input, and report median wall and pipeline times."""

import argparse
import json
import os
import subprocess
import sys
from tempfile import TemporaryFile
from pathlib import Path
from statistics import median
from time import perf_counter

ROOT = Path(__file__).resolve().parents[1]


def timed(command):
    """Collect per-child CPU time and RSS. A pipe could fill before wait4."""
    with TemporaryFile() as log:
        start = perf_counter()
        with subprocess.Popen(command, stdout=subprocess.DEVNULL, stderr=log) as child:
            _, status, usage = os.wait4(child.pid, 0)
            child.returncode = os.waitstatus_to_exitcode(status)
            wall = perf_counter() - start
        log.seek(0)
        stderr = log.read().decode(errors="replace")
        if child.returncode:
            raise RuntimeError(f"{command} exited {child.returncode}\n{stderr}")
    return stderr, {
        "wall": wall,
        "user_s": usage.ru_utime,
        "system_s": usage.ru_stime,
        "cpu_percent": 100 * (usage.ru_utime + usage.ru_stime) / wall,
        "peak_rss_bytes": usage.ru_maxrss * (1 if sys.platform == "darwin" else 1024),
    }


def command(args, backend, workers, *, discard=True):
    rust = backend == "rust"
    cmd = [args.rust if rust else args.exe, "-f", args.features]
    if workers:
        cmd.extend(["--threads", str(workers)])
    if not rust:
        cmd.extend(["--backend", backend, "--stats"])
        if getattr(args, "length_source", "captured") == "wire":
            cmd.extend(["--length-source", "wire"])
        if backend == "gpu" and getattr(args, "profile", False):
            cmd.append("--profile")
        if backend == "gpu" and getattr(args, "gpu_decode", None):
            cmd.extend(["--gpu-decode", args.gpu_decode])
        if backend == "gpu" and args.gpus:
            cmd.extend(["--gpus", str(args.gpus)])
            if args.gpu_routing:
                cmd.extend(["--gpu-routing", args.gpu_routing])
            if args.gpu_exchange:
                cmd.extend(["--gpu-exchange", args.gpu_exchange])
        for flag in (
            "io", "batch", "window_mib", "gpu_partitions", "gpu_memory_mib",
            "gpu_stripes", "gpu_stream_keys", "gpu_tile_mib",
        ):
            option = getattr(args, flag, None)
            if option is not None and (not flag.startswith("gpu_") or backend == "gpu"):
                cmd.extend(["--" + flag.replace("_", "-"), str(option)])
    cmd.extend(["--output", args.output])
    if args.output != "none":
        cmd.append("--header")
        if discard:
            cmd.extend(["--export-path", os.devnull])
    return [*cmd, "pcap", *([args.capture] * args.copies)]


def parse_stats(stderr):
    """Parse a single CLI sample, including recovery trials and profile counters."""
    line = next(s for s in stderr.splitlines() if s.startswith("backend "))
    fields = line.split()
    row = dict(zip(fields[::2], fields[1::2]))
    for key in (
        "workers",
        "records",
        "packets",
        "rows",
        "lanes",
        "host_decoded",
        "gpu_indexed",
        "gpu_packets",
        "gpu_partitions",
        "gpu_fp64",
        "max_batch",
        "files",
    ):
        row[key] = int(row[key])
    for key in ("seconds", "frame_s", "decode_s", "Mpps"):
        row[key] = float(row[key])
    # Historical binaries do not emit the per-device counters.
    for key in (
        "gpu_stripes", "routed_files", "route_visits", "gpu0_packets",
        "gpu1_packets", "gpu_compacted", "range1_records", "gpu0_decoded",
        "gpu1_decoded", "split_records", "host_packets", "peer_bytes",
        "staged_exchange_bytes", "stream_files", "stream_tiles",
        "stream_staging_bytes", "stream_staging_slots",
        "stream_peak_keys", "stream_promoted", "stream_host_runs", "stream_repairs", "discarded_records",
        "stream_ordered_runs", "stream_split_runs", "stream_partial_runs", "stream_overlaps",
    ):
        if key in row:
            row[key] = int(row[key])
    for key in ("exchange_s", "group_s", "publish_s", "clocks_s"):
        if key in row:
            row[key] = float(row[key])
    for line in stderr.splitlines():
        if line.startswith("device_init_s "):
            row["device_init_s"] = float(line.split()[1])
        if line.startswith("stages "):
            fields = line.split()[1:]
            row["stages"] = dict(zip(fields[::2], map(float, fields[1::2]), strict=True))
    return row


def measure(args, backend, workers):
    rust = backend == "rust"
    stderr, resources = timed(command(args, backend, workers))
    if rust:
        return resources
    row = parse_stats(stderr)
    if row.get("length_source", "captured") != getattr(args, "length_source", "captured"):
        raise RuntimeError("Unexpected packet length policy")
    if backend == "gpu":
        policy = getattr(args, "gpu_decode", None)
        if getattr(args, "gpu_stream_keys", None):
            check_stream(row, args)
        if args.gpu_stripes and (
            row.get("gpu_stripes") != args.gpu_stripes
            or row.get("routed_files") != row["files"]
            or row["route_visits"] < row["records"]
            or (policy != "device" and (
                row["host_decoded"] != row["records"]
                or row["peer_bytes"] or row["staged_exchange_bytes"]
            ))
            or (policy == "device" and row["gpu0_decoded"] != row["records"])
            or (args.gpu_exchange == "peer" and row["staged_exchange_bytes"])
            or (args.gpu_exchange == "staged" and row["peer_bytes"])
        ):
            raise RuntimeError("Bounded routing did not complete as requested")
        if policy == "device" and row["host_decoded"]:
            raise RuntimeError("Host decoder used despite device selection")
        if policy == "host" and row["host_decoded"] != row["records"]:
            raise RuntimeError("Host decode requires a resident GPU reduction")
    return {**resources, **row}


def check_stream(row, args):
    """Require a committed table. Only an explicit sweep can allow tagged host runs."""
    gpu = row["gpu_packets"]
    host = row["host_packets"]
    if "stream_staging_bytes" in row or "stream_staging_slots" in row:
        retained = row.get("stream_staging_bytes", -1)
        slots = row.get("stream_staging_slots", -1)
        staged = row.get("staged_exchange_bytes", -1)
        if not (
            (retained == slots == staged == 0)
            or (args.gpus == 2 and 0 < retained <= min(staged, 32 << 20)
                and slots in (1, 3) and row.get("peer_bytes") == 0)
        ):
            raise RuntimeError(f"Inconsistent tiled staging counters: {row}")
    runs = row.get("stream_host_runs", 0)
    # Older binaries omit both per-path counts. A partial set or fewer
    # packets than nonempty GPU runs cannot describe a committed table.
    if any(k in row for k in ("stream_ordered_runs", "stream_split_runs", "stream_partial_runs")):
        ordered = row.get("stream_ordered_runs", -1)
        split = row.get("stream_split_runs", -1)
        # A partial run has at least one packet in each pass. It counts
        # once as an ordered run. Older reports omit this subset.
        partial = row.get("stream_partial_runs", 0)
        if split < 0 or not 0 <= partial <= ordered or not 0 < ordered + split <= gpu - partial:
            raise RuntimeError(f"Invalid GPU run counts: {row}")
    overlaps = row.get("stream_overlaps", 0)
    serial = (args.gpus != 1 or getattr(args, "profile", False)
              or getattr(args, "threads", None) == 1)
    if not 0 <= overlaps <= row.get("stream_tiles", 0) - row["files"] or (serial and overlaps):
        raise RuntimeError(f"Invalid stream overlap count: {row}")
    mixed = (getattr(args, "allow_spill", False) and not getattr(args, "require_gpu", False)
             and row["reducer"] == "mixed" and 0 < runs <= host // 4097)
    if (
        row.get("stream_files") != row["files"]
        or row.get("stream_tiles", 0) < row["files"]
        or row["stream_peak_keys"] > args.gpu_stream_keys
        or row["host_decoded"] or gpu <= 0 or gpu + host != row["packets"]
        or (not mixed and (host or runs or row["reducer"] != "gpu"))
        or (args.gpu_exchange == "peer" and row["staged_exchange_bytes"])
        or (args.gpu_exchange == "staged" and row["peer_bytes"])
    ):
        raise RuntimeError(f"Persistent GPU processing failed: {row}")
    if args.gpus == 2:
        check_split(row, "device")
        if min(row["gpu0_packets"], row["gpu1_packets"]) <= 0:
            raise RuntimeError("One owner did no aggregation")


def check_split(row, decoder):
    """Reject silent replay on the single reader or an idle accelerator."""
    a, b = row.get("gpu0_decoded", 0), row.get("gpu1_decoded", 0)
    if (
        row.get("split_records", 0) != row["records"]
        or (decoder != "host" and min(a, b) <= 0)
        or (decoder == "host" and not 0 < row.get("range1_records", 0) < row["records"])
        or a + b + row["host_decoded"] != row["records"]
    ):
        raise RuntimeError(f"Unverified parallel decode: {a} + {b} of {row['records']}")


def bench(args):
    targets = args.backends
    if args.runs < 1 or not targets or targets[0] == "rust":
        raise ValueError("Start with a Mojo backend and request at least one measured run")
    if args.copies < 1 or (args.copies > 1 and "rust" in targets):
        raise ValueError("Multiple inputs per process require --backends cpu gpu")
    if args.length_source == "wire" and "rust" in targets:
        raise ValueError("Compare wire estimates to an equivalent full-input reference separately")
    if args.output == "none" and "rust" in targets:
        raise ValueError("Rust has no equivalent extraction-only mode")
    if len(set(targets)) != len(targets):
        raise ValueError("Select each backend once")
    if args.gpus and "gpu" not in targets:
        raise ValueError("--gpus needs a GPU benchmark")
    if args.gpu_tile_mib and not args.gpu_stream_keys:
        raise ValueError("A tile size requires --gpu-stream-keys")
    if args.gpu_stream_keys and "gpu" not in targets:
        raise ValueError("Persistent state requires a GPU benchmark")
    if args.gpu_stripes and "gpu" not in targets:
        raise ValueError("--gpu-stripes needs a GPU benchmark")
    if args.gpu_decode and "gpu" not in targets:
        raise ValueError("--gpu-decode needs a GPU benchmark")
    if args.gpu_routing and args.gpus != 2:
        raise ValueError("--gpu-routing requires --gpus 2")
    if args.gpu_exchange and args.gpus != 2:
        raise ValueError("--gpu-exchange requires --gpus 2")
    if args.require_gpu and "gpu" not in targets:
        raise ValueError("--require-gpu needs a GPU benchmark")
    if args.threads is not None and args.threads < 1:
        raise ValueError("Use a positive thread count")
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
                if (
                    args.require_gpu
                    and backend == "gpu"
                    and (sample["reducer"] != "gpu" or sample["gpu_packets"] != sample["packets"])
                ):
                    raise RuntimeError("Some flow aggregation ran on the CPU")
                if args.require_gpu and args.gpus == 2 and backend == "gpu":
                    a, b = sample.get("gpu0_packets", 0), sample.get("gpu1_packets", 0)
                    if min(a, b) <= 0 or a + b != sample["packets"]:
                        raise RuntimeError(f"Unverified two-device reduction: {a} + {b}")
                    if args.gpu_routing == "split":
                        check_split(sample, args.gpu_decode)
            if i:
                runs[backend].append(sample)
    print(
        f"{args.capture.name} x {args.copies}, {workers} workers, {args.features}, "
        f"{args.output}, medians of {args.runs}"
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
            if backend == "gpu":
                summary += (
                    f", {samples[0]['io']}/{samples[0]['transfer']}"
                    f", {samples[0]['gpu_packets']} reduced on GPU"
                    f", {samples[0]['gpu_partitions']} partitions"
                )
        print(summary)
    if args.json:
        with args.json.open("x") as f:
            json.dump(
                {
                    "capture": args.capture.name,
                    "bytes": args.capture.stat().st_size,
                    "features": args.features,
                    "length_source": args.length_source,
                    "copies": args.copies,
                    "output": args.output,
                    "profile": args.profile,
                    "threads": workers,
                    "window_mib": args.window_mib,
                    "batch": args.batch,
                    "gpus": args.gpus,
                    "gpu_routing": args.gpu_routing,
                    "gpu_decode": args.gpu_decode,
                    "gpu_exchange": args.gpu_exchange,
                    "gpu_memory_mib": args.gpu_memory_mib,
                    "gpu_partitions": args.gpu_partitions,
                    "gpu_stripes": args.gpu_stripes,
                    "gpu_stream_keys": args.gpu_stream_keys,
                    "gpu_tile_mib": args.gpu_tile_mib,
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
    cli.add_argument("--io", choices=["auto", "mmap", "uring", "direct", "pread"])
    cli.add_argument("--batch", type=int)
    cli.add_argument("--window-mib", type=int)
    cli.add_argument("--gpus", type=int, choices=[1, 2])
    cli.add_argument("--gpu-decode", choices=["auto", "host", "device"])
    cli.add_argument("--gpu-routing", choices=["mirror", "compact", "split"])
    cli.add_argument("--gpu-exchange", choices=["auto", "peer", "staged"])
    cli.add_argument("--profile", action="store_true", help="Fence and time individual GPU stages")
    cli.add_argument("--gpu-partitions", type=int)
    cli.add_argument("--gpu-stripes", type=int)
    cli.add_argument("--gpu-stream-keys", type=int)
    cli.add_argument("--gpu-tile-mib", type=int)
    cli.add_argument("--gpu-memory-mib", type=int)
    cli.add_argument(
        "--backends", choices=["cpu", "gpu", "rust"], nargs="+", default=["cpu", "gpu", "rust"]
    )
    cli.add_argument("--features", default="rustiflow")
    cli.add_argument("--length-source", choices=["captured", "wire"], default="captured")
    cli.add_argument("--runs", type=int, default=5)
    cli.add_argument("--copies", type=int, default=1, help="Independent inputs per invocation")
    mode = cli.add_mutually_exclusive_group()
    mode.add_argument("--output", choices=["csv", "none", "parquet"], default="csv")
    mode.add_argument("--no-csv", dest="output", action="store_const", const="none")
    cli.add_argument(
        "--require-gpu",
        action="store_true",
        help="Require every decoded packet to be reduced on device",
    )
    cli.add_argument("--json", type=Path, help="Store raw measured samples in a new file")
    options = cli.parse_args()
    options.exe = options.exe.resolve()
    options.rust = options.rust.resolve()
    bench(options)
