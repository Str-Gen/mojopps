# /// script
# requires-python = ">=3.11,<3.14"
# dependencies = ["pyarrow==25.0.1", "numpy==2.5.5"]
# ///
"""Compare the null sink with file and directory fsync on small dense fixtures.

Keep the reference and the timed writes separate. Check every retained
file before removing its private scratch directory. Linux only.
"""

import argparse
from contextlib import ExitStack
from hashlib import sha256
import itertools
import json
import math
import os
from pathlib import Path
import resource
import sys
import tempfile
import time

if __package__:
    from .run import check_stream, command, parse_stats, timed
else:
    from run import check_stream, command, parse_stats, timed


def sync_directory(path):
    fd = os.open(path, os.O_RDONLY | os.O_DIRECTORY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def sync_file(path):
    start = time.perf_counter()
    with path.open("rb+") as output:
        os.fsync(output.fileno())
    done = time.perf_counter()
    sync_directory(path.parent)
    end = time.perf_counter()
    return done - start, end - done


def fingerprint(path, output, packets, rows):
    if output == "parquet":
        if __package__:
            from .column_digest import summarize
        else:
            from column_digest import summarize
        manifest = summarize(path, packets=packets, rows=rows)
        if len(manifest["fields"]) != 203:
            raise ValueError("Expected the full RustiFlow projection")
        return manifest["sha256"]
    # Small, single-line records only. File size is bounded for every invocation.
    with path.open("rb") as stream:
        header = stream.readline()
        if not header.startswith(b"flow_id,") or header.count(b",") != 202:
            raise ValueError("Expected the full RustiFlow CSV header")
        lines = sorted([header, *stream])
    if len(lines) != rows + 1 or any(not row.endswith(b"\n") for row in lines):
        raise ValueError("Unexpected CSV row count or partial final line")
    digest = sha256()
    for line in lines:
        digest.update(line)
    return digest.hexdigest()


def export(opt, backend, path, limit, reference=None):
    cmd = command(opt, backend, opt.threads)
    if path:
        if path.exists():
            raise FileExistsError(path)
        cmd[cmd.index("--export-path") + 1] = str(path)
    soft, hard = resource.getrlimit(resource.RLIMIT_FSIZE)
    # The child inherits this limit. Do not raise a lower limit or leave it
    # changed in the parent when the child, flush or validation fails.
    if soft != resource.RLIM_INFINITY:
        limit = min(limit, soft)
    resource.setrlimit(resource.RLIMIT_FSIZE, (limit, hard))
    try:
        start = time.perf_counter()
        stderr, resources = timed(cmd)
        file_s, dir_s = sync_file(path) if path else (0.0, 0.0)
        end = time.perf_counter()
    finally:
        resource.setrlimit(resource.RLIMIT_FSIZE, (soft, hard))
    stats = parse_stats(stderr)
    if (stats["backend"] != backend or stats["records"] != opt.packets
            or stats["packets"] != opt.packets or stats["rows"] != opt.rows
            or stats["length_source"] != opt.length_source or stats["files"] != 1):
        raise ValueError(f"Different workload: {stats}")
    if backend == "gpu":
        check_stream(stats, opt)
        if (stats["gpu0_packets"] + stats["gpu1_packets"] != opt.packets
                or (opt.gpus == 1 and stats["gpu1_packets"] != 0)
                or (opt.gpus == 2 and stats["peer_bytes"] <= 0)):
            raise ValueError("Incomplete owner counts")
    size, digest = 0, None
    if path:
        size = path.stat().st_size
        if not 0 < size <= limit:
            raise ValueError(f"Unexpected output size {size}")
        digest = fingerprint(path, opt.output, opt.packets, opt.rows)
        if reference is not None and reference != digest:
            raise ValueError(f"Different {opt.output} digest: {digest} vs {reference}")
        path.unlink()
        sync_directory(path.parent)
    return dict(**stats, **resources, file_s=file_s, directory_s=dir_s, total_s=end - start,
                output_bytes=size, digest=digest, output=opt.output, gpus=opt.gpus,
                argv=list(map(str, cmd)))


def execute(opt, out):
    with ExitStack() as stack:
        paths = {"discard": None}
        devices = {}
        for label, root in opt.scratch:
            if label == "control" or label in paths:
                raise ValueError(f"Duplicate sink {label}")
            root = Path(root).resolve(strict=True)
            temp = stack.enter_context(tempfile.TemporaryDirectory(dir=root))
            sync_directory(root)
            paths[label] = Path(temp)
            devices[label] = root.stat().st_dev
        control = Path(stack.enter_context(tempfile.TemporaryDirectory()))
        limit = opt.max_mib << 20
        print(json.dumps(dict(options=vars(opt), devices=devices, version=1,
                              sha256=sha256(opt.exe.read_bytes()).hexdigest(),
                              capture_bytes=opt.capture.stat().st_size), default=str),
              file=out, flush=True)
        reference = {}
        for output in ("csv", "parquet"):
            settings = argparse.Namespace(**vars(opt), output=output, gpus=0)
            proof = export(settings, "cpu", control / output, limit)
            reference[output] = proof["digest"]
            print(json.dumps(dict(trial=-1, sink="control", **proof)), file=out, flush=True)
        order = list(itertools.product(reference, opt.devices, paths))
        for trial in range(opt.runs + 1):
            for output, gpus, label in order:
                root = paths[label]
                path = root / output if root else None
                settings = argparse.Namespace(
                    **vars(opt), output=output, gpus=gpus, gpu_routing=None,
                    gpu_exchange="peer" if gpus == 2 else None,
                    gpu_stream_keys=opt.rows,
                )
                row = export(settings, "gpu", path, limit, reference[output])
                print(json.dumps(dict(trial=trial, sink=label, **row)), file=out, flush=True)
                if root:
                    time.sleep(opt.pause)
            order = order[1:] + order[:1]


def main():
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("capture", type=Path)
    cli.add_argument("--scratch", nargs=2, metavar=("LABEL", "DIRECTORY"),
                     required=True, action="append")
    cli.add_argument("--exe", type=Path, default=Path("build/mojopps"))
    cli.add_argument("--packets", required=True, type=int)
    cli.add_argument("--rows", required=True, type=int)
    cli.add_argument("--devices", nargs="+", type=int, choices=(1, 2), default=[1])
    cli.add_argument("--length-source", choices=("wire", "captured"), default="wire")
    cli.add_argument("--threads", type=int, default=16)
    cli.add_argument("--window-mib", type=int, default=24)
    cli.add_argument("--gpu-tile-mib", type=int, default=768)
    cli.add_argument("--gpu-memory-mib", type=int, required=True)
    cli.add_argument("--max-mib", type=int, default=32, help="Per file size limit")
    cli.add_argument("--runs", type=int, default=7)
    cli.add_argument("--pause", type=float, default=0.25, help="Seconds after each real file")
    cli.add_argument("--jsonl", required=True, type=Path)
    cli.set_defaults(io="pread", features="rustiflow", copies=1, require_gpu=True)
    args = cli.parse_args()
    if (sys.platform != "linux" or args.runs < 5 or not math.isfinite(args.pause)
            or args.pause < 0 or min(args.threads, args.window_mib, args.gpu_tile_mib,
                                     args.gpu_memory_mib) <= 0
            or not 1 <= args.rows <= args.packets or args.max_mib < 1
            or len(set(args.devices)) < len(args.devices)):
        cli.error("Use Linux, positive counts, distinct device counts and at least five trials")
    with args.jsonl.open("x") as out:
        execute(args, out)


if __name__ == "__main__":
    main()
