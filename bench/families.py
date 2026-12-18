"""Generate one workload at a time, prove CSV parity, then rotate backends."""

import argparse
import hashlib
import json
import os
from pathlib import Path
import subprocess
import tempfile

from run import check_split, command, measure
from sweep import check, variant

# Family, requested keys, snap length, directional policy.
CASES = {
    "mixed": ("interleaved", 100_000, -1, "sampled"),
    "minimum": ("minimum", 100_000, 0, "sampled"),
    "mtu": ("mtu", 100_000, -1, "sampled"),
    "alternating": ("interleaved", 100_000, -1, "paired"),
    "long": ("interleaved", 4096, -1, "sampled"),
    "short": ("interleaved", 2_500_000, -1, "sampled"),
    "churn": ("churn", 1_000_000, -1, "sampled"),
    "bursts": ("bursts", 100_000, -1, "sampled"),
    "history": ("history", 4096, -1, "paired"),
    "tail": ("tail", 100_000, -1, "sampled"),
    "elephant": ("elephant", 100_000, -1, "sampled"),
    "apps": ("apps", 100_000, 0, "paired"),
}


def digest(options, backend, directory):
    """Sort entire rows, preserving duplicates and column order, before hashing."""
    single = argparse.Namespace(**vars(options))
    single.output = "csv"
    single.copies = 1
    cmd = command(single, backend, options.threads, discard=False)
    with tempfile.TemporaryFile(dir=directory) as errors:
        with subprocess.Popen(cmd, stdout=subprocess.PIPE, stderr=errors) as p:
            with subprocess.Popen(
                ["sort", "--parallel=2", "-S", "1G", "-T", directory],
                stdin=p.stdout, stdout=subprocess.PIPE, env=dict(os.environ, LC_ALL="C")
            ) as ordered:
                p.stdout.close()
                content = hashlib.sha256()
                while block := ordered.stdout.read(1 << 20):
                    content.update(block)
                if ordered.wait():
                    raise RuntimeError("Row sort failed")
            errors.seek(0)
            log = errors.read().decode()
            if p.wait() or "backend " not in log:
                raise RuntimeError(log[-2000:])
    return content.hexdigest()


def generate(args, name):
    family, keys, snap, directions = CASES[name]
    cmd = [args.generator, args.model, str(args.records), str(keys), str(snap),
           family, directions, "42", str(args.threads)]
    with args.capture.open("xb") as out:
        proc = subprocess.run(cmd, check=True, stdout=out, stderr=subprocess.PIPE, text=True)
    words = proc.stderr.strip().splitlines()[-1].split()
    info = dict(zip(words[::2], words[1::2], strict=True))
    sizes = {k: int(info[k]) for k in ("records", "original", "captured", "file")}
    if sizes["records"] != args.records or sizes["file"] != args.capture.stat().st_size:
        raise RuntimeError("Unexpected corpus size")
    return dict(name=name, args=list(map(str, cmd)), **sizes)


def run(args, folder, stream):
    def save(**fields):
        print(json.dumps(fields, default=str), file=stream, flush=True)

    args.capture = folder / "input.pcap"
    order = ["cpu", "gpu"]
    specs = {"cpu": dict(io="mmap"), "gpu": dict(gpu_decode="device")}
    if args.dual:
        order.append("dual")
        specs["dual"] = dict(gpus=2, gpu_routing="split", gpu_exchange="peer",
                             gpu_decode="device", threads=args.dual_threads)
    save(options=vars(args), variants=specs,
         hashes={str(p): hashlib.sha256(p.read_bytes()).hexdigest()
                 for p in (args.exe, args.generator, args.model)})
    for name in args.families:
        info = generate(args, name)
        args.length_source = "wire" if CASES[name][2] else "captured"
        settings = {k: variant(v, args) for k, v in specs.items()}
        proofs = {k: digest(v, "cpu" if k == "cpu" else "gpu", folder) for k, v in settings.items()}
        save(workload=info, hashes=proofs)
        if len(set(proofs.values())) != 1:
            raise RuntimeError(f"CSV mismatch for {name}: {proofs}")
        expected = None
        for trial in range(args.runs + 1):
            for target in order:
                opt = settings[target]
                backend = "cpu" if target == "cpu" else "gpu"
                row = measure(opt, backend, opt.threads)
                if backend == "gpu":
                    check(row, opt.gpus, allow_spill=True)
                    if opt.gpus == 2:
                        check_split(row, opt.gpu_decode)
                    if (not row["gpu_packets"] or row["host_decoded"] or
                            row["host_packets"] + row["gpu_packets"] != row["packets"]):
                        raise RuntimeError(f"Unexpected execution on {name}: {row}")
                if row["records"] != row["packets"] or row["records"] != args.records * args.copies:
                    raise RuntimeError(f"Missing traffic on {name}: {row}")
                expected = expected or row["rows"]
                if not expected or row["rows"] != expected:
                    raise RuntimeError(f"Changed row count on {name}: {row}")
                save(family=name, trial=trial, name=target, **row)
            order = order[1:] + order[:1]
        args.capture.unlink()
        print(name, expected, "rows, verified", proofs["cpu"], flush=True)


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("--scratch", type=Path, required=True, help="Local RAM or scratch with room for sort runs")
    cli.add_argument("--jsonl", type=Path, required=True)
    cli.add_argument("--exe", type=Path, default=Path("build/mojopps"))
    cli.add_argument("--generator", type=Path, default=Path("build/traffic"))
    cli.add_argument("--model", type=Path, default=Path("build/backbone.bin"))
    cli.add_argument("--threads", type=int, default=16)
    cli.add_argument("--dual", action="store_true")
    cli.add_argument("--dual-threads", type=int, default=64)
    cli.add_argument("--window-mib", type=int, default=16)
    cli.add_argument("--runs", type=int, default=5)
    cli.add_argument("--copies", type=int, default=1)
    cli.add_argument("--records", type=int, default=10_000_000)
    cli.add_argument("--families", nargs="+", choices=list(CASES), default=list(CASES))
    cli.add_argument("--features", choices=("rustiflow", "basic", "nfstream", "custom", "cic", "cidds"),
                     default="rustiflow")
    cli.add_argument("--output", choices=("none", "csv", "parquet"), default="csv")
    cli.set_defaults(io="pread", profile=False)
    args = cli.parse_args()
    if args.runs < 2 or args.copies < 1 or args.records < max(CASES[n][1] for n in args.families):
        cli.error("Use two or more runs, positive copies and at least one record per requested key")
    with tempfile.TemporaryDirectory(dir=args.scratch) as root, args.jsonl.open("x") as out:
        run(args, Path(root), out)
