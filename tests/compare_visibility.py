"""Measure field loss at several snap lengths on matched synthetic captures."""

import argparse
import collections
import csv
import io
import json
import subprocess
import tempfile
from pathlib import Path

from compare import ROOT, SCHEMAS, compare, run


def generate(args, path, snap):
    with path.open("wb") as target:
        made = subprocess.run(
            [args.generator, args.model, str(args.flows * args.rounds), str(args.flows),
             str(snap), args.family, "sampled", "42", str(args.threads)],
            stdout=target, stderr=subprocess.PIPE, text=True, check=True,
        )
    fields = made.stderr.strip().splitlines()[-1].split()
    info = dict(zip(fields[::2], fields[1::2], strict=True))
    assert int(info["file"]) == path.stat().st_size
    return {f: int(info[f]) for f in ("records", "original", "captured", "file")}


def extract(args, path, schema, policy):
    result = run([
        args.exe, "--backend", args.backend, "--threads", str(args.threads),
        "--io", "pread", "--window-mib", "8", "--stats", "--header",
        "--length-source", policy, "--output", "csv", "-f", schema, path,
    ])
    fields = next(line for line in result.stderr.splitlines() if line.startswith("backend ")).split()
    stats = dict(zip(fields[::2], fields[1::2], strict=True))
    assert int(stats["records"]) == args.flows * args.rounds
    if args.backend == "gpu" and schema != "unsw-nb15" and stats["gpu_fp64"] == "1":
        assert stats["gpu_packets"] == stats["packets"], stats
    if args.rust and policy == "captured":
        oracle = path.with_suffix(".csv")
        run([args.rust, "--threads", "1", "--header", "-f", schema, "--output", "csv",
             "--export-path", oracle, "pcap", path])
        compare(oracle.read_text(), result.stdout, (schema, policy, args.family))
    records = csv.reader(io.StringIO(result.stdout))
    names = next(records)
    # These workloads have one lifetime per key. CIDDS and UNSW use the
    # five-tuple, the other four schemas and custom start with an ID.
    width = 5 if schema in ("cidds", "unsw-nb15") else 1
    rows = {}
    for row in records:
        assert len(row) == len(names)
        key = tuple(row[:width])
        assert key not in rows, ("repeated key", schema, key)
        rows[key] = row
    assert len(rows) == int(stats["rows"])
    return names, rows, int(stats["packets"])


def differences(full, short):
    names, expected, _ = full
    columns, observed, packets = short
    assert names == columns
    changed = collections.Counter()
    common = expected.keys() & observed.keys()
    exact = 0
    for key in common:
        a, b = expected[key], observed[key]
        if a == b:
            exact += 1
        else:
            changed.update(k for k, x, y in zip(names, a, b, strict=True) if x != y)
    return dict(packets=packets, rows=len(observed), missing=len(expected)-len(common),
                extra=len(observed)-len(common), exact_rows=exact, columns=len(names),
                changed_columns=len(changed), changed_cells=sum(changed.values()),
                changes=dict(sorted(changed.items())),
                exact=exact == len(expected) == len(observed))


def verify(args, path):
    full = generate(args, path, 0)
    reference = {}
    for schema in SCHEMAS:
        entry = extract(args, path, schema, "captured")
        assert entry[2] == full["records"] and len(entry[1]) == args.flows
        reference[schema] = entry
    print(json.dumps(dict(family=args.family, flows=args.flows, snap=0, **full)), flush=True)
    for snap in args.snaps:
        size = generate(args, path, snap)
        assert size["original"] == full["original"]
        for schema in SCHEMAS:
            for policy in (("captured",) if schema == "unsw-nb15" else ("captured", "wire")):
                value = extract(args, path, schema, policy)
                d = differences(reference[schema], value)
                print(json.dumps(dict(family=args.family, flows=args.flows, snap=snap,
                                      schema=schema, policy=policy, **size, **d)), flush=True)
                # Synthetic frames have no tags or options. 74 bytes is
                # sufficient even for Ethernet + IPv6 + TCP on this corpus.
                if policy == "wire" and (snap == -1 or snap >= 74):
                    assert d["exact"] and d["packets"] == size["records"], (schema, snap, d)
                if (args.family == "apps" and args.flows >= 4 and args.rounds >= 2
                        and snap == -1 and schema == "unsw-nb15"):
                    # Reject a vacuous application comparison if malformed
                    # messages would already be incomplete before truncation.
                    lost = {"trans_depth", "ct_flw_http_mthd", "res_bdy_len",
                            "is_ftp_login", "ct_ftp_cmd"}
                    assert lost <= d["changes"].keys(), d


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("--exe", type=Path, default=ROOT / "build/mojopps")
    cli.add_argument("--generator", type=Path, default=ROOT / "build/traffic")
    cli.add_argument("--model", default="-")
    cli.add_argument("--rust", type=Path, help="Also compare every captured-policy output to RustiFlow")
    cli.add_argument("--backend", choices=("cpu", "gpu"), default="cpu")
    cli.add_argument("--family", choices=("interleaved", "apps", "history"), default="interleaved")
    cli.add_argument("--flows", type=int, default=2048)
    cli.add_argument("--rounds", type=int, default=32)
    cli.add_argument("--threads", type=int, default=4)
    cli.add_argument("--snaps", nargs="+", type=int, default=[-1, 48, 64, 74, 96, 128, 192])
    args = cli.parse_args()
    if not (1 <= args.flows <= 65536 and 1 <= args.rounds <= 4096 and
            args.flows * args.rounds <= 1_000_000 and all(0 < n <= 65535 or n == -1 for n in args.snaps)):
        cli.error("Use a bounded verification corpus and positive snap lengths or -1")
    with tempfile.TemporaryDirectory() as folder:
        verify(args, Path(folder) / "visibility.pcap")
