"""Check fresh counters, headers and capture state after failed GPU requests."""

import argparse
import struct
import subprocess
import tempfile
from pathlib import Path

from compare import HEADER, ROOT, compare, frame, record, run
from compare_multi import split_input


def verify(args, folder):
    a, b, near, bad, empty = [folder / f"{n}.pcap" for n in range(5)]
    a.write_bytes(split_input())
    b.write_bytes(HEADER + record(0, frame(555)) + record(1, frame(555, True)))
    near.write_bytes(b.read_bytes() + struct.pack("<IIII", 1, 1000000, 0, 0))
    bad.write_bytes(b"short")
    empty.write_bytes(HEADER)
    flags = ["--threads", "4", "--output", "csv", "--header", "--window-mib", "1",
             "-f", "rustiflow", "--expiration-check-interval", "5", "--active-timeout", "18",
             "--idle-timeout", "4", "--early-export", "3"]
    plans = ["--backend", "gpu", "--gpus", str(args.gpus), "--gpu-exchange", args.gpu_exchange,
             "--stats", "--io", "pread", "--gpu-stream-keys", "16384", "--gpu-tile-mib", "2"]
    expected = {p: run([args.exe, "--backend", "cpu", *flags, p]).stdout for p in (a, b, empty)}
    failed = {p: run([args.exe, "--backend", "cpu", *flags, p], ok=False).stdout
              for p in (near, bad)}
    compare(expected[b], failed[near], "valid prefix")
    for seq in ([a, b, empty, a], [a, near, a, bad, b, a]):
        result = run([args.requests, *plans, *flags, *seq], ok=near not in seq)
        log = result.stderr.splitlines()
        assert sum(line.startswith("device_init_s ") for line in log) == 1
        status = [line.split() for line in log if line.startswith("request ")]
        assert len(status) == len(seq), log
        counters = [line.split() for line in log if line.startswith("backend ")]
        lines = result.stdout.splitlines(keepends=True)
        for i, path in enumerate(seq):
            ok = path in expected
            assert status[i][:4] == ["request", str(i), "ok", str(int(ok))], log
            if ok:
                fields = counters.pop(0)
                row = dict(zip(fields[::2], fields[1::2], strict=True))
                assert row["files"] == "1", row
                assert int(row["rows"]) == len(expected[path].splitlines()) - 1
                if path == a:
                    assert row["stream_files"] == "1", row
                    if args.gpus == 2:
                        assert min(int(row[k]) for k in ("gpu0_packets", "gpu1_packets")) > 0
            reference = expected[path] if ok else failed[path]
            if reference:
                n = len(reference.splitlines())
                compare(reference, "".join(lines[:n]), (i, path))
                del lines[:n]
        assert not lines and not counters
        if bad in seq:
            assert "Invalid timestamp fraction" in result.stderr
            assert "Incomplete capture header" in result.stderr
    # Never open a named sink once per request and overwrite earlier data.
    sentinel = folder / "result.csv"
    sentinel.write_bytes(b"keep")
    run([args.requests, *plans, *flags, "--export-path", sentinel, a, b], ok=False)
    assert sentinel.read_bytes() == b"keep"
    with sentinel.open("ab") as sink:
        child = subprocess.run([args.requests, *plans, *flags, a, b], stdout=sink,
                               stderr=subprocess.PIPE, text=True)
    assert child.returncode and "pipe the output" in child.stderr
    assert sentinel.read_bytes() == b"keep"
    print("10 independent requests and named-output guard passed")


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("--exe", type=Path, default=ROOT / "build/mojopps")
    cli.add_argument("--requests", type=Path, default=ROOT / "build/requests")
    cli.add_argument("--gpus", type=int, choices=[1, 2], default=1)
    cli.add_argument("--gpu-exchange", choices=["auto", "peer", "staged"], default="auto")
    with tempfile.TemporaryDirectory() as root:
        verify(cli.parse_args(), Path(root))
