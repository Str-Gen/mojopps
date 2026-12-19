"""Preserve valid prefixes and the primary failure when a consumer disconnects."""

import argparse
from pathlib import Path
import subprocess
import tempfile

from compare import HEADER, ROOT, frame, record, run


def disconnect(command):
    # Keep Python's ignored SIGPIPE in the child so the return from write
    # reaches the CLI. Read only the first four bytes and close the reader.
    with tempfile.TemporaryFile() as log, subprocess.Popen(
        command, stdout=subprocess.PIPE, stderr=log, restore_signals=False
    ) as proc:
        prefix = proc.stdout.read(4)
        proc.stdout.close()
        try:
            code = proc.wait(timeout=60)
        except subprocess.TimeoutExpired:
            proc.kill()
            raise
        log.seek(0)
        error = log.read().decode()
    assert code > 0, (code, error)
    assert "Broken pipe" in error or "os error 32" in error, error
    assert not any(line.startswith("backend ") for line in error.splitlines()), error
    return prefix, error


def check(exe, backend, root):
    source, bad = root / "good.pcap", root / "bad.pcap"
    target = root / "rows.parquet"
    bad.write_bytes(bytes(60))
    args = [exe, "--backend", backend, "--stats", "--io", "pread", "--threads", "2",
            "-f", "rustiflow", "--no-header"]
    if backend == "gpu":
        args += ["--gpu-stream-keys", "16384", "--window-mib", "1", "--gpu-tile-mib", "1"]

    def capture(n):
        source.write_bytes(HEADER + b"".join(
            record(1_700_000_000_000_000 + i, frame(500 + i, proto=17))
            for i in range(n)
        ))

    # Less than a row group, large enough to exceed a pipe at close.
    capture(4517)
    cmd = [*args, "--output", "parquet"]
    done = run([*cmd, "--export-path", target, "pcap", source])
    assert "rows 4517 " in done.stderr, done.stderr
    if backend == "gpu":
        assert "stream_files 1 " in done.stderr and "gpu_packets 4517 " in done.stderr
    data = target.read_bytes()
    assert len(data) > 65536 and data[:4] == data[-4:] == b"PAR1"
    failed = run([*cmd, "--export-path", target, "pcap", source, bad], False)
    assert "Unknown capture magic" in failed.stderr, failed.stderr
    # Hash-table order can differ between GPU launches. The rejected
    # second input must leave a completed footer for the first.
    partial = target.read_bytes()
    assert len(partial) > 65536 and partial[:4] == partial[-4:] == b"PAR1"
    prefix, error = disconnect([*cmd, "pcap", source, bad])
    assert prefix == b"PAR1"
    assert "warning: output close failed:" in error
    assert error.rfind("Unknown capture magic") > error.index("output close failed"), error

    # A full row group plus another transfer. Neither the failed CSV
    # write nor the interrupted Parquet group should trigger a retry.
    capture(12317)
    for mode in ("csv", "parquet"):
        prefix, error = disconnect([*args, "--output", mode, "pcap", source])
        assert prefix == (b"PAR1" if mode == "parquet" else b"10.0"), prefix
        assert "output close failed" not in error, error
    print(backend, "publication failure and prefix checks passed")


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("--exe", type=Path, default=ROOT / "build/mojopps")
    cli.add_argument("--backends", choices=["cpu", "gpu"], nargs="+", default=["cpu"])
    args = cli.parse_args()
    with tempfile.TemporaryDirectory() as folder:
        for name in args.backends:
            check(args.exe, name, Path(folder))
