"""Cross windows, record headers, payloads, and unusually large pcapng blocks."""

import argparse
import struct
import tempfile
from pathlib import Path

from compare import HEADER, ROOT, compare, frame, record, run, section

WINDOW = 1 << 20


def classic():
    packets = []
    # End the fourth record eight bytes before the window boundary.
    for i in range(4):
        cap = WINDOW // 4 - 24
        packets.append(record(i, frame(100 + i).ljust(cap, b"\0")))
    start = HEADER + b"".join(packets)
    assert len(start) == WINDOW - 8
    stride = record(5, frame(105, payload=b"body crossing the window"))
    return start + stride + b"".join(
        record(10 + i, frame(443, proto=17, payload=b"x" * (i % 37))) for i in range(23000)
    )


def ng():
    def padding(n, order):
        # Unknown blocks can be much larger than the maximum packet length.
        return struct.pack(order + "II", 0xFEED, n) + bytes(n - 12) + struct.pack(order + "I", n)

    little = section("<", 1, 6, 1111)
    big = section(">", 2, 6, 2222)
    assert len(little) % 4 == 0
    return (
        little
        + padding(WINDOW - 8 - len(little), "<")
        + big
        + padding(3 * WINDOW + 128, ">")
        + little
    )


def check(args, folder):
    data = classic()
    cases = [
        (data, 23005, False),
        (data[:-1], 23004, True),
        (ng(), 6, False),
        (ng()[:-3], 5, True),
    ]
    total = 0
    for i, (content, n, truncated) in enumerate(cases):
        fixture = folder / f"{i}.pcap"
        fixture.write_bytes(content)
        common = [args.exe, "--stats", "--window-mib", "1", "-f", "rustiflow"]
        reference = run([*common, "--backend", "cpu", "--io", "mmap", fixture])
        for backend in args.backends:
            for mode in args.io:
                for batch in (457, 32768):
                    current = run(
                        [*common, "--backend", backend, "--batch", str(batch), "--io", mode, fixture]
                    )
                    assert f"records {n} " in current.stderr, current.stderr
                    assert ("truncated" in current.stderr) == truncated
                    if mode != "auto":
                        assert f"io {mode} " in current.stderr, current.stderr
                    compare(reference.stdout, current.stdout, (i, backend, mode, batch))
                    total += 1
    for flag, value in [("--window-mib", "0"), ("--window-mib", "1025"), ("--io", "bogus")]:
        run([args.exe, flag, value, fixture], False)
    print(total, "windowed capture comparisons passed")


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("--exe", type=Path, default=ROOT / "build/mojopps")
    cli.add_argument("--backends", nargs="+", default=["cpu"])
    cli.add_argument("--io", nargs="+", default=["auto", "mmap", "pread"])
    with tempfile.TemporaryDirectory() as tmp:
        check(cli.parse_args(), Path(tmp))
