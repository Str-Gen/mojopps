"""Differential integration tests. Only the test harness needs Python and Rust."""

import argparse
import csv
import io
import ipaddress
import math
import struct
import subprocess
import tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
REFERENCE = ROOT / "rf-offline-processing"
DATA = REFERENCE / "rustiflow/tests/data"
SCHEMAS = ("basic", "cidds", "cic", "rustiflow", "nfstream", "custom")
HEADER = struct.pack("<IHHIIII", 0xA1B2C3D4, 2, 4, 0, 0, 65535, 1)


def record(us, data):
    return struct.pack("<IIII", *divmod(us, 1_000_000), len(data), len(data)) + data


def frame(
    port=80,
    reverse=False,
    flags=16,
    seq=0,
    ack=0,
    payload=b"",
    *,
    proto=6,
    ipv6=False,
    ext=b"",
    frag=0,
    window=512,
):
    ips = ("2001:db8::1", "fe80::2") if ipv6 else ("10.0.0.1", "8.8.8.8")
    a, b = [ipaddress.ip_address(x).packed for x in ips]
    src, dst = 56789, port
    if reverse:
        a, b, src, dst = b, a, dst, src
    if proto == 6:
        data = struct.pack("!HHIIBBHHH", src, dst, seq, ack, 80, flags, window, 0, 0)
    elif proto == 17:
        data = struct.pack("!HHHH", src, dst, len(payload) + 8, 0)
    else:
        data = bytes([flags, 0]) + bytes(6)
    data = ext + data + payload
    if ipv6:
        ip = struct.pack("!HHIHBB", 0x86DD, 0x6000, 0, len(data), proto, 60)
    else:
        ip = struct.pack("!HBBHHHBBH", 0x0800, 69, 0, len(data) + 20, 0, frag, 62, proto, 0)
    return bytes(12) + ip + a + b + data


def adversarial():
    packets = [
        (0, frame(flags=2, seq=0xFFFFFFFF)),
        (20, frame(80, True, 18, 123, 0)),
        (40, frame(seq=0, ack=124)),
        (45, frame(seq=0, ack=124)),
        (70, frame(seq=2, ack=124, payload=b"abc", window=0)),
        (60, frame(seq=0, ack=124, payload=b"abc")),
        (80, frame(seq=8, payload=b"def")),
        (90, frame(seq=5, payload=b"ghi")),
        (100, frame(80, True, 16, 124, 12)),
        (110, frame(flags=17, seq=11, ack=124)),
        (120, frame(80, True, 17, 124, 12)),
        (130, frame(seq=12, ack=125)),
        (140, frame(80, True, 4)),
        (150, frame(80, True, 2)),
        (160, frame(80, False, 18, 0xFFFFFFFF, 1)),
        (170, frame(80, True, 20, 1, 0)),
        # Capture starts with a SYN+ACK. Its sender is the responder.
        (180, frame(443, True, 18, 123, 32)),
        (181, frame(443, False, 2, 31)),
        (182, frame(443, False, 16, 32, 124)),
        (183, frame(443, True, 4, 124, 32)),
        (200, frame(53, proto=17, ipv6=True)),
        (201, frame(53, True, proto=17, ipv6=True)),
        (202, frame(53, proto=17, frag=1)),
        (203, frame(53, proto=17, frag=0x2000)),
        (204, frame(proto=1, flags=8)),
        (205, frame(proto=1, flags=0, reverse=True)),
        (206, frame(proto=58, flags=128, ipv6=True)),
        (207, frame(proto=58, flags=1, ipv6=True)),
        (208, frame(proto=0, ipv6=True, ext=bytes([17]) + bytes(7))),
        (209, frame(proto=44, ipv6=True, ext=bytes([6, 0, 0, 8]) + bytes(4))),
        (210, frame(proto=50, ipv6=True)),
        (211, b""),
        (212, bytes(6)),
    ]
    for i, t in enumerate([1, 2, 3, 4, 5, 6, 8, 14, 30, 120, 122]):
        packets.append((t * 1_000_000, frame(1234, i == 6, proto=17, payload=bytes(i))))
    # Unsupported frames advance the global expiration clock too.
    packets.extend([(131_000_000, bytes(42)), (123_000_000, frame(1234, proto=17))])
    return HEADER + b"".join(record(t, p) for t, p in packets)


def skew():
    """One heavy key, three repeated resets, and a clock jump on a skipped frame."""
    base = 1_700_000_000_000_000
    items = []
    for i in range(9000):
        items.append(
            record(base + 1000 * i, frame(123, bool(i & 1), proto=17, payload=bytes(i % 7)))
        )
        items.append(record(base + 1000 * i + 1, frame(444 + (i % 3), flags=4, seq=i)))
        if i % 100 == 50:
            items.append(record(base + 1000 * i + 2, b""))
        if i == 2800:
            items.append(record(base + 12_000_000, bytes(50)))
    return HEADER + b"".join(items)


def tcp():
    """Exceed the 1024-interval history, fill gaps and wrap around zero."""
    base = 1700000000000000
    seq = [i * 4 for i in range(1150)] + [2 * i for i in range(1200)] + [0xFFFFFFFF, 0, 1, 1]
    return HEADER + b"".join(
        record(base + i, frame(456, seq=x, payload=b"xy")) for i, x in enumerate(seq)
    )


def section(endian, off, resol, units):
    def pack(fmt, *args):
        return struct.pack(endian + fmt, *args)

    def block(k, body):
        n = len(body) + 12
        return pack("II", k, n) + body + pack("I", n)

    data = block(0x0A0D0D0A, pack("IHHq", 0x1A2B3C4D, 1, 0, -1))
    options = pack("HHB3xHHqHH", 9, 1, resol, 14, 8, off, 0, 0)
    data += block(1, pack("HHI", 1, 0, 65535) + options)
    p = frame(222, proto=17, payload=b"ping")
    data += block(3, pack("I", len(p)) + p + bytes((-len(p)) % 4))
    data += block(
        6,
        pack("IIIII", 0, units >> 32, units & 0xFFFFFFFF, len(p), len(p))
        + p
        + bytes((-len(p)) % 4),
    )
    return data


def mixed():
    # Separate sections, opposite byte orders, signed offsets, decimal
    # nanoseconds and binary fractions. Each has a simple and enhanced block.
    return section("<", -60, 9, 61500123999) + section(">", 10, 0x8A, 2048)


def compare(expected, actual, label):
    def parse(data):
        rows = list(csv.reader(io.StringIO(data)))
        assert rows, label
        assert all(len(r) == len(rows[0]) for r in rows), (label, "row width")
        return rows[0], sorted(rows[1:])

    header, left = parse(expected)
    names, right = parse(actual)
    assert header == names, (label, header, names)
    assert len(left) == len(right), (label, len(left), len(right))
    for a, b in zip(left, right):
        for name, x, y in zip(header, a, b):
            if x == y:
                continue
            if any(c in x + y for c in ".eE"):
                try:
                    # Epoch values can be large enough for a relative
                    # tolerance to mask an entire millisecond.
                    rel_tol = 0 if "timestamp" in name else 1e-12
                    if math.isclose(float(x), float(y), rel_tol=rel_tol, abs_tol=1e-9):
                        continue
                except ValueError:
                    pass
            raise AssertionError((label, a[0], name, x, y))


def run(cmd, ok=True):
    p = subprocess.run(cmd, check=False, text=True, capture_output=True)
    assert (p.returncode == 0) == ok, (cmd, p.returncode, p.stderr[:700])
    return p


def check(args, folder):
    fixture = folder / "test.pcap"
    fixture.write_bytes(adversarial())
    ref_csv = folder / "reference.csv"
    cases = [(p, []) for p in sorted(DATA.glob("*.pcap*"))]
    opts = [
        "--active-timeout",
        "10",
        "--idle-timeout",
        "5",
        "--expiration-check-interval",
        "2",
        "--early-export",
        "2",
    ]
    cases.extend([(fixture, []), (fixture, opts)])
    section_file = folder / "sections.pcapng"
    section_file.write_bytes(mixed())
    cases.append((section_file, []))
    cases.extend((p, []) for p in args.extra)
    count = 0
    for p, extra in cases:
        for schema in args.schemas:
            for clean in (False, True):
                flags = ["-f", schema, *extra]
                if clean:
                    flags.append("--drop-contaminant-features")
                run(
                    [
                        args.rust,
                        "--threads",
                        "1",
                        "--header",
                        *flags,
                        "-o",
                        "csv",
                        "--export-path",
                        ref_csv,
                        "pcap",
                        p,
                    ]
                )
                expected = ref_csv.read_text()
                for backend in args.backends:
                    batch = args.batch or (7 if p == fixture else 131072)
                    actual = run(
                        [
                            args.exe,
                            "--backend",
                            backend,
                            "--batch",
                            str(batch),
                            "--stats",
                            *flags,
                            "pcap",
                            p,
                        ]
                    )
                    if p not in args.extra:
                        assert f"reducer {backend} " in actual.stderr, actual.stderr
                    compare(expected, actual.stdout, (p.name, schema, clean, backend, extra))
                    count += 1
    if "rustiflow" in args.schemas:
        # Force code paths that small fixtures cannot reach, including
        # arena growth, overflow of the history and selective host spill.
        every_record = [*opts]
        every_record[every_record.index("--expiration-check-interval") + 1] = "0"
        for make, opts, reducer in [(skew, every_record, "mixed"), (tcp, [], "gpu")]:
            fixture.write_bytes(make())
            flags = ["-f", "rustiflow", *opts]
            run(
                [
                    args.rust,
                    "--threads",
                    "1",
                    "--header",
                    *flags,
                    "-o",
                    "csv",
                    "--export-path",
                    ref_csv,
                    "pcap",
                    fixture,
                ]
            )
            for backend in args.backends:
                actual = run([args.exe, "--stats", "--backend", backend, *flags, fixture])
                expected_reducer = reducer if backend == "gpu" else "cpu"
                assert f"reducer {expected_reducer} " in actual.stderr, actual.stderr
                compare(ref_csv.read_text(), actual.stdout, (make.__name__, backend))
                count += 1
    print(f"{count} CSV comparisons passed")
    good = record(0, frame())
    for bad in [struct.pack("<IIII", 1, 0, 262145, 0), struct.pack("<IIII", 1, 1000000, 0, 0)]:
        fixture.write_bytes(HEADER + good + bad)
        for backend in args.backends:
            actual = run([args.exe, "--backend", backend, "-f", "basic", fixture], False)
            assert len(actual.stdout.splitlines()) == 2
    fixture.write_bytes(HEADER + good)
    for backend in args.backends:
        cmd = [args.exe, "--backend", backend, "--stats", "-f", "basic"]
        single = run([*cmd, fixture]).stdout.splitlines()
        both = run([*cmd, fixture, fixture])
        assert both.stdout.splitlines() == single + single[1:]
        assert "files 2 records 2 packets 2 rows 2" in both.stderr
        assert run([*cmd, "--no-header", "--", fixture]).stdout.splitlines() == single[1:]
        assert not run([*cmd, "-o", "none", fixture]).stdout
    fixture.write_bytes(HEADER + good + good[:-1])
    for backend in args.backends:
        p = run([args.exe, "--backend", backend, "-f", "basic", fixture])
        assert "truncated" in p.stderr and len(p.stdout.splitlines()) == 2
    original = fixture.read_bytes()
    alias = folder / "alias.pcap"
    alias.hardlink_to(fixture)
    for flags in (
        ["--batch", "0"],
        ["--threads", "-1"],
        ["--export-path", fixture],
        ["--export-path", alias],
        ["--export-path", alias, section_file],
    ):
        run([args.exe, *flags, fixture], False)
        assert fixture.read_bytes() == original
    print("Capture and argument error checks passed")


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("--exe", type=Path, default=ROOT / "build/mojopps")
    cli.add_argument("--rust", type=Path, default=REFERENCE / "target/release/rustiflow")
    cli.add_argument("--backends", nargs="+", default=["cpu"])
    cli.add_argument("--schemas", nargs="+", default=SCHEMAS)
    cli.add_argument("--extra", nargs="+", type=Path, default=[])
    cli.add_argument("--batch", type=int)
    with tempfile.TemporaryDirectory() as tmp:
        check(cli.parse_args(), Path(tmp))
