"""Differential integration tests. Only the test harness needs Python and Rust."""

import argparse
import csv
import io
import ipaddress
import math
from pathlib import Path
import struct
import subprocess
import tempfile

ROOT = Path(__file__).resolve().parents[1]
REFERENCE = ROOT / "rf-offline-processing"
DATA = REFERENCE / "rustiflow/tests/data"
SCHEMAS = ("basic", "cidds", "cic", "rustiflow", "nfstream", "custom")
HEADER = struct.pack("<IHHIIII", 0xA1B2C3D4, 2, 4, 0, 0, 65535, 1)


def record(us, data):
    return struct.pack("<IIII", *divmod(us, 1_000_000), len(data), len(data)) + data


def frame(port=80, reverse=False, flags=16, seq=0, ack=0, payload=b"", *,
          proto=6, ipv6=False, ext=b"", frag=0, window=512):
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
        ip = struct.pack("!HBBHHHBBH", 0x0800, 69, 0, len(data)+20, 0, frag, 62, proto, 0)
    return bytes(12) + ip + a + b + data


def adversarial():
    packets = [
        (0, frame(flags=2, seq=0xffffffff)),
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
        (160, frame(80, False, 18, 0xffffffff, 1)),
        (170, frame(80, True, 20, 1, 0)),
        (200, frame(53, proto=17, ipv6=True)),
        (201, frame(53, True, proto=17, ipv6=True)),
        (202, frame(53, proto=17, frag=1)),
        (203, frame(53, proto=17, frag=0x2000)),
        (204, frame(proto=1, flags=8)),
        (205, frame(proto=1, flags=0, reverse=True)),
        (206, frame(proto=58, flags=128, ipv6=True)),
        (207, frame(proto=58, flags=1, ipv6=True)),
        (208, frame(proto=0, ipv6=True, ext=bytes([17])+bytes(7))),
        (209, frame(proto=44, ipv6=True, ext=bytes([6,0,0,8])+bytes(4))),
        (210, frame(proto=50, ipv6=True)),
        (211, b""),
        (212, bytes(6)),
    ]
    for i, t in enumerate([1, 2, 3, 4, 5, 6, 8, 14, 30, 120, 122]):
        packets.append((t * 1_000_000, frame(1234, i == 6, proto=17, payload=bytes(i))))
    # Unsupported frames advance the global expiration clock too.
    packets.extend([(131_000_000, bytes(42)), (123_000_000, frame(1234, proto=17))])
    return HEADER + b"".join(record(t, p) for t, p in packets)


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
                    if math.isclose(float(x), float(y), rel_tol=1e-12, abs_tol=1e-9):
                        continue
                except ValueError:
                    pass
            raise AssertionError((label, a[0], name, x, y))


def run(cmd, ok=True):
    p = subprocess.run(cmd, text=True, capture_output=True)
    assert (p.returncode == 0) == ok, (cmd, p.returncode, p.stderr[:700])
    return p


def check(args, folder):
    fixture = folder / "test.pcap"
    fixture.write_bytes(adversarial())
    ref_csv = folder / "reference.csv"
    cases = [(p, []) for p in sorted(DATA.glob("*.pcap*"))]
    opts = ["--active-timeout", "10", "--idle-timeout", "5",
            "--expiration-check-interval", "2", "--early-export", "2"]
    cases.extend([(fixture, []), (fixture, opts)])
    cases.extend((p, []) for p in args.extra)
    count = 0
    for p, extra in cases:
        for schema in args.schemas:
            for clean in (False, True):
                flags = ["-f", schema, *extra]
                if clean:
                    flags.append("--drop-contaminant-features")
                run([args.rust, "--threads", "1", "--header", *flags,
                     "-o", "csv", "--export-path", ref_csv, "pcap", p])
                expected = ref_csv.read_text()
                for backend in args.backends:
                    batch = args.batch or (7 if p == fixture else 131072)
                    actual = run([args.exe, "--backend", backend, "--batch", str(batch),
                                  *flags, "pcap", p]).stdout
                    compare(expected, actual, (p.name, schema, clean, backend, extra))
                    count += 1
    print(f"{count} CSV comparisons passed")
    good = record(0, frame())
    for bad in [struct.pack("<IIII", 1, 0, 262145, 0),
                struct.pack("<IIII", 1, 1000000, 0, 0)]:
        fixture.write_bytes(HEADER + good + bad)
        assert len(run([args.exe, "-f", "basic", fixture], False).stdout.splitlines()) == 2
    fixture.write_bytes(HEADER + good + good[:-1])
    p = run([args.exe, "-f", "basic", fixture])
    assert "truncated" in p.stderr and len(p.stdout.splitlines()) == 2
    original = fixture.read_bytes()
    for flags in (["--batch", "0"], ["--threads", "-1"], ["--export-path", fixture]):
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
