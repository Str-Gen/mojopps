"""Differential integration tests. Only the test harness needs Python and Rust."""

import argparse
from collections import defaultdict, deque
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
SCHEMAS = ("basic", "cidds", "cic", "rustiflow", "nfstream", "custom", "unsw-nb15")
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
        ip = struct.pack("!HIHBB", 0x86DD, 0x60000000, len(data), proto, 60)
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


def application():
    packets = []

    def add(t, *args, **kw):
        packets.append(record(t, frame(*args, **kw)))

    add(2_000_000, 80, flags=2, seq=100)
    add(2_050_000, 53, proto=17)
    add(2_125_000, 80, True, 18, 200, 101)
    add(2_250_000, 80, False, 16, 101, 201, b"HE")
    suffix = b"AD / HTTP/1.1\r\n\r\nGET /index HTTP/1.1\r\n\r\n"
    add(2_375_000, 80, False, 16, 103, 201, suffix)
    add(2_500_000, 80, False, 16, 103, 201, suffix)
    reply = (
        b"HTTP/1.1 200 OK\r\nContent-Length: 999\r\n\r\n"
        b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n5\r\nHello\r\n0\r\n\r\n"
    )
    for pos in range(0, len(reply), 13):
        add(2_625_000 + pos, 80, True, 16, 201 + pos, 103 + len(suffix), reply[pos : pos + 13])
    add(3_000_000, 21, flags=2, seq=900)
    add(3_125_000, 21, False, 16, 901, 0, b"USER sample\r\nPA")
    add(3_250_000, 21, False, 16, 916, 0, b"SS example\r\nQUIT\r\n")
    add(
        4_000_000,
        8080,
        seq=900,
        payload=b"POST /path HTTP/1.1\r\nContent-Length: 4\r\n\r\ndata",
        ipv6=True,
    )
    add(
        4_000_100,
        8080,
        True,
        16,
        100,
        0,
        b"HTTP/1.0 200 OK\r\nContent-Encoding: gzip\r\n\r\nabc",
        ipv6=True,
    )
    add(5_000_000, 8000, seq=123, payload=b"GET / HTTP/1.1\r\n")
    add(5_000_100, 8000, seq=222, payload=b"\r\n")
    for i in range(125):
        add(8_000_000, 51000 + i, proto=17, ipv6=(i % 2 == 1))
    add(12_000_000, 53000, proto=17)
    return HEADER + b"".join(packets)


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


def split_history():
    """Fill all interval slots, from both ends, with no gaps in storage."""
    data = bytearray(HEADER)
    for i in range(1024):
        for offset, reverse in enumerate((True, False)):
            seq = (0xFFFFF800 + 4 * i) & 0xFFFFFFFF
            data.extend(record(2 * i + offset, frame(777, reverse, seq=seq, payload=b"ab")))
    # A second key reuses each direction's oldest slot, then fills gaps.
    for i in range(1600):
        for offset, reverse in enumerate((False, True)):
            seq = i * 4 if i < 1200 else (i - 1200) * 4 + 2
            data.extend(record(2048 + 2 * i + offset, frame(778, reverse, seq=seq, payload=b"cd")))
    return bytes(data)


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


def _inexact(x):
    return isinstance(x, float) or (isinstance(x, str) and any(c in x for c in ".eE"))


def _difference(names, a, b):
    for name, x, y in zip(names, a, b, strict=True):
        if x == y:
            continue
        if _inexact(x) or _inexact(y):
            # A relative tolerance on epoch times can hide milliseconds.
            rel = 0 if "timestamp" in name.lower() else 1e-12
            try:
                if math.isclose(float(x), float(y), rel_tol=rel, abs_tol=1e-9):
                    continue
            except (TypeError, ValueError):
                pass
        return name, x, y
    return None


def _match_group(names, left, right):
    """Cover both multisets. A close match can have more than one candidate."""
    if len(left) != len(right):
        return False
    assigned = [-1] * len(left)
    owner = [-1] * len(right)
    for start, row in enumerate(left):
        if owner[start] < 0 and not _difference(names, row, right[start]):
            assigned[start] = owner[start] = start
            continue
        # A greedy choice can strand a later row. Find an alternating
        # path to an unused row, then reverse assignments along the path.
        queue = deque([start])
        via = {}
        while queue:
            i = queue.popleft()
            for j, candidate in enumerate(right):
                if j in via or _difference(names, left[i], candidate):
                    continue
                via[j] = i
                if owner[j] >= 0:
                    queue.append(owner[j])
                    continue
                while j >= 0:
                    i = via[j]
                    owner[j] = i
                    assigned[i], j = j, assigned[i]
                break
            else:
                continue
            break
        else:
            return False
    return True


def _match_unordered(names, left, right):
    # A tiny difference in an early float can swap rows whose later
    # flags differ. Restrict the search to matching exact fields.
    exact = [i for i in range(len(names))
             if not any(_inexact(row[i]) for rows in (left, right) for row in rows)]

    def groups(rows):
        result = defaultdict(list)
        for row in rows:
            result[tuple(row[i] for i in exact)].append(row)
        return result

    a, b = groups(left), groups(right)
    return a.keys() == b.keys() and all(_match_group(names, a[k], b[k]) for k in a)


def compare_rows(names, left, right, label):
    assert len(left) == len(right), (label, len(left), len(right))
    ordered = "ct_srv_src" in names
    if not ordered:
        left, right = sorted(left), sorted(right)
    for a, b in zip(left, right, strict=True):
        problem = _difference(names, a, b)
        if problem:
            if not ordered and _match_unordered(names, left, right):
                return
            raise AssertionError((label, a[0], *problem))


def compare(expected, actual, label):
    def parse(data):
        rows = list(csv.reader(io.StringIO(data)))
        assert rows, label
        assert all(len(r) == len(rows[0]) for r in rows), (label, "row width")
        return rows[0], rows[1:]

    header, left = parse(expected)
    names, right = parse(actual)
    assert header == names, (label, header, names)
    compare_rows(header, left, right, label)


def run(cmd, ok=True):
    p = subprocess.run(cmd, check=False, text=True, capture_output=True)
    assert (p.returncode == 0) == ok, (cmd, p.returncode, p.stderr[:700])
    return p


def program(args, backend, schema=None):
    cmd = [args.exe, "--backend", backend]
    if backend == "gpu" and args.gpu_decode:
        cmd.extend(["--gpu-decode", args.gpu_decode])
    if backend == "gpu" and args.gpu_stripes and schema != "unsw-nb15":
        cmd.extend(["--gpu-stripes", str(args.gpu_stripes)])
    if backend == "gpu" and args.gpus == 2:
        cmd.extend(["--gpus", "2", "--gpu-exchange", args.gpu_exchange])
        if args.gpu_routing:
            cmd.extend(["--gpu-routing", args.gpu_routing])
    return cmd


def device_options(cli):
    cli.add_argument("--gpu-decode", choices=["auto", "host", "device"])
    cli.add_argument("--gpu-stripes", type=int)
    cli.add_argument("--gpus", type=int, choices=[1, 2], default=1)
    cli.add_argument("--gpu-routing", choices=["mirror", "compact", "split"])
    cli.add_argument("--gpu-exchange", choices=["auto", "peer", "staged"], default="auto")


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
    app_file = folder / "application.pcap"
    app_file.write_bytes(application())
    cases.extend((p, []) for p in args.extra)
    count = 0
    for p, extra in cases:
        for schema in args.schemas:
            for clean in (False, True):
                if p == fixture and extra and schema == "unsw-nb15":
                    # The final backwards jump violates this schema's
                    # watermark. The rejection is tested separately below.
                    continue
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
                            *program(args, backend, schema),
                            "--batch",
                            str(batch),
                            "--stats",
                            *flags,
                            "pcap",
                            p,
                        ]
                    )
                    if p not in args.extra:
                        needs_host = schema == "unsw-nb15" or (
                            schema not in ("basic", "cidds", "custom") and "gpu_fp64 0 " in actual.stderr
                        )
                        expected_reducer = "cpu" if needs_host else backend
                        assert f"reducer {expected_reducer} " in actual.stderr, actual.stderr
                    compare(expected, actual.stdout, (p.name, schema, clean, backend, extra))
                    count += 1
    if "unsw-nb15" in args.schemas:
        invalid = ["-f", "unsw-nb15", *opts, "pcap", fixture]
        rejected = run([args.rust, "--threads", "1", "-o", "print", *invalid], False)
        assert "watermark" in rejected.stderr
        for backend in args.backends:
            rejected = run([*program(args, backend, "unsw-nb15"), *invalid], False)
            assert "watermark" in rejected.stderr
        for extra in [[], opts, ["--drop-contaminant-features"]]:
            flags = ["-f", "unsw-nb15", *extra]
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
                    app_file,
                ]
            )
            for backend in args.backends:
                actual = run([*program(args, backend, "unsw-nb15"), "--batch", "5", *flags, app_file])
                compare(ref_csv.read_text(), actual.stdout, (app_file.name, backend, extra))
                count += 1
    if "rustiflow" in args.schemas:
        # Force code paths that small fixtures cannot reach, including
        # arena growth, overflow of the history and selective host spill.
        every_record = [*opts]
        every_record[every_record.index("--expiration-check-interval") + 1] = "0"
        for make, opts, reducer in [
            (skew, every_record, "mixed"),
            (tcp, [], "gpu"),
            (split_history, [], "gpu"),
        ]:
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
                actual = run([*program(args, backend), "--stats", *flags, fixture])
                uses_gpu = backend == "gpu" and "gpu_fp64 0 " not in actual.stderr
                expected_reducer = reducer if uses_gpu else "cpu"
                assert f"reducer {expected_reducer} " in actual.stderr, actual.stderr
                compare(ref_csv.read_text(), actual.stdout, (make.__name__, backend))
                count += 1
    print(f"{count} CSV comparisons passed")
    good = record(0, frame())
    for bad in [struct.pack("<IIII", 1, 0, 262145, 0), struct.pack("<IIII", 1, 1000000, 0, 0)]:
        fixture.write_bytes(HEADER + good + bad)
        for backend in args.backends:
            actual = run([*program(args, backend), "-f", "basic", fixture], False)
            assert len(actual.stdout.splitlines()) == 2
    fixture.write_bytes(HEADER + good)
    for backend in args.backends:
        cmd = [*program(args, backend), "--stats", "-f", "basic"]
        single = run([*cmd, fixture]).stdout.splitlines()
        both = run([*cmd, fixture, fixture])
        assert both.stdout.splitlines() == single + single[1:]
        assert "files 2 records 2 packets 2 rows 2" in both.stderr
        assert run([*cmd, "--no-header", "--", fixture]).stdout.splitlines() == single[1:]
        assert not run([*cmd, "-o", "none", fixture]).stdout
    fixture.write_bytes(HEADER + good + good[:-1])
    for backend in args.backends:
        p = run([*program(args, backend), "-f", "basic", fixture])
        assert "truncated" in p.stderr and len(p.stdout.splitlines()) == 2
    original = fixture.read_bytes()
    alias = folder / "alias.pcap"
    alias.hardlink_to(fixture)
    for flags in (
        ["--batch", "0"],
        ["--threads", "-1"],
        ["--gpus", "2"],
        ["--backend", "gpu", "--gpu-stripes", "0"],
        ["--backend", "gpu", "--gpu-stripes", "129"],
        ["--backend", "gpu", "--gpu-stripes", "2", "--gpus", "2", "--gpu-routing", "split"],
        ["--backend", "gpu", "--gpu-stripes", "2", "--gpus", "2", "--gpu-routing", "compact"],
        ["--backend", "gpu", "--gpu-stripes", "2", "--gpus", "2", "--gpu-exchange", "peer"],
        ["--backend", "gpu", "--gpu-stripes", "2", "-f", "unsw-nb15"],
        ["--backend", "gpu", "--gpus", "0"],
        ["--backend", "gpu", "--gpus", "3"],
        ["--backend", "gpu", "--gpu-exchange", "peer"],
        ["--backend", "gpu", "--gpus", "2", "--gpu-exchange", "bogus"],
        ["--export-path", fixture],
        ["--export-path", alias],
        ["--export-path", alias, section_file],
    ):
        run([args.exe, *flags, fixture], False)
        assert fixture.read_bytes() == original
    print("Capture and argument error checks passed")


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    device_options(cli)
    cli.add_argument("--exe", type=Path, default=ROOT / "build/mojopps")
    cli.add_argument("--rust", type=Path, default=REFERENCE / "target/release/rustiflow")
    cli.add_argument("--backends", nargs="+", default=["cpu"])
    cli.add_argument("--schemas", nargs="+", default=SCHEMAS)
    cli.add_argument("--extra", nargs="+", type=Path, default=[])
    cli.add_argument("--batch", type=int)
    with tempfile.TemporaryDirectory() as tmp:
        check(cli.parse_args(), Path(tmp))
