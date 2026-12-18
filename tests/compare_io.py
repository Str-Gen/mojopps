"""Cross windows, record headers, payloads, and unusually large pcapng blocks."""

import argparse
import itertools
import struct
import tempfile
from pathlib import Path

from compare import HEADER, ROOT, compare, frame, record, run, section, skew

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
    return (
        start
        + stride
        + b"".join(
            record(10 + i, frame(443, proto=17, payload=b"x" * (i % 37))) for i in range(23000)
        )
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


def ipv4_hash(addr, port, proto=17):
    """Independent model for the packet endpoints in compare.frame."""

    def lane(v, port):
        x = (((v ^ (v >> 16)) * 0x9E3779B1) + port) & 0xFFFFFFFF
        return x ^ (x >> 13)

    salt = 3 * lane(0, 56789) + lane(0x08080808, port) + 3 * lane(0, port) + proto
    h = (lane(addr, 56789) + salt) & 0xFFFFFFFF
    h = ((h ^ (h >> 16)) * 0x7FEB352D) & 0xFFFFFFFF
    h = ((h ^ (h >> 15)) * 0x846CA68B) & 0xFFFFFFFF
    return h ^ (h >> 16)


def collisions():
    """Make 160 UDP keys contend for the same 128-probe neighborhood."""
    packets = []
    for addr in range(0x0A000001, 0x0A100000):
        if ipv4_hash(addr, 222) & 1023 == 3:
            p = bytearray(frame(222, proto=17))
            p[26:30] = addr.to_bytes(4, "big")
            packets.append(bytes(p))
            if len(packets) == 160:
                break
    assert len(packets) == 160
    return HEADER + b"".join(record(i, p) for i, p in enumerate(packets + list(reversed(packets))))


def partitions(exe, folder):
    for make in (collisions, skew):
        fixture = folder / f"{make.__name__}.pcap"
        fixture.write_bytes(make())
        common = [
            exe,
            "--stats",
            "-f",
            "basic",
            "--expiration-check-interval",
            "0",
            "--active-timeout",
            "10",
            "--idle-timeout",
            "5",
            "--early-export",
            "2",
        ]
        expected = run([*common, "--backend", "cpu", fixture]).stdout
        for n in (1, 2, 4, 16):
            p = run([*common, "--backend", "gpu", "--gpu-partitions", str(n), fixture])
            assert f"gpu_partitions {n} " in p.stderr, p.stderr
            if make == collisions and n == 1:
                assert "gpu_packets 256 " in p.stderr and "rows 160 " in p.stderr, p.stderr
            compare(expected, p.stdout, (make.__name__, n))
    print("8 GPU partition comparisons passed")


def framing(exe, folder):
    """Test exact joins, decoy headers, clocks, empty records and truncated tails."""
    fixture = folder / "framing.pcap"
    fake = record(5, b"x") + record(6, b"y")
    frames = [frame(300 + i, proto=17, payload=b"x" * 70) for i in range(31)]
    regular = b"".join(record(i, frames[i % 31]) for i in range(8192))
    assert len(regular) == WINDOW
    # A complete 58-byte UDP record stream once exhausted offset slots
    # in the last segment, sending the entire middle window to the host.
    short = [frame(1300 + i, proto=17) for i in range(31)]
    n_short = (WINDOW + 57) // 58
    compact = b"".join(record(i, short[i % 31]) for i in range(n_short))
    assert len(compact) == n_short * 58
    # Put a shifted candidate at segment 16 of a 1 MiB window with 24
    # bytes consumed. On a 2048-byte nominal step the first 16 segments
    # are 2052 bytes long. Parsing one byte early yields a plausible
    # 42 * 256 byte body followed by a second candidate in UDP payload.
    # This first candidate can never join the immediate successor.
    shifted = bytearray(regular)
    shifted[255 * 128:258 * 128] = (
        record(1, frame(620, proto=17, payload=b"x" * 135))
        + record(2, frame(621, proto=17))
        + record(3, frame(622, proto=17, payload=b"x" * 75))
    )
    q = 16 * 2052
    assert len(shifted) == WINDOW
    assert struct.unpack_from("<II", shifted, q + 8) == (42 * 256, 42 * 256)
    second = q + 16 + 42 * 256
    shifted[second:second + 17] = record(5, b"z")
    # Legal record headers inside UDP data, at many unrelated alignments.
    bait = frame(441, proto=17, payload=b"x" * 6 + fake + b"!" * 14)
    decoy = b"".join(record(i, bait) for i in range(12000))
    # A clock jump in a different key still expires idle connections.
    jump = b"".join(record(i + 150_000_000, frame(901, proto=17)) for i in range(13000))
    # Several scans inside one accelerated window, including backwards
    # jumps and undecodable frames. The last invalid record advances time.
    jumps = {0: 60, 2: 15, 17: 120, 2047: 181, 2048: 241, 7705: 305, 8191: 512}
    clock = b"".join(
        record(jumps.get(i, 1) * 1_000_000 + i,
               bytes(112) if i in (0, 2047, 8191) else frames[i % 31])
        for i in range(8192)
    )
    assert len(clock) == WINDOW
    options = [
        exe,
        "--stats",
        "-f",
        "basic",
        "--window-mib",
        "1",
        "--io",
        "pread",
        "--active-timeout",
        "120",
        "--idle-timeout",
        "30",
        "--early-export",
        "10",
    ]
    for label, middle in [
        ("dense", regular),
        ("compact", compact),
        ("shifted", shifted),
        ("decoys", decoy),
        ("timeout", jump),
        ("clock", clock),
        ("empty", record(5, b"") * 67000),
        ("jumbo", record(37, frames[0].ljust(9000, b"z")) * 128),
        ("cut", regular[:-1]),
    ]:
        tail = b"" if label == "cut" else regular
        # Match the first window's density to avoid a packet-store resize
        # on the regular tail obscuring this framing check.
        first = compact if label == "compact" else regular
        fixture.write_bytes(HEADER + first + middle + tail)
        expected = run([*options, "--backend", "cpu", fixture])
        actual = run([*options, "--backend", "gpu", fixture])
        compare(expected.stdout, actual.stdout, label)
        assert ("truncated" in actual.stderr) == (label == "cut"), actual.stderr
        if label in ("dense", "clock", "shifted"):
            assert "gpu_indexed 16384 " in actual.stderr, actual.stderr
        if label == "compact":
            assert f"gpu_indexed {n_short + 8192} " in actual.stderr, actual.stderr
    # Reject an invalid length or fraction without losing or duplicating the prefix.
    for frac, length in [(0, 262145), (1_000_000, 32)]:
        bad = struct.pack("<IIII", 1, frac, length, length) + bytes(32)
        fixture.write_bytes(HEADER + regular * 2 + bad + regular)
        expected = run([*options, "--backend", "cpu", fixture], False)
        actual = run([*options, "--backend", "gpu", fixture], False)
        assert len(expected.stdout.splitlines()) == 32
        compare(expected.stdout, actual.stdout, (frac, length))
    print("11 accelerator framing comparisons passed")


def budgets(exe, folder):
    """Cross the residency threshold without requiring a multi-gigabyte trace."""
    fixture = folder / "memory.pcap"
    records = [record(i, frame(100 + i, proto=17)) for i in range(64)]
    fixture.write_bytes(HEADER + b"".join(records) * 2048 + records[0])
    cmd = [exe, "--stats", "-f", "basic", "--io", "pread", "--window-mib", "1"]
    expected = run([*cmd, "--backend", "cpu", fixture])
    for mib, parts in [(1, 0), (15, 8), (32, 4), (64, 2), (128, 1)]:
        actual = run([*cmd, "--backend", "gpu", "--gpu-memory-mib", str(mib), fixture])
        assert f"gpu_partitions {parts} " in actual.stderr, actual.stderr
        assert f"gpu_packets {131073 if parts else 0} " in actual.stderr, actual.stderr
        compare(expected.stdout, actual.stdout, mib)
    profiled = run([*cmd, "--backend", "gpu", "--profile", fixture])
    compare(expected.stdout, profiled.stdout, "profile")
    timing = next(s for s in profiled.stderr.splitlines() if s.startswith("stages ")).split()[1:]
    stages = dict(zip(timing[::2], map(float, timing[1::2]), strict=True))
    for stage in ("assign", "reduce", "copy_results", "format", "write"):
        assert stages[stage + "_s"] > 0, stages
    assert "stages " not in actual.stderr
    print("5 GPU workspace comparisons and fenced profiling passed")


def sketch_collisions(exe, folder):
    """Equal 32-bit fingerprints must not merge distinct IPv6 endpoints."""
    fixture = folder / "sketch-collisions.pcap"
    packets = []
    # The fingerprint sums the four mixed words, so permutations preserve
    # every hash bit. Address equality still tests all four ordered words.
    src = itertools.permutations(range(0x20010DB8, 0x20010DBC))
    dst = itertools.permutations(range(0x20010DC8, 0x20010DCC))
    for i, (a, b) in enumerate(itertools.islice(itertools.product(src, dst), 160)):
        data = bytearray(frame(222, proto=17, ipv6=True))
        data[22:54] = struct.pack("!8I", *a, *b)
        packets.append(record(i, data))
    fixture.write_bytes(HEADER + b"".join(packets) * 2048)
    cmd = [exe, "--stats", "-f", "basic", "--io", "pread", "--window-mib", "1"]
    expected = run([*cmd, "--backend", "cpu", fixture])
    actual = run([*cmd, "--backend", "gpu", fixture])
    compare(expected.stdout, actual.stdout, "sketch collisions")
    assert "gpu_packets 262144 " in actual.stderr, actual.stderr
    assert "host_packets 65536 " in actual.stderr, actual.stderr
    assert "rows 160 " in actual.stderr, actual.stderr
    print("IPv6 sketch collision and bounded spill comparison passed")


def sparse(exe, folder):
    """Keep record offsets valid when auto switches to mapped header reads."""
    fixture = folder / "sparse.pcap"
    frames = [frame(900 + i, proto=17, payload=bytes(1400)) for i in range(7)]
    with fixture.open("wb") as out:
        out.write(HEADER)
        for i in range(18000):
            out.write(record(i, frames[i % len(frames)]))
    cmd = [exe, "--stats", "-f", "basic", "--threads", "4", "--window-mib", "4"]
    expected = run([*cmd, "--backend", "cpu", fixture])
    for mode in ("auto", "pread"):
        actual = run([*cmd, "--backend", "gpu", "--io", mode, fixture])
        selected = "mmap" if mode == "auto" else mode
        gathered = 0 if "transfer shared " in actual.stderr else 18000
        assert f"io {selected} " in actual.stderr, actual.stderr
        assert f"host_decoded {gathered}" in actual.stderr, actual.stderr
        assert "gpu_packets 18000 " in actual.stderr, actual.stderr
        compare(expected.stdout, actual.stdout, ("sparse", mode))
    for decoder in ("device", "host"):
        actual = run([*cmd, "--backend", "gpu", "--io", "pread",
                      "--gpu-decode", decoder, fixture])
        host = 18000 if decoder == "host" else 0
        assert f"host_decoded {host} " in " ".join(actual.stderr.split()) + " ", actual.stderr
        assert f"gpu0_decoded {18000 - host} " in actual.stderr, actual.stderr
        assert "gpu_packets 18000 " in actual.stderr, actual.stderr
        compare(expected.stdout, actual.stdout, ("sparse decoder", decoder))
    print("4 sparse header comparisons passed")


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
                        [
                            *common,
                            "--backend",
                            backend,
                            "--batch",
                            str(batch),
                            "--io",
                            mode,
                            fixture,
                        ]
                    )
                    assert f"records {n} " in current.stderr, current.stderr
                    assert ("truncated" in current.stderr) == truncated
                    if mode != "auto":
                        assert f"io {mode} " in current.stderr, current.stderr
                    compare(reference.stdout, current.stdout, (i, backend, mode, batch))
                    total += 1
    for flag, value in [
        ("--window-mib", "0"),
        ("--window-mib", "1025"),
        ("--io", "bogus"),
        ("--gpu-partitions", "3"),
        ("--gpu-partitions", "0"),
        ("--gpu-memory-mib", "0"),
        ("--gpu-memory-mib", "-1"),
    ]:
        run([args.exe, flag, value, fixture], False)
    print(total, "windowed capture comparisons passed")
    if "gpu" in args.backends:
        partitions(args.exe, folder)
        framing(args.exe, folder)
        budgets(args.exe, folder)
        sketch_collisions(args.exe, folder)
        sparse(args.exe, folder)


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("--exe", type=Path, default=ROOT / "build/mojopps")
    cli.add_argument("--backends", nargs="+", default=["cpu"])
    cli.add_argument("--io", nargs="+", default=["auto", "mmap", "pread"])
    with tempfile.TemporaryDirectory() as tmp:
        check(cli.parse_args(), Path(tmp))
