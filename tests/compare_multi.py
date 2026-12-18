"""Check stable flow ownership, global expiration and bounded exchange."""

import argparse
import random
import struct
import tempfile
from pathlib import Path

from compare import HEADER, REFERENCE, ROOT, compare, frame, record, run
from compare_io import collisions


def workload(seed):
    """Mix both directions, a spilled key and scan events on invalid frames."""
    rng = random.Random(seed)
    t = 1_700_000_000_000_000
    items = []
    for i in range(5201):
        t += 50
        items.append(record(t, frame(417, i % 2, proto=17)))
        if i % 13 == 0:
            key = rng.randrange(2000, 2050)
            seq = (0xFFFFFF00 + (i // 13) * 49 + rng.randrange(-128, 128)) % 2**32
            items.append(
                record(
                    t + 1,
                    frame(key, rng.randrange(2), seq=seq, payload=bytes(53), ipv6=bool(key % 2)),
                )
            )
        if i in (0, 199, 4872, 5162):
            # A single local boundary may have several distinct clock events.
            for advance in (1, 4, 9):
                items.append(record(t + advance * 1_000_000, bytes(5)))
            t += 7_000_000
    for advance in (3, 5, 14):
        items.append(record(t + advance * 1_000_000, bytes(5)))
    return HEADER + b"".join(items)


def snapshots():
    """Each owner must retry a wave with more exports than output slots."""
    frames = [frame(k, proto=17) for k in range(500, 756)]
    return HEADER + b"".join(
        record(i * 11_000_000 + j, packet)
        for i in range(97)
        for j, packet in enumerate(frames)
    )


def split_input():
    """A window-aligned split inside a record, scans and a heavy key."""
    records = bytearray(HEADER)
    jumps = {
        2047: 9, 32767: 15, 32768: 31, 32769: 10, 32770: 46,
        33023: 68, 33024: 59, 54212: 80, 65535: 140,
    }
    for i in range(65536):
        reverse = bool((i // 91) % 2)
        key = 501 + i % 91
        t = i * 1000
        if i in jumps:
            t = jumps[i] * 1_000_000
            packet = b""
        elif not i % 7:
            packet = frame(441, reverse, proto=17)
        else:
            packet = frame(
                key, reverse, ipv6=bool(key % 2),
                seq=(0xFFFFFF00 + (i // 182) * 13 + (17 if i % 5 == 0 else 0)) % 2**32,
                payload=b"x" * 13,
            )
        records.extend(record(t, packet.ljust(112, b"\0")))
    return records


def counters(p):
    fields = next(line.split() for line in p.stderr.splitlines() if line.startswith("backend "))
    return dict(zip(fields[::2], fields[1::2], strict=True))


def splits(args, folder):
    fixture = folder / "split.pcap"
    csv = folder / "split.csv"
    flags = [
        "-f", "rustiflow", "--expiration-check-interval", "5",
        "--active-timeout", "18", "--idle-timeout", "4", "--early-export", "3",
    ]
    command = [
        args.exe, "--backend", "gpu", "--stats", "--gpus", "2",
        "--gpu-routing", "split", "--window-mib", "1", "--io", "pread",
        "--threads", "4", *flags,
    ]
    records = split_input()
    mark = 4 << 20
    # The first genuine header after the mark is 24 bytes later.
    # This alternative adds a plausible header inside the preceding payload.
    for fake in (False, True):
        data = records.copy()
        if fake:
            data[mark : mark + 24] = record(73, bytes(8))
        fixture.write_bytes(data)
        run([
            args.rust, "--threads", "1", "--header", "--output", "csv",
            "--export-path", csv, *flags, "pcap", fixture,
        ])
        expected = csv.read_text()
        for parts, transport in [(2, "auto"), (8, "staged")]:
            p = run([*command, "--gpu-partitions", str(parts), "--gpu-exchange", transport, fixture])
            compare(expected, p.stdout, ("split", fake, parts))
            stats = counters(p)
            assert int(stats["split_records"]) == (0 if fake else 65536), p.stderr
            assert int(stats["gpu0_decoded"]) == (65536 if fake else 32768), p.stderr
            assert int(stats["gpu1_decoded"]) == (0 if fake else 32768), p.stderr
            assert int(stats["host_packets"]) > 4096, stats
            if transport == "staged":
                assert int(stats["staged_exchange_bytes"]) > 0 and not int(stats["peer_bytes"])
        if not fake:
            low = run([*command, "--gpu-memory-mib", "1", fixture])
            compare(expected, low.stdout, "split under memory pressure")
            assert counters(low)["split_records"] == "0"
    # Malformed input in either speculative reader must publish the same
    # valid prefix exactly once. A truncated final record is a warning.
    for offset in (mark - 104, mark + 24, mark + 24 + 129 * 128, -1):
        data = records.copy()
        if offset == -1:
            data.pop()
        else:
            struct.pack_into("<I", data, offset + 4, 1_000_000)
        fixture.write_bytes(data)
        expected = run([args.exe, "--backend", "cpu", *flags, fixture], offset == -1)
        p = run([*command, fixture], offset == -1)
        compare(expected.stdout, p.stdout, ("split prefix", offset))
        assert ("truncated" in p.stderr) == (offset == -1)
    print("9 split-reader comparisons passed")


def stores(args, folder):
    """Reuse under balanced ownership and reserve a fresh store under skew."""
    fixture = folder / "owners.pcap"
    csv = folder / "owners.csv"
    # Uniform ports fit the input capacity. An elephant displaces enough
    # packets to require a fresh destination. Consecutive ports produced a
    # 70/30 split with the original fingerprint. Keep that workload too,
    # allowing for evolution of the hash.
    uniform = random.Random(812).sample(range(1024, 65536), 4096)
    for name in ("uniform", "elephant", "consecutive"):
        ports = range(1024, 5120) if name == "consecutive" else uniform
        frames = [frame(port, proto=17).ljust(112, b"\0") for port in ports]
        with fixture.open("wb") as stream:
            stream.write(HEADER)
            for i in range(65536):
                key = 0 if name == "elephant" and i % 16 else i % len(frames)
                stream.write(record(i, frames[key]))
        run([args.rust, "--threads", "1", "--header", "--output", "csv",
             "--export-path", csv, "-f", "basic", "pcap", fixture])
        for method in ("auto", "staged"):
            actual = run([
                args.exe, "--backend", "gpu", "--stats", "--gpus", "2",
                "--gpu-routing", "split", "--gpu-exchange", method, "--window-mib", "1",
                "--io", "pread", "--threads", "4", "-f", "basic", fixture,
            ])
            reuse = int(name != "elephant")
            assert f" reuse {reuse} " in actual.stderr, actual.stderr
            stats = counters(actual)
            assert stats["split_records"] == "65536"
            if name == "consecutive":
                assert 0.45 < int(stats["gpu1_packets"]) / int(stats["packets"]) < 0.55, stats
            compare(csv.read_text(), actual.stdout, ("storage", method, name))
    print("6 balanced and skewed owner storage comparisons passed")


def check(args, folder):
    fixture = folder / "test.pcap"
    csv = folder / "reference.csv"
    flags = [
        "-f", "rustiflow", "--expiration-check-interval", "0",
        "--active-timeout", "10", "--idle-timeout", "5", "--early-export", "2",
    ]
    cases = [collisions(), workload(17), workload(1337), snapshots()]
    checks = 0
    for idx, data in enumerate(cases):
        fixture.write_bytes(data)
        run([
            args.rust, "--threads", "1", "--header", "--output", "csv",
            "--export-path", csv, *flags, "pcap", fixture,
        ])
        expected = csv.read_text()
        for parts in (2, 8):
            for transport in ("auto", "staged"):
                p = run([
                    args.exe, "--backend", "gpu", "--stats", "--gpus", "2",
                    "--gpu-routing", "compact", "--gpu-exchange", transport,
                    "--gpu-partitions", str(parts), "--batch", "131", *flags, fixture,
                ])
                compare(expected, p.stdout, (idx, parts, transport))
                stats = counters(p)
                count = int(stats["packets"])
                a, b, host = (int(stats[k]) for k in ("gpu0_packets", "gpu1_packets", "host_packets"))
                assert a + b + host == count and min(a, b) > 0, stats
                assert int(stats["gpu_compacted"]) == int(stats["records"]), stats
                peer, staged = (int(stats[k]) for k in ("peer_bytes", "staged_exchange_bytes"))
                assert 0 < peer + staged < int(stats["records"]) * 64, stats
                if transport == "staged":
                    assert not peer, stats
                if idx in (1, 2):
                    assert host == 5201, stats
                if idx == 3:
                    assert host == 0 and int(stats["rows"]) == 256 * 97, stats
                checks += 1
    print(f"{checks} owner and scan comparisons passed")


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("--exe", type=Path, default=ROOT / "build/mojopps")
    cli.add_argument("--rust", type=Path, default=REFERENCE / "target/release/rustiflow")
    cli.add_argument("--split-only", action="store_true")
    args = cli.parse_args()
    with tempfile.TemporaryDirectory() as tmp:
        if not args.split_only:
            check(args, Path(tmp))
        splits(args, Path(tmp))
        stores(args, Path(tmp))
