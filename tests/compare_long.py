"""Cross the streaming run limit in both directions with live TCP histories."""

import argparse
import struct
import tempfile
from pathlib import Path

from compare import HEADER, ROOT, REFERENCE, SCHEMAS, compare, frame, record, run
from compare_multi import counters


def variable_runs():
    """A key alternates between regular and oversized runs. Mid-stream
    sequence wrap and sparse histories must survive both handoffs.
    """
    data = bytearray(HEADER)
    background = [frame(k, k % 2, proto=17) for k in range(500, 787)]
    seq = [0, 0, 0, 0]
    for i in range(12 * 8192):
        section = i // 16384
        ts = i * 271
        active = (i % 8 < 6 if section in (1, 4)
                  else i % 16 == 1 if section != 3 else False)
        if i in (41333, 50880, 65011):
            ts = {41333: 13, 50880: 20, 65011: 30}[i] * 1_000_000
            packet = b""
        elif active:
            key = int(section == 4 and i % 8 in (2, 3, 5))
            side = (i // 8) % 2
            j = key * 2 + side
            seq[j] += 1
            index = seq[j] - (1 if seq[j] % 19 == 3 else 0)
            packet = frame(4100 + key, side, payload=b"abc",
                           flags=20 if i in (28995, 71264) else 16,
                           seq=(0xFFFFFF00 + index * 7) % (1 << 32))
        else:
            packet = background[i % len(background)]
        data.extend(record(ts, packet.ljust(112, b"\0")))
    return data


def boundary(n, count=1):
    """One or more full runs plus a regular UDP cohort."""
    block = bytearray(HEADER)
    for k in range(count):
        block.extend(record(100, frame(4300 + k, proto=17).ljust(112, b"\0")) * n)
    block.extend(b"".join(record(200, frame(k, proto=17).ljust(112, b"\0"))
                         for k in range(500, 1012)) * 24)
    return block


def interleaved_histories():
    """Seventeen independent histories with synchronized early and final exports."""
    data = bytearray(HEADER)
    background = [frame(k, k % 2, proto=17) for k in range(500, 787)]
    for i in range(5201):
        ts = i * 5000 + (6_000_000 if i >= 3880 else 0)
        for key in range(17):
            # Sparse, wrapping histories and a repeat on the same side.
            index = i - 2 if i % 31 == 4 else i
            packet = frame(5200 + key, i % 2, payload=b"abc",
                           flags=20 if i % 1427 == 1426 else 16,
                           seq=(0xFFFFFF00 + 7 * index + key) % (1 << 32))
            data.extend(record(ts, packet.ljust(112, b"\0")))
        data.extend(record(ts, background[i % len(background)].ljust(112, b"\0")))
    return data


def dominant_history():
    """A single host key with enough records to split its feature updates."""
    data = bytearray(HEADER)
    background = [frame(k, k % 2, proto=17) for k in range(500, 1012)]
    for i in range(196608):
        ts = 31 * i + (6_000_001 if i >= 83003 else 0)
        if i % 4 == 3:
            packet = background[(i // 4) % len(background)]
        else:
            visit = i - i // 4
            # Start on a SYN+ACK, wrap both histories, repeat some
            # intervals and change direction in the middle of a bulk.
            side = (visit // 9) % 2
            index = visit - (1 if visit % 31 == 4 else 0)
            flags = 18 if not visit else 20 if visit == 100001 else 16
            packet = frame(441, side, flags, (0xFFFFFF00 + index * 7) % (1 << 32),
                           visit // 4, b"abc" if visit % 13 else b"", ipv6=True,
                           window=visit % 1511)
            if visit % 257 == 44:
                ts -= 105
        data.extend(record(ts, packet.ljust(112, b"\0")))
    return data


def check(args, folder):
    fixture = folder / "test.pcap"
    csv = folder / "out.csv"
    command = [args.exe, "--backend", "gpu", "--gpus", str(args.gpus),
               "--gpu-exchange", args.gpu_exchange, "--threads", "4", "--window-mib", "1",
               "--gpu-stream-keys", "4096", "--stats"]
    clocks = ["--expiration-check-interval", "5", "--active-timeout", "18",
              "--idle-timeout", "4", "--early-export", "3"]
    checks = 0

    def prove(flags, tile, *, host=None, retry=False):
        nonlocal checks
        run([args.rust, "--threads", "1", "--header", "--output", "csv",
             "--export-path", csv, *flags, "pcap", fixture])
        reference = csv.read_text()
        result = run([*command, "--gpu-tile-mib", str(tile), *flags, fixture])
        compare(reference, result.stdout, (flags, tile))
        stats = counters(result)
        if retry:
            assert "stream_rejected spill" in result.stderr, result.stderr
            assert stats["stream_files"] == stats["gpu_packets"] == "0", stats
        else:
            assert stats["stream_files"] == "1" and stats["host_decoded"] == "0", stats
            gpu = int(stats["gpu_packets"])
            cpu = int(stats["host_packets"])
            assert gpu > 0 and gpu + cpu == int(stats["packets"]), stats
            tags = int(stats["stream_host_runs"])
            assert (tags > 0) == (cpu > 0) and tags * 4097 <= cpu, stats
            if host is not None:
                assert cpu == host, stats
            else:
                assert cpu > 0, stats
            if args.gpus == 2:
                for k in ("gpu0_packets", "gpu1_packets", "gpu0_decoded", "gpu1_decoded"):
                    assert int(stats[k]) > 0, stats
        checks += 1
        return stats

    fixture.write_bytes(variable_runs())
    for name in SCHEMAS[:-1]:
        for extra in ([], clocks):
            flags = ["-f", name, *extra]
            stats = prove(flags, 1)
            if args.gpus == 1:
                assert int(stats["host_packets"]) == 12288, stats
            result = run([*command, "--gpu-tile-mib", "1", *flags, "--output", "none",
                          fixture, fixture])
            count = counters(result)
            assert count["stream_files"] == "2", count
            for key in ("rows", "gpu_packets", "host_packets", "stream_host_runs"):
                assert int(count[key]) == 2 * int(stats[key]), count
    both = prove(["-f", "rustiflow", *clocks], 2)
    if args.gpus == 1:
        assert int(both["host_packets"]) == 24576, both
    # Keep any earlier exports private through a malformed suffix.
    fixture.write_bytes(variable_runs() + struct.pack("<IIII", 1, 1000000, 0, 0))
    expected = run([args.exe, "--backend", "cpu", *clocks, fixture], False)
    got = run([*command, "--gpu-tile-mib", "1", *clocks, fixture], False)
    compare(expected.stdout, got.stdout, "valid prefix after mixed reduction")
    assert "stream_rejected" in got.stderr, got.stderr
    checks += 1
    for length in (4096, 4097):
        fixture.write_bytes(boundary(length))
        prove(["-f", "basic"], 1, host=length if length > 4096 else 0)
    # A single final tile with 512 regular keys and one new long key.
    # Omitting that key from the launch bound drops the last export.
    fixture.write_bytes(boundary(4097))
    final = prove(["-f", "rustiflow"], 4, host=4097)
    assert final["rows"] == "513", final
    if args.gpus == 1:
        assert final["stream_peak_keys"] == "513", final
        assert final["stream_host_runs"] == "1", final
    fixture.write_bytes(interleaved_histories())
    for workers in (args.gpus, 3, 8):
        command[command.index("--threads") + 1] = str(workers)
        stats = prove(["-f", "rustiflow", *clocks], 16, host=17 * 5201)
        assert stats["stream_host_runs"] == "17", stats
    command[command.index("--threads") + 1] = "4"
    fixture.write_bytes(dominant_history())
    for flags in (["-f", "rustiflow"], ["-f", "cic", "--drop-contaminant-features"],
                  ["-f", "rustiflow", *clocks]):
        only = prove(flags, 32, host=147456)
        assert only["stream_host_runs"] == "1", only
    if args.limits and args.gpus == 1:
        for ways in (253, 254):
            fixture.write_bytes(boundary(4097, ways))
            prove(["-f", "basic"], 128, host=ways * 4097, retry=ways > 253)
    print(f"{checks} long-run comparisons passed")


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("--exe", type=Path, default=ROOT / "build/mojopps")
    cli.add_argument("--rust", type=Path, default=REFERENCE / "target/release/rustiflow")
    cli.add_argument("--gpus", type=int, choices=[1, 2], default=1)
    cli.add_argument("--gpu-exchange", choices=["auto", "staged", "peer"], default="auto")
    cli.add_argument("--limits", action="store_true", help="Exercise the full tag range on one GPU")
    with tempfile.TemporaryDirectory() as root:
        check(cli.parse_args(), Path(root))
