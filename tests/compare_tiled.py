"""Exercise cross-tile state, capture clocks and atomic GPU publication."""

import argparse
import random
import struct
import tempfile
from pathlib import Path

from compare import HEADER, REFERENCE, ROOT, SCHEMAS, compare, frame, record, run
from compare_io import collisions, ipv4_hash, ng
from compare_multi import counters, split_input


def interrupted(kind):
    """Stop the independent prefix at every offset of a 64-packet run."""
    data = bytearray(HEADER)
    for tile in range(6):
        epoch = 1_700_000_000_000_000 + tile * 1_300_000
        for i in range(8192):
            visit, key = divmod(i, 128)
            at = (key + 19 * tile) % 64
            reverse = (key + visit + tile) % 2 if key % 3 else bool(visit % 9)
            ts = epoch + i * 11
            flags = 18 if visit == 0 and key % 4 else 16
            if kind == "close":
                if visit == at and (key < 64 or tile in (2, 4)):
                    flags = 4 if key % 2 == 0 else 17
                if visit == at + 1 and key < 64 and key % 2 == 0:
                    flags = 18
            elif kind == "scan":
                if visit == at:
                    ts += 5_000_000 + key % 3 - 1
                elif visit == at + 1 and key % 7 == 0:
                    ts -= 30_000_000
                if i in (0, 3131, 8191) and tile in (1, 3):
                    data.extend(record(epoch + 16_000_000, bytes(112)))
                    continue
            else:
                if visit == at:
                    ts -= 25_000_000
                if visit + 1 == at and not key % 5:
                    flags = 4
            seq = (0xFFFFFF00 + (tile * 13 + visit) * 19) % 2**32
            if key % 7 == 0:
                seq = (seq - 19 * (visit % 4)) % 2**32
            same = key == 127
            packet = bytearray(frame(
                56789 if same else 21000 + key, reverse, flags, seq, (seq + 19) % 2**32,
                b"abc" if visit % 4 else b"", ipv6=key % 5 == 1, window=0 if visit % 11 == 0 else 37,
            ))
            if same:
                packet[30:34] = packet[26:30]
            data.extend(record(ts, packet.ljust(112, b"\0")))
    return data


def prefix_limits():
    """Exercise all 4,096 regular positions with full, empty and partial directions."""
    data = bytearray(HEADER)
    for key, stop in enumerate((4096, 4095, 0, 1, 17, 33, 4096, 4095)):
        for i in range(4096):
            reverse = key % 2 if key < 4 else i % 2
            seq = (0xFFFFFFF0 + i) % 2**32
            p = frame(41000 + key, reverse, 4 if i == stop else 16, seq, 1, b"x")
            data.extend(record(1_700_000_000_000_000 + 4096 * key + i, p.ljust(112, b"\0")))
    return data


def history(keys=3):
    """Wrap, promote both directions, overflow the 1024-range cap and revisit."""
    headers = [frame(k, proto=17) for k in range(500, 787)]
    block = bytearray(HEADER)
    for i in range(65536):
        index, side = divmod(i, 2)
        if i % 16 < 2:
            packet = frame(
                4000 + (index // 8) % keys, side, payload=b"abc",
                seq=(0xFFFFFF00 + (index // (8 * keys)) * 7) % (1 << 32),
            )
        elif i % 16 == 2:
            packet = frame(4000, seq=0xFFFFFF00, payload=b"abc")
        else:
            packet = headers[i % len(headers)]
        block.extend(record(i * 3, packet.ljust(112, b"\0")))
    return block


def directions():
    """Mix uninterrupted runs and ordinary expiration within the same tile."""
    rng = random.Random(505)
    data = bytearray(HEADER)
    seq = [[0xFFFFFF00, 0xFFFFFF40] for _ in range(257)]
    for i in range(65536):
        visit, key = divmod(i, len(seq))
        t = 1_700_000_000_000_000 + i * 41 + rng.randrange(89)
        if i in (24576, 57343):
            # One scan on a skipped packet, then a clock regression.
            data.extend(record(t + i // 10000 * 9_000_000, bytes(112)))
            continue
        if key == 3 and visit >= 67:
            t += 6_000_000
        reverse = rng.randrange(2)
        flags = 18 if visit % 64 == 0 else 16
        if key % 13 == 2 and visit % 64 == 63:
            flags = 4
        if key % 19 == 11 and visit % 64 == 31:
            flags = 17
        size = rng.randrange(29)
        pos = seq[key][reverse]
        packet = bytearray(frame(
            56789 if key == 2 else 7200 + max(key, 1), reverse, flags, pos,
            seq[key][1 - reverse], bytes(size), proto=17 if key % 7 == 4 else 6,
            ipv6=key != 2 and (key < 2 or key % 3 == 2),
            window=0 if i % 23 == 0 else rng.randrange(65536),
        ))
        if key < 2:
            # Permuting the IPv6 words preserves the entire fingerprint.
            # Both directions must still match only their own full key.
            start = 38 if reverse else 22
            words = (2, 1, 3, 4) if key else (1, 2, 3, 4)
            packet[start:start + 16] = struct.pack("!IIII", *words)
        elif key == 2:
            # Equal endpoints require special handling of a first SYN+ACK.
            packet[26:34] = bytes([10, 0, 0, 1]) * 2
        if visit % 11:
            seq[key][reverse] = (pos + size) & 0xFFFFFFFF
        data.extend(record(t, packet.ljust(112, b"\0")))
    return data


def scan_boundary():
    """Only a skipped record reaches the deadline, then the clock regresses."""
    base = 1_700_000_000_000_000
    data = bytearray(HEADER)
    background = [frame(6000 + k, proto=17) for k in range(128)]
    for i in range(4 * 8192):
        tile, slot = divmod(i, 8192)
        ts = base + 2_000_000
        packet = background[slot % len(background)]
        if i == 0:
            ts = base
            packet = b""
        elif tile == 2 and slot == 64:
            ts = base + 5_000_000
            packet = b""
        elif 1 <= slot % 64 <= 6 and slot < 128:
            k = slot % 64 - 1
            if k < 3:
                # The last timestamp puts the idle deadline one microsecond
                # before, exactly on or one microsecond after the scan.
                ts = base + 1_000_000 + k - 1
            elif tile == 2 and slot < 64:
                # Regress within a retained session. Its earliest timestamp
                # moves the active deadline across the same three points.
                ts = base + k - 4
            packet = frame(9100 + k, slot > 64, seq=101 + tile, payload=b"x")
        data.extend(record(ts, packet.ljust(112, b"\0")))
    return data


def resets(step):
    """Four complete tiles with exactly two batches of terminal keys."""
    data = bytearray(HEADER)
    for i in range(4 * 8192):
        tile, slot = divmod(i, 8192)
        visit, key = divmod(slot, 256)
        reset = step and key % step == 0 and visit == 20 and tile % 2
        flags = 4 if reset else 18 if visit == 0 else 16
        # Promote eight histories, including one that reopens after a reset.
        seq = 100 + i if key < 8 else 100 + 48 * tile + 3 * (visit // 2)
        packet = frame(2000 + key, visit % 2, flags, seq, seq - 3, b"abc")
        data.extend(record(1_700_000_000_000_000 + 40 * i, packet.ljust(112, b"\0")))
    return data


def transitions(seed):
    """Reuse and reopen keys on both sides of the short-run threshold."""
    rng = random.Random(seed)
    data = bytearray(HEADER)
    seq = [[0xFFFFFF00, 0xFFFFFF40] for _ in range(4096)]
    for tile, width in enumerate((1401, 191, 1024, 1025, 64, 4096, 43, 1023)):
        for i in range(8192):
            key = i % width
            ts = 1_700_000_000_000_000 + tile * 720_000 + i * 41
            if tile in (4, 7) and i == 500:
                data.extend(record(ts + 9_000_000, bytes(112)))
                continue
            if key == 1 and tile == 3:
                ts -= 5_500_000
            side = rng.randrange(2)
            payload = rng.choice((0, 0, 1, 2, 20, 32))
            pos = seq[key][side]
            if rng.randrange(8):
                seq[key][side] = (pos + payload) & 0xFFFFFFFF
            # Reopen previously closed keys with SYN+ACK and with bare
            # data. Leave other keys in flight through the same tiles.
            flags = 16
            if i + width >= 8192 and key % 3 == 0:
                flags = 4
            elif i < width and key % 6 == 0:
                flags = 18
            elif key % 37 == 0 and i + width >= 8192:
                flags = 17
            packet = frame(
                5000 + key, side, flags, pos, seq[key][1 - side], bytes(payload),
                proto=17 if key % 7 == 4 else 6, ipv6=key % 5 == 0,
                window=0 if i % 23 == 0 else rng.randrange(65536),
            )
            data.extend(record(ts + rng.randrange(200), packet.ljust(112, b"\0")))
    return data


def changing_density():
    """Follow a sparse pair of ranges with much denser windows, then shrink."""
    data = bytearray(HEADER)
    background = [frame(k, k % 2, proto=17) for k in range(500, 787)]
    ordinal = 0
    for size in (4096, 4096, 64, 64, 128, 128, 2048, 2048):
        for _ in range((1 << 20) // size):
            ts = ordinal * 511
            packet = background[ordinal % len(background)]
            if ordinal in (8193, 32805):
                # Scans from a skipped packet, followed by a clock regression.
                ts += 10_000_000
                packet = b""
            data.extend(record(ts, packet.ljust(size - 16, b"\0")))
            ordinal += 1
    return data


def absent(seed):
    """A missing key can expire on an invalid frame in a different tile."""
    rng = random.Random(seed)
    data = bytearray(HEADER)
    # Even if the hash changes, route every filler key to the other
    # device. The owner of the idle key receives only the invalid records
    # in the middle tiles, or no records at all.
    owner = int(seed == 1337)
    port = next(k for k in range(700, 800) if ipv4_hash(0x0A000001, k, 6) >> 31 == owner)
    ports = [k for k in range(1300, 3000) if ipv4_hash(0x0A000001, k) >> 31 != owner]
    assert len(ports) >= 256
    frames = [frame(ports[i // 2], i % 2, proto=17) for i in range(512)]
    for i in range(65536):
        t = i * 31
        if i in (0, 100, 55000):
            packet = frame(port, i > 0, seq=19, payload=b"state")
        elif i in (16384, 16385, 32768, 65535):
            t = {16384: 8, 16385: 10, 32768: 15, 65535: 28}[i] * 1_000_000
            packet = b""
        else:
            packet = rng.choice(frames)
        data.extend(record(t, packet.ljust(112, b"\0")))
    return data


def verify(args, folder):
    fixture = folder / "test.pcap"
    csv = folder / "reference.csv"
    command = [
        args.exe, "--backend", "gpu", "--gpus", str(args.gpus), "--stats",
        "--threads", "4", "--window-mib", "1", "--gpu-tile-mib", "1",
        "--gpu-exchange", args.gpu_exchange,
    ]
    deadlines = [
        "--expiration-check-interval", "5", "--active-timeout", "18",
        "--idle-timeout", "4",
    ]
    clocks = [*deadlines, "--early-export", "3"]
    successes = 0

    def prove(data, label, flags=(), keys=16384, *, fallback=None, rust=False, extra=()):
        nonlocal successes
        fixture.write_bytes(data)
        if rust:
            run([
                args.rust, "--threads", "1", "--header", "--output", "csv",
                "--export-path", csv, *flags, "pcap", fixture,
            ])
            expected = csv.read_text()
        else:
            expected = run([args.exe, "--backend", "cpu", *flags, fixture]).stdout
        result = run([*command, "--gpu-stream-keys", str(keys), *extra, *flags, fixture])
        compare(expected, result.stdout, label)
        stats = counters(result)
        if fallback:
            assert f"stream_rejected {fallback}" in result.stderr, result.stderr
            assert stats["stream_files"] == stats["gpu_packets"] == "0", stats
        else:
            assert stats["stream_files"] == "1" and int(stats["stream_tiles"]) >= 2, result.stderr
            assert stats["packets"] == stats["gpu_packets"] and int(stats["packets"]) > 0, stats
            assert stats["host_packets"] == stats["host_decoded"] == "0", stats
            staged = int(stats["staged_exchange_bytes"])
            retained = int(stats["stream_staging_bytes"])
            slots = int(stats["stream_staging_slots"])
            if staged:
                assert 0 < retained <= min(32 << 20, staged) and slots in (1, 3), stats
            else:
                assert slots == retained == 0, stats
            split = int(stats["stream_split_runs"])
            ordered = int(stats["stream_ordered_runs"])
            partial = int(stats["stream_partial_runs"])
            assert 0 <= partial <= ordered, stats
            assert 0 < split + ordered <= int(stats["gpu_packets"]) - partial, stats
            if "--early-export" in flags:
                assert not split and not partial, stats
            overlaps = int(stats["stream_overlaps"])
            assert 0 <= overlaps < int(stats["stream_tiles"]), stats
            workers = int(command[command.index("--threads") + 1])
            if args.gpus == 2 or workers < 2 or "--profile" in extra:
                assert overlaps == 0, stats
            if args.gpus == 2:
                for k in ("gpu0_packets", "gpu1_packets", "gpu0_decoded", "gpu1_decoded"):
                    assert int(stats[k]) > 0, stats
                peer = int(stats["peer_bytes"])
                assert (peer > 0) != (staged > 0), stats
                if args.gpu_exchange != "auto":
                    assert (peer > 0) == (args.gpu_exchange == "peer"), stats
        successes += 1
        return stats

    samples = split_input()
    for feature in SCHEMAS[:-1]:
        for clean in ([], ["--drop-contaminant-features"]):
            prove(samples, (feature, clean), ["-f", feature, *clocks, *clean], rust=True)
    for seed in (17, 1337):
        stats = prove(absent(seed), ("absent", seed), ["-f", "rustiflow", *clocks], rust=True)
        if args.gpus == 2:
            assert min(int(stats[k]) for k in ("gpu0_packets", "gpu1_packets")) == 3, stats
    for mode in ("close", "scan", "regress"):
        flags = ["-f", "rustiflow", "--active-timeout", "18", "--idle-timeout", "4",
                 "--expiration-check-interval", "5" if mode == "scan" else "60"]
        stats = prove(interrupted(mode), ("interrupted", mode), flags, keys=32768,
                      rust=True, extra=["--io", "pread"])
        if args.require_split:
            assert int(stats["stream_partial_runs"]) > 0, stats
    for schema in ("cic", "nfstream"):
        # Clean projections may produce multiple rows with the same exact
        # fields. Compare these as multisets with the usual FP tolerances.
        flags = ["-f", schema, "--active-timeout", "18", "--idle-timeout", "4",
                 "--expiration-check-interval", "5", "--drop-contaminant-features"]
        prove(interrupted("scan"), ("clean", schema), flags, keys=32768,
              rust=True, extra=["--io", "pread"])
    stats = prove(prefix_limits(), "prefix lengths", ["-f", "rustiflow"],
                  rust=True, extra=["--io", "pread"])
    if args.require_split:
        assert int(stats["stream_partial_runs"]) > 0, stats
    runs = directions()
    for schema in ("rustiflow", "cic"):
        prove(runs, ("directions", schema), ["-f", schema, *deadlines], rust=True)
    for schema, seed in (("rustiflow", 315), ("cic", 10003)):
        prove(transitions(seed), ("transitions", schema), ["-f", schema, *deadlines],
              rust=True, extra=["--io", "pread"])
    # RustiFlow expires when whole elapsed seconds exceed the argument.
    # Active 4 and idle 3 therefore turn over at 5s and 4s respectively.
    edge = prove(scan_boundary(), "scan deadline", [
        "-f", "rustiflow", "--expiration-check-interval", "5",
        "--active-timeout", "4", "--idle-timeout", "3",
    ], rust=True, extra=["--io", "pread"])
    # The invalid packet expires two active and two idle sessions. The
    # other two remain open. The next tile reads the resulting cursors.
    assert int(edge["rows"]) == 128 + 6 + 4, edge
    if args.require_split and args.gpus == 1:
        assert int(edge["stream_ordered_runs"]) == 4, edge
    for step in (0, 1, 7, 256):
        stats = prove(resets(step), ("resets", step), ["-f", "rustiflow", *deadlines],
                      rust=True, extra=["--io", "pread"])
        # The two-reader path may fold adjacent ranges into one tile.
        if args.gpus == 1:
            assert int(stats["stream_tiles"]) == 4, stats
            ordered = int(stats["stream_ordered_runs"])
            assert int(stats["stream_split_runs"]) + ordered == 4 * 256, stats
            if args.require_split:
                assert ordered == (2 * ((256 + step - 1) // step) if step else 0), stats
            if args.require_overlap:
                assert int(stats["stream_overlaps"]) == 3, stats
    if args.gpus == 1:
        # Exercise admission with only one task, one worker per task,
        # and a diagnostic mode that fences the stages separately.
        for workers, profile in ((1, []), (2, []), (4, ["--profile"])):
            command[command.index("--threads") + 1] = str(workers)
            stats = prove(resets(7), ("reader", workers, profile), ["-f", "rustiflow", *deadlines],
                          rust=True, extra=["--io", "pread", *profile])
            if args.require_overlap and workers == 2:
                assert int(stats["stream_overlaps"]) == 3, stats
        command[command.index("--threads") + 1] = "4"
    density = changing_density()
    for label, budget in (("changing density", []), ("tight growth", ["--gpu-memory-mib", "104"])):
        stats = prove(density, label, ["-f", "rustiflow", *clocks], rust=True,
              extra=["--io", "pread", *budget])
        if budget and args.gpus == 1:
            assert int(stats["stream_overlaps"]) == 0, stats
    long_history = history()
    stats = prove(long_history, "wide history", ["-f", "rustiflow"], rust=True)
    assert int(stats["stream_promoted"]) == 3, stats
    counted = run([*command, "--gpu-stream-keys", "16384", "-o", "none", fixture, fixture])
    count_stats = counters(counted)
    assert count_stats["stream_files"] == "2", count_stats
    assert int(count_stats["rows"]) == 2 * int(stats["rows"]), count_stats
    prove(samples, "output overflow", ["-f", "basic", *clocks], 96, fallback="state code 3")
    overflow = history(97)
    prove(overflow, "history overflow", keys=512, fallback="state code 2")
    # A speculative failure between two successful files must not leak
    # its table, rows or overlap count. Check each file's output range
    # separately since the ordering of keys within a file is unspecified.
    accepted = folder / "accepted.pcap"
    accepted.write_bytes(resets(7))
    inputs = [accepted, fixture, accepted]
    flags = ["-f", "rustiflow", *deadlines]
    batch = run([*command, "--gpu-stream-keys", "512", *flags, "pcap", *inputs])
    assert "stream_rejected state code 2" in batch.stderr, batch.stderr
    stats = counters(batch)
    assert stats["files"] == "3" and stats["stream_files"] == "2", stats
    if args.require_overlap:
        assert int(stats["stream_overlaps"]) == 6, stats
    def compare_files(result, paths, label):
        lines = result.stdout.splitlines(keepends=True)
        start = 1
        for i, source in enumerate(paths):
            expected = run([args.exe, "--backend", "cpu", *flags, source]).stdout
            end = start + len(expected.splitlines()) - 1
            compare(expected, lines[0] + "".join(lines[start:end]), (label, i))
            start = end
        assert start == len(lines)

    compare_files(batch, inputs, "retry")
    successes += 1
    # Change run lengths and clock density on consecutive files. Contexts
    # are reused, but the next reader and the grouping scratch are private
    # to one file. Verify both boundaries even when the path repeats.
    edge = folder / "limits.pcap"
    edge.write_bytes(prefix_limits())
    fixture.write_bytes(interrupted("scan"))
    inputs = [edge, fixture, edge]
    batch = run([*command, "--gpu-stream-keys", "32768", "--io", "pread",
                 *flags, "pcap", *inputs])
    compare_files(batch, inputs, "repeated")
    stats = counters(batch)
    assert stats["files"] == stats["stream_files"] == "3", stats
    assert stats["host_packets"] == stats["host_decoded"] == "0", stats
    assert stats["gpu_packets"] == stats["packets"], stats
    if args.require_overlap:
        assert int(stats["stream_overlaps"]) == int(stats["stream_tiles"]) - 3, stats
    if args.require_split:
        assert 0 < int(stats["stream_partial_runs"]) <= int(stats["stream_ordered_runs"]), stats
    successes += 1
    # Two hot ranges first lend a persistent cursor to the host. A later
    # burst of ordinary keys exhausts pages and must replay from byte zero.
    hot = b"".join(record(i, frame(4301, i % 2, seq=7 * i, payload=b"abc").ljust(112, b"\0"))
                   for i in range(16384))
    prove(HEADER + hot + overflow[len(HEADER):], "history overflow after handoff", ["-f", "rustiflow"],
          keys=512, fallback="state code 2", rust=True)
    prove(long_history, "memory budget", fallback="budget", extra=["--gpu-memory-mib", "2"])
    # Each tile fits. Only the accumulated cardinality exceeds the limit.
    fresh = HEADER + b"".join(
        record(i, frame(6400 + i // 128, proto=17).ljust(112, b"\0"))
        for i in range(8 * 8192)
    )
    prove(fresh, "key overflow", keys=160, fallback="state code 1")
    prove(ng(), "pcapng", fallback="boundary")
    # The first seven windows are valid. A retry must reproduce the
    # valid prefix only once, even after earlier tiles generated exports.
    for offset in ((6 << 20) + 24, (7 << 20) + 24 + 128 * 31, -1):
        data = samples.copy()
        if offset < 0:
            data.pop()
        else:
            struct.pack_into("<I", data, offset + 4, 1_000_000)
        fixture.write_bytes(data)
        expected = run([args.exe, "--backend", "cpu", *clocks, fixture], offset < 0)
        got = run([*command, "--gpu-stream-keys", "16384", *clocks, fixture], offset < 0)
        compare(expected.stdout, got.stdout, ("prefix", offset))
        assert ("truncated" in got.stderr) == (offset < 0), got.stderr
        assert "stream_rejected" in got.stderr, got.stderr
        successes += 1
    if args.gpus == 2:
        # Two large exchanges reuse the registered windows. The final
        # much smaller exchange must leave the peak capacity intact.
        block = b"".join(record(i, frame(3000 + i, proto=17).ljust(112, b"\0"))
                         for i in range(1024))
        large = prove(HEADER + block * 416, "retained staged exchange", ["-f", "basic"],
                      rust=True, extra=["--gpu-tile-mib", "12", "--io", "pread"])
        assert int(large["stream_tiles"]) == 3, large
        if int(large["staged_exchange_bytes"]):
            assert 4 << 20 < int(large["stream_staging_bytes"]) < 9 << 20, large
            if args.require_staging_overlap:
                assert int(large["stream_staging_slots"]) > 1, large
        fake = samples.copy()
        mark = 5 << 20
        fake[mark:mark + 24] = record(73, bytes(8))
        stats = prove(fake, "false restart", ["-f", "rustiflow", *clocks], rust=True)
        assert stats["stream_repairs"] == "1" and int(stats["discarded_records"]) > 0, stats
    else:
        prove(collisions(), "probe bound", keys=512, fallback="spill")
    for option in (["--gpu-decode", "host"], ["--gpu-stripes", "2"],
                   ["--io", "mmap"], ["--gpu-stream-keys", "0"], ["-f", "unsw-nb15"]):
        run([*command, "--gpu-stream-keys", "64", *option, fixture], False)
    print(f"{successes} streaming comparisons passed")


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("--exe", type=Path, default=ROOT / "build/mojopps")
    cli.add_argument("--rust", type=Path, default=REFERENCE / "target/release/rustiflow")
    cli.add_argument("--gpu-exchange", choices=["auto", "staged", "peer"], default="auto")
    cli.add_argument("--gpus", type=int, choices=[1, 2], default=1)
    cli.add_argument("--require-staging-overlap", action="store_true",
                     help="Require a multi-slot staged link on the large fixture")
    cli.add_argument("--require-split", action="store_true",
                     help="Require separate direction passes on eligible one-device runs")
    cli.add_argument("--require-overlap", action="store_true",
                     help="Require a second stream on the one-device reset fixture")
    args = cli.parse_args()
    if (args.require_split or args.require_overlap) and args.gpus != 1:
        cli.error("--require-split and --require-overlap need --gpus 1")
    if args.require_staging_overlap and (args.gpus != 2 or args.gpu_exchange != "staged"):
        cli.error("--require-staging-overlap needs --gpus 2 --gpu-exchange staged")
    with tempfile.TemporaryDirectory() as tmp:
        verify(args, Path(tmp))
