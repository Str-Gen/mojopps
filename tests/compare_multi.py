"""Check stable flow ownership, global expiration and bounded exchange."""

import argparse
import random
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
                fields = next(line.split() for line in p.stderr.splitlines() if line.startswith("backend "))
                stats = dict(zip(fields[::2], fields[1::2]))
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
    with tempfile.TemporaryDirectory() as tmp:
        check(cli.parse_args(), Path(tmp))
