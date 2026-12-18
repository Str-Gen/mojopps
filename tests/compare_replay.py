"""Check bounded host and device routing, complete-key spill and preflight failure."""

import argparse
import random
import struct
import tempfile
from pathlib import Path

from compare import HEADER, REFERENCE, ROOT, compare, frame, record, run
from compare_io import collisions, ng
from compare_multi import counters, split_input, workload


def verify(args, folder):
    fixture = folder / "test.pcap"
    csv = folder / "reference.csv"
    command = [args.exe, "--backend", "gpu", "--gpus", str(args.gpus), "--stats"]
    command.extend(["--gpu-decode", args.gpu_decode, "--gpu-exchange", args.gpu_exchange])
    flags = [
        "-f", "rustiflow", "--expiration-check-interval", "0",
        "--active-timeout", "10", "--idle-timeout", "5", "--early-export", "2",
    ]
    cases = [collisions(), workload(17), workload(1337), split_input()]
    for idx, data in enumerate(cases):
        fixture.write_bytes(data)
        run([
            args.rust, "--threads", "1", "--header", "--output", "csv",
            "--export-path", csv, *flags, "pcap", fixture,
        ])
        for passes, workers, batch, io in [(1, 1, 127, "mmap"), (3, 5, 8209, "pread")]:
            p = run([
                *command, "--gpu-stripes", str(passes), "--io", io,
                "--threads", str(workers), "--batch", str(batch),
                "--window-mib", "1", *flags, fixture,
            ])
            stats = counters(p)
            compare(csv.read_text(), p.stdout, (idx, passes, workers))
            assert int(stats["gpu_stripes"]) == passes, stats
            if args.gpu_decode == "device":
                assert stats["host_decoded"] == stats["gpu1_decoded"] == "0", stats
                assert stats["records"] == stats["gpu0_decoded"], stats
                if args.gpus == 2:
                    peer, staged = int(stats["peer_bytes"]), int(stats["staged_exchange_bytes"])
                    assert not (peer and staged), stats
                    assert peer + staged >= 64 * int(stats["gpu1_packets"]), stats
                    if args.gpu_exchange == "peer":
                        assert not staged, stats
                    if args.gpu_exchange == "staged":
                        assert not peer, stats
            else:
                assert stats["records"] == stats["host_decoded"], stats
                assert stats["peer_bytes"] == stats["staged_exchange_bytes"] == "0", stats
            active = [int(x.split()[1]) for x in p.stderr.splitlines() if x.startswith("stripe ")]
            assert active and sorted(set(active)) == active
            # At most 65,536 frames per case. The first pair always fits.
            retained = args.gpu_decode == "device" and 0 in active
            visits = len(active) + 1 - int(retained)
            assert int(stats["route_visits"]) == int(stats["records"]) * visits, stats
            assert int(stats["gpu_packets"]) + int(stats["host_packets"]) == int(stats["packets"])
            if idx in (1, 2):
                assert int(stats["host_packets"]) == 5201, stats
    # Header blocks, both byte orders, empty owners, no accepted packets
    # and a last scan after the final valid packet.
    opts = ["-f", "basic", "--io", "pread", "--window-mib", "1", "--threads", "4"]
    one = record(1, frame(88, proto=17))
    bad = record(130_000_000, bytes(5))
    for idx, data in enumerate([ng(), HEADER, HEADER + bad, HEADER + one + bad, HEADER + one + one[:-1]]):
        fixture.write_bytes(data)
        ref = run([args.exe, "--backend", "cpu", *opts, fixture])
        p = run([*command, "--gpu-stripes", "7", "--batch", "1", *opts, fixture])
        compare(ref.stdout, p.stdout, ("edges", idx))
        assert counters(p)["gpu_stripes"] == "7", p.stderr
        assert ("truncated" in p.stderr) == (idx == 4), p.stderr
    # The unpartitioned store cannot fit. A uniform split can. An oversized
    # single key must replay on the streaming table before publishing rows.
    rng = random.Random(21)
    many = [record(i, frame(port, proto=17)) for i, port in enumerate(rng.sample(range(1024, 65536), 1024))]
    fixture.write_bytes(HEADER + b"".join(many) * 128)
    expected = run([args.exe, "--backend", "cpu", *opts, fixture])
    low = [*command, "--gpu-memory-mib", "6", *opts]
    for passes in (1, 8):
        result = run([*low, "--gpu-stripes", str(passes), fixture])
        compare(expected.stdout, result.stdout, ("bounded", passes))
        stats = counters(result)
        if passes == 8:
            assert stats["gpu_packets"] == "131072", stats
            visits = 8 if args.gpu_decode == "device" else 9
            assert stats["route_visits"] == str(visits * 131072), stats
            if args.gpus == 2:
                assert min(int(stats[k]) for k in ("gpu0_packets", "gpu1_packets")) > 0
        else:
            assert stats["gpu_stripes"] == "0" and stats["gpu_packets"] == "0", stats
    uniform = folder / "uniform.pcap"
    fixture.rename(uniform)
    fixture.write_bytes(HEADER + one * 131072)
    expected = run([args.exe, "--backend", "cpu", *opts, fixture])
    p = run([*low, "--gpu-stripes", "8", fixture])
    assert counters(p)["gpu_stripes"] == "0", p.stderr
    compare(expected.stdout, p.stdout, "skew preflight")
    mixed = run([*low, "--gpu-stripes", "8", uniform, fixture])
    stats = counters(mixed)
    assert stats["routed_files"] == "1" and stats["files"] == "2", stats
    assert stats["gpu_packets"] == stats["host_packets"] == "131072", stats
    joined = run([args.exe, "--backend", "cpu", *opts, uniform, fixture])
    compare(joined.stdout, mixed.stdout, "mixed replay")
    # An initial batch of large records underpredicts every owner's size.
    # After rejecting the cached pair, all stripes must still be replayed
    # against exact counts. No partial prefix may escape to the output.
    prefix = b"".join(record(i, frame(2011, proto=17, payload=bytes(1300))) for i in range(512))
    fixture.write_bytes(HEADER + prefix + b"".join(many) * (192 * args.gpus))
    expected = run([args.exe, "--backend", "cpu", *opts, fixture])
    p = run([*command, "--gpu-stripes", "2", "--batch", "512", *opts, fixture])
    stats = counters(p)
    assert int(stats["route_visits"]) == 3 * int(stats["records"]), stats
    assert stats["gpu_packets"] == stats["records"], stats
    compare(expected.stdout, p.stdout, "underestimated first stripe")
    fixture.write_bytes(HEADER + b"".join(many) + struct.pack("<IIII", 1, 1000000, 0, 0))
    ref = run([args.exe, "--backend", "cpu", *opts, fixture], False)
    p = run([*low, "--gpu-stripes", "8", fixture], False)
    assert len(ref.stdout.splitlines()) == 1025
    compare(ref.stdout, p.stdout, "valid prefix")
    # Conditioning the distinct-key sketch on the same high bits used
    # to select a stripe used to saturate the upper owner's hash table.
    # No key repeats, so every packet must produce exactly one row.
    n = 640000 if args.gpus == 1 else 2480000
    template = bytearray(one)
    with fixture.open("wb") as stream:
        stream.write(HEADER)
        for k in range(n):
            struct.pack_into("!I", template, 16 + 14 + 12, 0x0A000000 + k)
            stream.write(template)
    p = run([*command, "--gpu-stripes", "2", "-f", "basic", "--output", "none", fixture])
    stats = counters(p)
    assert stats["rows"] == stats["gpu_packets"] == str(n), stats
    print("20 bounded routing comparisons passed")


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("--exe", type=Path, default=ROOT / "build/mojopps")
    cli.add_argument("--rust", type=Path, default=REFERENCE / "target/release/rustiflow")
    cli.add_argument("--gpu-decode", choices=["auto", "host", "device"], default="auto")
    cli.add_argument("--gpu-exchange", choices=["auto", "staged", "peer"], default="auto")
    cli.add_argument("--gpus", type=int, choices=[1, 2], default=1)
    with tempfile.TemporaryDirectory() as tmp:
        verify(cli.parse_args(), Path(tmp))
