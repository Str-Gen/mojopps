"""Check the synthetic pcap generator independently of the Mojo decoder."""

import argparse
import collections
import struct
import subprocess
from pathlib import Path


def generate(args, mode, snap, threads, count, flows, direction="sampled"):
    output = subprocess.run(
        [args.exe, args.model, str(count), str(flows), str(snap), mode, direction,
         "42", str(threads)],
        capture_output=True, check=True,
    )
    fields = output.stderr.decode().strip().splitlines()[-1].split()
    stats = dict(zip(fields[::2], fields[1::2], strict=True))
    assert int(stats["file"]) == len(output.stdout)
    assert int(stats["records"]) == count
    assert int(stats["captured"]) == len(output.stdout) - 24 - 16 * count
    return output.stdout, int(stats["original"])


def parse(data):
    magic, major, minor, _, _, snap, link = struct.unpack_from("<IHHIIII", data)
    assert (magic, major, minor, link) == (0xA1B2C3D4, 2, 4, 1)
    pos = 24
    previous = (0, 0)
    while pos < len(data):
        sec, us, cap, length = struct.unpack_from("<IIII", data, pos)
        pos += 16
        assert us < 1_000_000 and (sec, us) >= previous
        previous = sec, us
        assert 0 < cap <= min(snap, length) and pos + cap <= len(data)
        yield previous, length, data[pos:pos + cap]
        pos += cap
    assert pos == len(data)


def transport(frame):
    version = frame[14] >> 4
    if version == 4:
        assert frame[12:14] == b"\x08\x00"
        assert int.from_bytes(frame[16:18]) == len(frame) - 14
        return frame[23], 34, frame[26:34]
    assert version == 6 and frame[12:14] == b"\x86\xdd"
    assert int.from_bytes(frame[18:20]) == len(frame) - 54
    return frame[20], 54, frame[22:54]


def main(args):
    modes = ("interleaved", "churn", "tail", "elephant", "minimum", "mtu",
             "apps", "history", "bursts")
    for mode in modes:
        count = 10007
        flows = 1001
        data, original = generate(args, mode, 0, 1, count, flows)
        assert generate(args, mode, 0, 7, count, flows) == (data, original)
        prefix, total = generate(args, mode, -1, 4, count, flows)
        short, other = generate(args, mode, 47, 2, count, flows)
        assert total == other == original == len(data) - 16 * count - 24
        next_seq = {}
        keys = collections.Counter()
        for i, (a, b, c) in enumerate(zip(parse(data), parse(prefix), parse(short), strict=True)):
            assert a[:2] == b[:2] == c[:2]
            frame = a[2]
            assert len(frame) == a[1] and c[2] == frame[:47]
            proto, pos, addresses = transport(frame)
            assert proto in (1, 6, 17, 58)
            header = pos + (20 if proto == 6 else 8)
            assert b[2] == frame[:header]
            mid = len(addresses) // 2
            keys[tuple(sorted([addresses[:mid], addresses[mid:]]))] += 1
            if proto == 6 and mode != "history":
                seq = struct.unpack_from("!I", frame, pos + 4)[0]
                assert seq == next_seq.get(addresses, 0xFFFFF000)
                next_seq[addresses] = (seq + len(frame) - header) % (1 << 32)
            if proto == 17:
                assert struct.unpack_from("!H", frame, pos + 4)[0] == len(frame) - pos
            if mode in ("minimum", "mtu"):
                assert len(frame) == (64 if mode == "minimum" else 1514)
        assert i + 1 == count and len(keys) == flows
        if mode == "elephant":
            assert max(keys.values()) == (count + 1) // 2
    # Cross the native batch boundary, including the final one-record tile.
    values = (131073, 4096, "paired")
    assert generate(args, "interleaved", 96, 1, *values) == generate(
        args, "interleaved", 96, 11, *values
    )
    print(f"{len(modes)} traffic families and batch boundary passed")


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("--exe", type=Path, default=Path("build/traffic"))
    cli.add_argument("--model", default="-")
    main(cli.parse_args())
