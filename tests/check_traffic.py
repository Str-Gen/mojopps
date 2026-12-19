"""Check the synthetic pcap generator independently of the Mojo decoder."""

import argparse
import collections
import struct
import subprocess
from pathlib import Path


def generate(args, mode, snap, threads, count, flows, direction="sampled", interval=None,
             payload=None):
    output = subprocess.run(
        [args.exe, args.model, str(count), str(flows), str(snap), mode, direction,
         "42", str(threads), *map(str, interval or ()), *([payload] if payload else [])],
        capture_output=True, check=True,
    )
    fields = output.stderr.decode().strip().splitlines()[-1].split()
    stats = dict(zip(fields[::2], fields[1::2], strict=True))
    if interval is not None:
        count = interval[1] - interval[0]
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


def long_flows(args):
    # At visit 2**33 a 64-bit accumulator for a half-rate flow would
    # overflow. Check the TCP history against unbounded Python integers.
    mask = (1 << 32) - 1
    def mix(x):
        x = ((x ^ (x >> 16)) * 0x7FEB352D) & mask
        x = ((x ^ (x >> 15)) * 0x846CA68B) & mask
        return x ^ (x >> 16)

    phase = mix(mix(42) ^ 0x71551E)
    for boundary in (1 << 32, 1 << 33, 1 << 42):
        first, stop = boundary - 50, boundary + 51
        data, _ = generate(args, "history", -1, 3, stop, 1, interval=(first, stop))
        for i, (stamp, wire, frame) in enumerate(parse(data), first):
            assert stamp == (1_700_000_000 + i // 10_000_000, (i // 10) % 1_000_000)
            back = (i * (1 << 31) + phase) >> 32
            reverse = (((i + 1) * (1 << 31) + phase) >> 32) > back
            sent, received = (back, i - back) if reverse else (i - back, back)
            sent -= int(sent % 11 == 10)
            sport, dport, seq, ack = struct.unpack_from("!HHII", frame, 34)
            assert (sport, dport) == ((443, 1024) if reverse else (1024, 443))
            assert seq == (0xFFFFF000 + sent * (wire - 54)) & mask
            assert ack == (0xFFFFF000 + received * (wire - 54)) & mask
        assert i == stop - 1
    limit = ((mask - 1_700_000_000) // 2 + 1) * 65536
    last, _ = generate(args, "bursts", -1, 1, limit, 10, interval=(limit-1, limit))
    assert next(parse(last))[0] == (mask - 1, 65535)
    for first, stop in ((2, 2), (-1, 4), (limit, limit + 1)):
        proc = subprocess.run(
            [args.exe, "-", str(max(limit, stop)), "1", "-1", "bursts",
             "paired", "42", "1", str(first), str(stop)], capture_output=True,
        )
        assert proc.returncode and not proc.stdout and b"Invalid traffic" in proc.stderr


def payloads(args):
    """Worker count, snap length and shards must not change any retained byte."""
    def word(counter):
        mask = (1 << 64) - 1
        x = (counter * 0x9E3779B97F4A7C15) & mask
        x = ((x ^ (x >> 30)) * 0xBF58476D1CE4E5B9) & mask
        x = ((x ^ (x >> 27)) * 0x94D049BB133111EB) & mask
        return (x ^ (x >> 31)).to_bytes(8, "little")

    start = (1 << 32) - 11
    end = start + 37
    for kind in ("fill", "zero", "random"):
        def capture(snap, workers, first=start, stop=end):
            output, _ = generate(args, "mtu", snap, workers, end, 1001,
                                 interval=(first, stop), payload=kind)
            return list(parse(output))

        full = capture(0, 1)
        assert capture(0, 3, start + 5, end - 2) == full[5:-2]
        for i, (_, _, frame) in enumerate(full, start):
            proto, pos, _ = transport(frame)
            data = frame[pos + (20 if proto == 6 else 8):]
            if kind == "random":
                expected = b"".join(word(i * 2048 + 43 + j) for j in range(190))
                assert data == expected[:len(data)]
            else:
                assert data == (b"\x00" if kind == "zero" else b"\xa5") * len(data)
        for snap in (42, 63, 74, 75, 96, 129, 511, 1513):
            assert capture(snap, 2) == [(t, size, f[:snap]) for t, size, f in full]
        single = generate(args, "interleaved", 128, 1, 8195, 101, payload=kind)
        assert single == generate(args, "interleaved", 128, 7, 8195, 101, payload=kind)
        if kind == "fill":
            assert single == generate(args, "interleaved", 128, 1, 8195, 101)
    for mode, pattern in (("apps", "random"), ("apps", "zero"), ("mtu", "invalid")):
        result = subprocess.run([args.exe, "-", "101", "11", "0", mode, "paired",
                                 "42", "1", pattern], capture_output=True)
        assert result.returncode and not result.stdout


def hot_keys(args):
    """The even and odd streams must preserve independent visit histories."""
    count, flows = 2003, 263
    for family in ("elephant", "history"):
        for hot in (1, 2, 17, 253, flows - 1):
            mode = f"{family}-{hot}"
            data, _ = generate(args, mode, -1, 4, count, flows)
            if mode == "elephant-1":
                assert data == generate(args, "elephant", -1, 1, count, flows)[0]
            frames = list(parse(data))
            part, _ = generate(args, mode, -1, 1, count, flows, interval=(733, 1253))
            assert list(parse(part)) == frames[733:1253]
            # Use one ordinary round-robin stream as a per-key oracle.
            # Visit j of key k is at j * flows + k.
            ordinary = "history" if family == "history" else "interleaved"
            rounds = max((count + 1) // 2 // hot, count // 2 // (flows - hot)) + 1
            base, _ = generate(args, ordinary, -1, 2, rounds * flows, flows)
            expected = list(parse(base))
            for i, (_, wire, packet) in enumerate(frames):
                width, offset = (hot, 0) if not i % 2 else (flows - hot, hot)
                visit, key = divmod(i // 2, width)
                assert (wire, packet) == expected[visit * flows + offset + key][1:]
        for bad in ("0", "-1", str(flows), str(flows + 1), "x", "2-1", ""):
            result = subprocess.run([args.exe, "-", "1000", str(flows), "-1",
                                     f"{family}-{bad}", "sampled", "42", "1"],
                                    capture_output=True)
            assert result.returncode and not result.stdout, bad


def main(args):
    hot_keys(args)
    payloads(args)
    long_flows(args)
    modes = ("interleaved", "churn", "tail", "elephant", "minimum", "mtu",
             "apps", "history", "bursts")
    for mode in modes:
        count = 10007
        flows = 1001
        data, original = generate(args, mode, 0, 1, count, flows)
        assert generate(args, mode, 0, 7, count, flows) == (data, original)
        prefix, total = generate(args, mode, -1, 4, count, flows)
        part, _ = generate(args, mode, -1, 3, count, flows, interval=(303, 722))
        assert list(parse(part)) == list(parse(prefix))[303:722]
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
            if mode == "apps":
                src, dst = struct.unpack_from("!HH", frame, pos)
                message = frame[header:]
                if 80 in (src, dst):
                    fields, body = message.split(b"\r\n\r\n", 1)
                    assert int(fields.rsplit(b": ", 1)[1]) == len(body)
                else:
                    assert 21 in (src, dst) and message.endswith(b"\r\n")
            if proto == 17:
                assert struct.unpack_from("!H", frame, pos + 4)[0] == len(frame) - pos
            if mode in ("minimum", "mtu"):
                assert len(frame) == (64 if mode == "minimum" else 1514)
        assert i + 1 == count and len(keys) == flows
        if mode == "apps":
            # Include snaps in the middle of Content-Length or its body.
            for snap in (73, 92, 111, 130, 132, 192, 255):
                part, _ = generate(args, mode, snap, 3, count, flows, interval=(0, 23))
                for a, b in zip(list(parse(data))[:23], parse(part), strict=True):
                    assert b[2] == a[2][:snap]
        if mode == "elephant":
            assert max(keys.values()) == (count + 1) // 2
    # Cross the native batch boundary, including the final one-record tile.
    values = (131073, 4096, "paired")
    assert generate(args, "interleaved", 96, 1, *values) == generate(
        args, "interleaved", 96, 11, *values
    )
    print(f"{len(modes)} traffic families, shards, batch and counter boundaries passed")


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("--exe", type=Path, default=Path("build/traffic"))
    cli.add_argument("--model", default="-")
    main(cli.parse_args())
