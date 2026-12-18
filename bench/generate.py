"""Generate repeatable interleaved IPv4/IPv6, TCP/UDP traffic without dependencies."""

import argparse
import struct
from pathlib import Path

EPOCH = 1_700_000_000


def template(flows, payload, reverse):
    """One packet per key. Zero checksums emulate a capture before offload."""
    data = bytearray()
    headers = []
    seqs = []
    for key in range(flows):
        v6 = bool(key & 1)
        tcp = bool(key & 2)
        host = (key + 1).to_bytes(4, "big")
        a = b"\x0a" + host[1:]
        b = b"\xc0\x00\x02\x01"
        if v6:
            prefix = bytes.fromhex("20010db8") + bytes(8)
            a, b = prefix + host, prefix + b
        src, dst = 1024 + (key % 60000), 443 if tcp else 53
        if reverse:
            a, b, src, dst = b, a, dst, src
        size = payload + (20 if tcp else 8)
        proto = 6 if tcp else 17
        if v6:
            net = struct.pack("!HIHBB", 0x86DD, 0x60000000, size, proto, 64)
        else:
            net = struct.pack("!HBBHHHBBH", 0x800, 69, 0, size + 20, 0, 0, 64, proto, 0)
        frame_len = 12 + len(net) + len(a) + len(b) + size
        headers.append(len(data))
        data.extend(struct.pack("<IIII", 0, 0, frame_len, frame_len))
        data.extend(bytes(12) + net + a + b)
        if tcp:
            seqs.append(len(data) + 4)
            data.extend(struct.pack("!HHIIBBHHH", src, dst, 0, 0, 80, 24, 16384, 0, 0))
        else:
            data.extend(struct.pack("!HHHH", src, dst, size, 0))
        data.extend(b"\xa5" * payload)
    return data, headers, seqs


def generate(path, flows, rounds, payload):
    if not (1 <= flows <= 1_000_000 and 1 <= rounds <= 1_000_000 and 0 <= payload <= 9000):
        raise ValueError("Check flows, rounds and payload sizes")
    if flows * (payload + 90) > 256 * 1024**2:
        raise ValueError("Choose a smaller per-round working set")
    # Keep only two rounds resident. Advance time by one microsecond per packet.
    pair = [template(flows, payload, bool(i)) for i in range(2)]
    timestamp = struct.Struct("<II").pack_into
    sequence = struct.Struct("!II").pack_into
    with path.open("xb") as output:
        output.write(struct.pack("<IHHIIII", 0xA1B2C3D4, 2, 4, 0, 0, 65535, 1))
        for r in range(rounds):
            data, headers, seqs = pair[r % 2]
            for i, offset in enumerate(headers, r * flows):
                timestamp(data, offset, EPOCH + i // 1_000_000, i % 1_000_000)
            seq = (1000 + (r // 2) * payload) & 0xFFFFFFFF
            ack = (seq + (r % 2) * payload) & 0xFFFFFFFF
            for offset in seqs:
                sequence(data, offset, seq, ack)
            output.write(data)
    print(f"{flows * rounds} packets, {flows} keys, {path.stat().st_size} bytes")


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("path", type=Path)
    cli.add_argument("--flows", type=int, default=32768)
    cli.add_argument("--rounds", type=int, default=128)
    cli.add_argument("--payload", type=int, default=192)
    args = cli.parse_args()
    generate(args.path, args.flows, args.rounds, args.payload)
