"""Check exactly what can be reconstructed from a header-only record."""

import argparse
import struct
import tempfile
from pathlib import Path

from compare import REFERENCE, ROOT, SCHEMAS, application, compare, device_options, frame, program, run


def packets():
    payload = b"data" * 173
    for i in range(10):
        for ipv6 in (False, True):
            for proto in (6, 17, 58 if ipv6 else 1):
                pkt = frame(9443, reverse=i % 2, ipv6=ipv6, proto=proto,
                            seq=(0xFFFFFF00 + (i // 2) * len(payload)) % 2**32,
                            payload=payload)
                yield pkt, len(pkt) - len(payload)
        # One VLAN tag, one IPv6 extension and a TCP options header.
        pkt = frame(9445, payload=payload)
        pkt = pkt[:12] + b"\x81\x00\x00\x01" + pkt[12:]
        yield pkt, len(pkt) - len(payload)
        pkt = bytearray(frame(9446, ipv6=True, payload=payload))
        pkt[20] = 0
        pkt[18:20] = (len(payload) + 28).to_bytes(2)
        pkt[54:54] = b"\x06" + bytes(7)
        yield pkt, len(pkt) - len(payload)
        pkt = bytearray(frame(9447, payload=payload))
        pkt[16:18] = (len(payload) + 44).to_bytes(2)
        pkt[46] = 0x60
        pkt[54:54] = bytes([1, 1, 1, 1])
        yield pkt, len(pkt) - len(payload)


def pcap(rows, *, endian="<", modified=False, original=True):
    magic = 0xA1B2CD34 if modified else 0xA1B2C3D4
    data = bytearray(struct.pack(endian + "IHHIIII", magic, 2, 4, 0, 0, 65535, 1))
    for i, (packet, cap) in enumerate(rows):
        wire = len(packet) if original else cap
        data.extend(struct.pack(endian + "IIII", 1700000000, i, cap, wire))
        if modified:
            data.extend(bytes(8))
        data.extend(packet[:cap])
    return data


def section(rows, endian, simple=False):
    def pack(fmt, *fields):
        return struct.pack(endian + fmt, *fields)

    def block(k, data):
        n = len(data) + 12
        return pack("II", k, n) + data + pack("I", n)

    data = bytearray(block(0x0A0D0D0A, pack("IHHq", 0x1A2B3C4D, 1, 0, -1)))
    data.extend(block(1, pack("HHI", 1, 0, rows[0][1] if simple else 65535)))
    for i, (packet, cap) in enumerate(rows):
        if simple:
            head = pack("I", len(packet))
        else:
            head = pack("IIIII", 0, 0, 123456 + i, cap, len(packet))
        data.extend(block(3 if simple else 6, head + packet[:cap] + bytes(-cap % 4)))
    return data


def check(args, folder):
    fixture = folder / "test.pcap"
    csv_file = folder / "reference.csv"
    short = list(packets())
    full = [(packet, len(packet)) for packet, _ in short]
    count = 0

    def reference(contents, options):
        fixture.write_bytes(contents)
        run([args.rust, "--threads", "1", "--header", *options,
             "-o", "csv", "--export-path", csv_file, "pcap", fixture])
        return csv_file.read_text()

    def actual(backend, contents, options, mode="wire"):
        fixture.write_bytes(contents)
        result = run([*program(args, backend), "--stats", "--length-source", mode,
                      *options, fixture])
        assert f"length_source {mode} " in result.stderr, result.stderr
        return result.stdout

    for schema in SCHEMAS[:-1]:
        for clean in (False, True):
            flags = ["-f", schema]
            if clean:
                flags.append("--drop-contaminant-features")
            full_csv = reference(pcap(full), flags)
            short_csv = reference(pcap(short), flags)
            for backend in args.backends:
                compare(full_csv, actual(backend, pcap(short), flags), (schema, clean, backend))
                compare(short_csv, actual(backend, pcap(short), flags, "captured"),
                        ("captured", schema, clean, backend))
                count += 2
    flags = ["-f", "rustiflow"]
    expected = reference(pcap(full), flags)
    for backend in args.backends:
        for endian in ("<", ">"):
            for modified in (False, True):
                data = pcap(short, endian=endian, modified=modified)
                compare(expected, actual(backend, data, flags), (endian, modified, backend))
                count += 1
        for simple in (False, True):
            a, b = (full[:1], short[:1]) if simple else (full, short)
            def joined(items):
                return section(items, "<", simple) + section(items, ">", simple)
            reference_rows = actual("cpu", joined(a), flags, "captured")
            compare(reference_rows, actual(backend, joined(b), flags), ("sections", simple, backend))
            count += 1
        for incomplete in (pcap(short, original=False), pcap([(packet, 31) for packet, _ in short])):
            captured = actual(backend, incomplete, flags, "captured")
            compare(captured, actual(backend, incomplete, flags), ("incomplete", backend))
            count += 1
    # Application payloads cannot be reconstructed. Make the CLI reject
    # that promise even when it would be selected via an out-of-order flag.
    fixture.write_bytes(application())
    failure = run([args.exe, "--length-source", "wire", "-f", "unsw-nb15", fixture], False)
    assert "UNSW" in failure.stderr
    print(f"{count} length comparisons and UNSW guard passed")


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("--exe", type=Path, default=ROOT / "build/mojopps")
    cli.add_argument("--rust", type=Path, default=REFERENCE / "target/release/rustiflow")
    cli.add_argument("--backends", choices=["cpu", "gpu"], nargs="+", default=["cpu"])
    device_options(cli)
    with tempfile.TemporaryDirectory() as tmp:
        check(cli.parse_args(), Path(tmp))
