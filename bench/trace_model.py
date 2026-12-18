"""Build a small deterministic sampling table from public packet-size statistics.

The CAIDA UCSD 100G Anonymized Two-Way Traffic Packet Header Traces
Metadata, 2026-01-15, 04-16, 08-20, 10-15 and 11-19, both directions.
https://catalog.caida.org/dataset/passive_100g_metadata
Only aggregated statistics are used. No packet captures are downloaded.
"""

import argparse
import hashlib
import itertools
import struct
from bisect import bisect_right
from collections import Counter
from pathlib import Path
from urllib.request import urlopen

BASE = "https://www.caida.org/catalog/datasets/100g_trace_stats/metadata/100g-01/2026"
# Equal-duration direction pairs reporting zero losses as of 2026-12-10.
DIGESTS = {
    "20260115-130000.dira.stats": "5faff43b6088a6d9067e4fca872ac75e14a30f7e611d3f1d0552789845cee685",
    "20260115-130000.dirb.stats": "bec448387276af8c19684ec77676af2719023700db0b85998f967f4c443fb98d",
    "20260416-130000.dira.stats": "1eabb40ffa8451bfb6b42c401406e5beb85fc983d4829558fc67aa1c1f5543f5",
    "20260416-130000.dirb.stats": "eb9a636ea28ba2922f09c0499e3cfe6ab514f2f7fcb7408897ed6ae84e4d1d5a",
    "20260820-130000.dira.stats": "151820082770beae1a2330fde437746060bdd3cb5713991c88d82751e4ca1146",
    "20260820-130000.dirb.stats": "3a7228fdd44aa7155ee35af2cca7dcdaeb99df357137e3abae2c64c37a35870b",
    "20261015-130000.dira.stats": "4d8b32e16069b8a777e4c3ea93899c007f6409ca5c0c626c2f2f01483f179737",
    "20261015-130000.dirb.stats": "1cad908c33ee1f5edfae48741653bec93fb21be45f6586dc316f4b726deed639",
    "20261119-130000.dira.stats": "81bca5c97916938acdc84554e08c6a225e9cae6941d6b9b8a31bef96c98aabca",
    "20261119-130000.dirb.stats": "a951b9d6d92eac00c93126ae101448c900d624f1212809eae8d31951df9be417",
}
QUANTILES = 16384
CLASSES = ("tcp4", "udp4", "icmp4", "tcp6", "udp6", "icmp6")
DIRECTIONS = ("dira", "dirb")


def read_file(folder, name, fetch):
    path = folder / name
    if not path.exists() and fetch:
        url = f"{BASE}/{name.split('.')[0]}/{name}"
        with urlopen(url, timeout=60) as response:
            data = response.read(8 << 20)
        if hashlib.sha256(data).hexdigest() != DIGESTS[name]:
            raise ValueError(f"{url} changed. Review the statistics before updating the model.")
        with path.open("xb") as file:
            file.write(data)
    raw = path.read_bytes()
    if hashlib.sha256(raw).hexdigest() != DIGESTS[name]:
        raise ValueError(f"Incorrect data digest for {path}")
    return raw.decode("ascii").splitlines()


def tables(folder, fetch):
    """Combine absolute packet counts, preserving size conditional on protocol and direction."""
    result = {(k, d): Counter() for k in CLASSES for d in DIRECTIONS}
    for name in DIGESTS:
        direction = name.split(".")[1]
        columns = {}
        for line in read_file(folder, name, fetch):
            fields = line.split()
            if not fields:
                continue
            if line.startswith(";"):
                if fields[1:3] == ["SIZE", "=IPv4="] and "<IPv4" not in fields:
                    family = None
                    for i, col in enumerate(fields[1:]):
                        if col in ("=IPv4=", "=IPv6="):
                            family = col[4]
                        elif col == "=IPv6t=":
                            break
                        elif col in ("TCP", "UDP", "ICMP", "ICMP6"):
                            if col == "ICMP" and family == "6":
                                continue  # IPv4 ICMP carried with an IPv6 header
                            kind = col.lower().rstrip("6") + family
                            columns[i] = result[kind, direction]
                continue
            if len(columns) != len(CLASSES):
                raise ValueError(f"Unrecognized protocol columns in {name}")
            size = int(fields[0])
            for i, histogram in columns.items():
                histogram[size] += int(fields[i])
    return result


def quantiles(hist):
    sizes = sorted(hist)
    cdf = list(itertools.accumulate(hist[k] for k in sizes))
    for i in range(QUANTILES):
        rank = ((2 * i + 1) * cdf[-1]) // (2 * QUANTILES)
        yield sizes[bisect_right(cdf, rank)]


def encode(hist):
    # Six cumulative class counts, six reverse-direction probabilities
    # (scaled by 2**32) and 12 conditional inverse CDFs of frame sizes.
    counts = [sum(hist[k, d].total() for d in DIRECTIONS) for k in CLASSES]
    total = sum(counts)
    cdf = [(n * (2**32 - 1)) // total for n in itertools.accumulate(counts)]
    reverse = [(hist[k, "dirb"].total() << 32) // n for k, n in zip(CLASSES, counts)]
    data = bytearray(struct.pack("<12I", *cdf, *reverse))
    for k, n in zip(CLASSES, counts):
        print(f"{k} {n:,} packets, {n / total:.3%} of supported protocols")
        for d in DIRECTIONS:
            sizes = list(quantiles(hist[k, d]))
            data.extend(struct.pack(f"<{QUANTILES}H", *sizes))
    mean = sum(s * n for h in hist.values() for s, n in h.items()) / total
    print(f"Supported traffic {total:,} packets, mean {mean:.3f} bytes")
    return data


def main():
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("output", type=Path)
    cli.add_argument("--cache", type=Path, default=Path("build/caida"))
    cli.add_argument("--fetch", action="store_true", help="Download missing public .stats files")
    args = cli.parse_args()
    args.cache.mkdir(parents=True, exist_ok=True)
    data = encode(tables(args.cache, args.fetch))
    with args.output.open("xb") as out:
        out.write(data)
    print(f"{args.output} sha256 {hashlib.sha256(data).hexdigest()}")


if __name__ == "__main__":
    main()
