# /// script
# requires-python = ">=3.10"
# dependencies = ["pyarrow>=20"]
# ///
"""Read both implementations with PyArrow, including empty and multi-group files."""

import argparse
import math
import tempfile
from pathlib import Path

import pyarrow.parquet as pq
from compare import (
    DATA,
    HEADER,
    REFERENCE,
    ROOT,
    SCHEMAS,
    application,
    mixed,
    run,
    skew,
)


def verify(expected, actual, label):
    def records(table):
        rows = [tuple(row.values()) for row in table.to_pylist()]
        return rows if "ct_srv_src" in table.column_names else sorted(rows)

    assert expected.schema == actual.schema, (label, expected.schema, actual.schema)
    assert len(expected) == len(actual), (label, len(expected), len(actual))
    for ref, row in zip(records(expected), records(actual)):
        for name, a, b in zip(expected.column_names, ref, row):
            if a != b:
                assert isinstance(a, float) and math.isclose(
                    a, b, rel_tol=0 if "timestamp" in name else 1e-12, abs_tol=1e-9
                ), (label, name, a, b)


def check(args, folder):
    ref = folder / "reference.parquet"
    actual = folder / "mojopps.parquet"
    fixture = folder / "test.pcap"
    count = 0

    def case(source, schema, clean=False):
        nonlocal count
        flags = ["-f", schema, "--output", "parquet"]
        if clean:
            flags.append("--drop-contaminant-features")
        run([args.rust, "--threads", "1", *flags, "--export-path", ref, "pcap", source])
        expected = pq.read_table(ref)
        for backend in args.backends:
            run([args.exe, "--backend", backend, *flags, "--export-path", actual, source])
            verify(expected, pq.read_table(actual), (source.name, schema, clean, backend))
            count += 1

    for schema in SCHEMAS:
        for clean in (False, True):
            case(DATA / "nmap_tcp_syn_version.pcap", schema, clean)
            fixture.write_bytes(HEADER)
            case(fixture, schema, clean)
    fixture.write_bytes(mixed())
    case(fixture, "rustiflow")
    fixture.write_bytes(application())
    case(fixture, "unsw-nb15")
    fixture.write_bytes(skew())
    case(fixture, "rustiflow")
    assert pq.ParquetFile(actual).num_row_groups >= 2
    print(f"{count} typed Parquet comparisons passed")


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("--exe", type=Path, default=ROOT / "build/mojopps")
    cli.add_argument("--rust", type=Path, default=REFERENCE / "target/release/rustiflow")
    cli.add_argument("--backends", nargs="+", default=["cpu"])
    with tempfile.TemporaryDirectory() as tmp:
        check(cli.parse_args(), Path(tmp))
