# /// script
# requires-python = ">=3.11,<3.14"
# dependencies = ["pyarrow==25.0.1", "duckdb==1.5.5", "fastparquet==2026.5.0", "pandas==2.3.3"]
# ///
"""Compare typed output to RustiFlow and cross-read every file with three readers."""

import argparse
import math
import tempfile
from pathlib import Path

import duckdb
import fastparquet
import pandas as pd
import pyarrow as pa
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


def cross_read(path):
    parquet = pq.ParquetFile(path)
    table = parquet.read()
    assert parquet.metadata.num_rows == len(table)
    for i in range(parquet.num_row_groups):
        group = parquet.metadata.row_group(i)
        assert group.num_columns == table.num_columns
        for j in range(group.num_columns):
            chunk = group.column(j)
            assert chunk.compression == "SNAPPY"
            assert chunk.num_values == group.num_rows
            assert chunk.statistics.null_count == 0
    # Compare in file order. DuckDB normalizes timestamp time zones to UTC.
    duck = duckdb.read_parquet(str(path)).to_arrow_table()
    assert duck.column_names == table.column_names
    for field, a, b in zip(table.schema, table.columns, duck.columns):
        assert a.null_count == b.null_count == 0
        if pa.types.is_timestamp(field.type):
            assert b.type.unit == "us" and b.type.tz is not None
            b = b.cast(field.type)
        assert a.equals(b), (field, b.type)

    # Fastparquet exposes the UTC epoch values as timezone-naive datetimes.
    expected = table.to_pandas()
    for name in expected.select_dtypes(include="datetimetz"):
        expected[name] = expected[name].dt.tz_convert(None)
    frame = fastparquet.ParquetFile(str(path)).to_pandas()
    pd.testing.assert_frame_equal(expected, frame, check_exact=True)
    return table


def check(args, folder):
    duckdb.execute("SET TimeZone = 'UTC'")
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
            verify(expected, cross_read(actual), (source.name, schema, clean, backend))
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
