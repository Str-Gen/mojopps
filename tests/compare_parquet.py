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
    program,
    device_options,
    DATA,
    HEADER,
    REFERENCE,
    ROOT,
    SCHEMAS,
    application,
    frame,
    mixed,
    record,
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

    def case(source, schema, clean=False, *, group_sizes=None):
        nonlocal count
        flags = ["-f", schema, "--output", "parquet"]
        if clean:
            flags.append("--drop-contaminant-features")
        run([args.rust, "--threads", "1", *flags, "--export-path", ref, "pcap", source])
        expected = pq.read_table(ref)
        for backend in args.backends:
            run([*program(args, backend, schema), *flags, "--export-path", actual, source])
            verify(expected, cross_read(actual), (source.name, schema, clean, backend))
            if group_sizes is not None:
                groups = pq.ParquetFile(actual)
                sizes = [
                    groups.metadata.row_group(i).num_rows for i in range(groups.num_row_groups)
                ]
                assert sizes == group_sizes, (schema, clean, backend, sizes)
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
    # A bad next capture still closes the completed rows of the first,
    # including the final partial group. Check the surviving footer and
    # every value through three independent readers.
    bad = folder / "malformed.pcap"
    bad.write_bytes(bytes(60))
    for backend in args.backends:
        failure = run([
            *program(args, backend, "rustiflow"), "-f", "rustiflow",
            "--output", "parquet", "--export-path", actual, "pcap", fixture, bad,
        ], False)
        assert "Unknown capture magic" in failure.stderr, failure.stderr
        verify(pq.read_table(ref), cross_read(actual), ("valid prefix", backend))
        count += 1
    if args.row_groups:
        # A full numeric tile, a complete row group and a partial tail.
        # Close each key immediately to keep the UNSW watermark ordered.
        fixture.write_bytes(
            HEADER
            + b"".join(
                record(1_700_000_000_000_000 + i, frame(1000 + i, flags=4, payload=bytes(i % 37)))
                for i in range(8192 + 17)
            )
        )
        for schema in SCHEMAS:
            for clean in (False, True):
                case(fixture, schema, clean, group_sizes=[8192, 17])
    if args.tiled:
        from compare_multi import counters, split_input
        from compare_long import variable_runs
        from compare_tiled import directions

        clocks = [
            "--expiration-check-interval", "5", "--active-timeout", "18",
            "--idle-timeout", "4", "--output", "parquet",
        ]
        for label, generator in (
            ("tiled", split_input), ("long", variable_runs), ("directions", directions)
        ):
            opts = clocks if label == "directions" else [*clocks, "--early-export", "3"]
            fixture.write_bytes(generator())
            for schema in SCHEMAS[:-1]:
                for clean in (False, True):
                    flags = [*opts, "-f", schema]
                    if clean:
                        flags.append("--drop-contaminant-features")
                    run([args.rust, "--threads", "1", *flags, "--export-path", ref, "pcap", fixture])
                    result = run([
                        *program(args, "gpu", schema), "--gpu-stream-keys", "16384", "--stats",
                        "--gpu-tile-mib", "1", "--window-mib", "1", "--threads", "4",
                        *flags, "--export-path", actual, fixture,
                    ])
                    stats = counters(result)
                    assert stats["stream_files"] == "1" and int(stats["stream_tiles"]) >= 2, stats
                    if label == "long":
                        assert stats["reducer"] == "mixed", stats
                        assert min(int(stats[k]) for k in ("gpu_packets", "host_packets",
                                                           "stream_host_runs")) > 0, stats
                    verify(pq.read_table(ref), cross_read(actual), (label, schema, clean))
                    count += 1
    print(f"{count} typed Parquet comparisons passed")


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    device_options(cli)
    cli.add_argument("--tiled", action="store_true", help="Also test bounded GPU state across tiles")
    cli.add_argument("--exe", type=Path, default=ROOT / "build/mojopps")
    cli.add_argument("--rust", type=Path, default=REFERENCE / "target/release/rustiflow")
    cli.add_argument("--backends", nargs="+", default=["cpu"])
    cli.add_argument(
        "--row-groups", action="store_true", help="Cross a row-group boundary in every projection"
    )
    with tempfile.TemporaryDirectory() as tmp:
        check(cli.parse_args(), Path(tmp))
