# /// script
# requires-python = ">=3.11,<3.14"
# dependencies = ["pyarrow==25.0.1", "numpy==2.5.5"]
# ///
"""Verify page order, encoded bytes, timestamps and floating point payloads."""

import argparse
import subprocess
import sys
import tempfile
from pathlib import Path

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from bench.column_digest import summarize


def manifests(folder):
    """Row order and compression may vary. Every field and bit must match."""
    file = folder / "manifest.parquet"
    bits = np.array([0, 1 << 63, 0x7FF8000000000142], dtype="uint64")
    utc = pa.timestamp("us", tz="UTC")
    data = dict(flow_id=["b", "c", "a"], packet_count=[1, 2, 1 << 32],
                time=pa.array([-1, 0, 123], type=utc), measure=bits.view("float64"),
                text=["", "λ", "Ω"])
    table = pa.table(data)
    pq.write_table(table, file, row_group_size=1, compression="NONE")
    expected = summarize(file, packets=(1 << 32) + 3, rows=3)
    pq.write_table(table.take([2, 0, 1]), file, compression="snappy")
    assert expected == summarize(file)
    for changed in (
        dict(time=pa.array([-1, 0, 123], type=pa.timestamp("us"))),
        dict(measure=(bits ^ np.array([1 << 63, 0, 0], dtype="uint64")).view("float64")),
        dict(measure=(bits ^ np.array([0, 0, 1], dtype="uint64")).view("float64")),
        dict(text=["", "λ", "Ψ"]),
    ):
        pq.write_table(pa.table(data | changed), file)
        assert expected != summarize(file)
    for changed in (dict(flow_id=["c", "c", "a"]), dict(text=["", "λ", None]),
                    dict(packet_count=[1, 0, 2]), dict(packet_count=[1, 2, 9])):
        pq.write_table(pa.table(data | changed), file)
        try:
            summarize(file, packets=(1 << 32) + 3)
        except ValueError:
            continue
        raise AssertionError(f"Bad projection accepted {changed}")
    pq.write_table(pa.table(data | dict(packet_count=[1, 2, (1 << 63) - 1])), file)
    assert summarize(file)["packets"] == (1 << 63) + 2


def verify(folder, strings):
    prefix = folder / f"rows{int(strings)}"
    ref = Path(f"{prefix}-serial")
    encoded = ref.read_bytes()
    for workers in (1, 2, 7, 32):
        assert Path(f"{prefix}-{workers}").read_bytes() == encoded, (strings, workers)
    file = pq.ParquetFile(ref)
    table = file.read()
    rows = 3 * 8192 + 113
    assert len(table) == rows
    assert [file.metadata.row_group(i).num_rows for i in range(file.num_row_groups)] == [
        8192, 8192, 8192, 113,
    ]
    ids = np.arange(rows, dtype="int64")
    assert np.array_equal(table["id"].to_numpy(), ids)
    assert np.array_equal(table["delta"].to_numpy(), -ids)
    assert np.array_equal(table["time"].cast("int64").to_numpy(), ids - 1024)
    if strings:
        assert np.array_equal(table["code"].to_numpy(), 991 * ids)
        assert table["name"].to_pylist() == [f"item{i}" for i in range(rows)]
        assert table["short"].to_pylist() == ["λ" if i % 2 else "" for i in range(rows)]
    bits = table["measure"].to_numpy().view("uint64")
    assert np.all(bits[1::2] == 2**63)
    assert np.all(bits[::2] == np.uint64(0x7FF8000000000000) + ids[::2].astype("uint64"))


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("exe", type=Path)
    exe = cli.parse_args().exe.resolve(strict=True)
    with tempfile.TemporaryDirectory() as tmp:
        folder = Path(tmp)
        subprocess.run([exe, folder / "rows"], check=True)
        for strings in (False, True):
            verify(folder, strings)
        manifests(folder)
    print("10 ordered Parquet files and sorted column digests passed")
