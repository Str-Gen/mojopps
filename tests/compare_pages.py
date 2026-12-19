# /// script
# requires-python = ">=3.11,<3.14"
# dependencies = ["pyarrow==25.0.1", "numpy==2.5.5"]
# ///
"""Verify page order, encoded bytes, timestamps and floating point payloads."""

import argparse
import subprocess
import tempfile
from pathlib import Path

import numpy as np
import pyarrow.parquet as pq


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
    print("10 ordered Parquet files matched in bytes and values")
