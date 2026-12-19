# /// script
# requires-python = ">=3.11,<3.14"
# dependencies = ["pyarrow==25.0.1", "numpy==2.5.5"]
# ///
"""Compare full RustiFlow Parquet exports with exactly one row per flow ID.

Sort the IDs once, then read one column at a time. Compare raw typed values
in that order, independent of grouping, compression and publication order.
This is a fixture check for dense exports. It rejects ambiguous row keys.
"""

import argparse
import hashlib
import json
import struct
import sys
from pathlib import Path

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq


def ordered_digest(array, order):
    """Hash the logical span only. Arrow buffers may include spare storage."""
    if array.null_count:
        raise ValueError("Null field in a dense projection")
    values = pc.take(array, order)
    if values.offset:
        raise ValueError("Unexpected sliced result")
    h = hashlib.sha256()
    if pa.types.is_string(values.type):
        _, offsets, chars = values.buffers()
        h.update(memoryview(offsets)[:4 * (len(values) + 1)])
        length, = struct.unpack_from("=i", offsets, 4 * len(values))
        h.update(memoryview(chars)[:length])
    elif (pa.types.is_int64(values.type) or pa.types.is_float64(values.type)
          or pa.types.is_timestamp(values.type)):
        # No numerical conversion. Includes NaN payloads, signed zero and
        # all eight bytes of each UTC timestamp.
        h.update(memoryview(values.buffers()[1])[:8 * len(values)])
    else:
        raise ValueError(f"Unsupported field type {values.type}")
    return h.hexdigest()


def summarize(path, *, rows=None, packets=None):
    """Return a versioned digest of names, types and all ordered values."""
    with pq.ParquetFile(path) as source:
        n = source.metadata.num_rows
        if n < 1 or (rows is not None and n != rows):
            raise ValueError(f"Unexpected row count {n}")
        schema = source.schema_arrow
        if len(set(schema.names)) != len(schema) or len(schema) != len(source.schema):
            raise ValueError("Expected distinct flat fields")
        if "flow_id" not in schema.names or "packet_count" not in schema.names:
            raise ValueError("Expected a full RustiFlow projection")
        if not (pa.types.is_string(schema.field("flow_id").type)
                and pa.types.is_int64(schema.field("packet_count").type)):
            raise ValueError("Invalid identity or count type")

        def read(name):
            result = source.read(columns=[name], use_threads=False).column(0).combine_chunks()
            if len(result) != n or result.null_count:
                raise ValueError(f"Incomplete field {name}")
            return result

        keys = read("flow_id")
        order = pc.sort_indices(keys)
        ids = pc.take(keys, order)
        if n > 1 and pc.any(pc.equal(ids.slice(1), ids.slice(0, n - 1))).as_py():
            raise ValueError("More than one exported row per flow ID")
        del ids, keys
        fields = []
        for i, field in enumerate(schema):
            column = read(field.name)
            if field.name == "packet_count":
                if pc.min(column).as_py() <= 0:
                    raise ValueError("Nonpositive packet count")
                if n * pc.max(column).as_py() >= 1 << 63:
                    total = int(pc.sum(column.cast(pa.decimal128(38, 0))).as_py())
                else:
                    total = pc.sum(column).as_py()
                if packets is not None and total != packets:
                    raise ValueError(f"Invalid packet counts, sum {total}")
            storage = source.schema.column(i)
            fields.append(dict(name=field.name, type=str(field.type), nullable=field.nullable,
                               physical=storage.physical_type,
                               logical=json.loads(storage.logical_type.to_json()),
                               sha256=ordered_digest(column, order)))
            del column
    spec = dict(version=1, byte_order=sys.byteorder, rows=n, packets=total, fields=fields)
    raw = json.dumps(spec, sort_keys=True, separators=(",", ":")).encode()
    return dict(**spec, sha256=hashlib.sha256(raw).hexdigest())


def main():
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("files", nargs="+", type=Path)
    cli.add_argument("--rows", type=int)
    cli.add_argument("--packets", type=int)
    cli.add_argument("--json", type=Path, help="Write the first manifest to a new file")
    cli.add_argument("--expect", type=Path, help="Require a previously saved manifest")
    args = cli.parse_args()
    reference = json.loads(args.expect.read_text()) if args.expect else None
    for i, path in enumerate(args.files):
        check = summarize(path, rows=args.rows, packets=args.packets)
        if reference is None:
            reference = check
        if check != reference:
            delta = [f["name"] for f in check["fields"] if f not in reference["fields"]]
            raise ValueError(f"{path} differs from reference, changed columns {delta}")
        if args.json and i == 0:
            with args.json.open("x") as out:
                json.dump(check, out, indent=2)
                out.write("\n")
        print(check["sha256"], path, check["rows"], "rows", check["packets"], "packets",
              len(check["fields"]), "fields")


if __name__ == "__main__":
    main()
