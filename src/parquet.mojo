"""Streaming, required Parquet columns using Pyroquet's flat page writer.

The projection emits packed rows in parallel. Keep only a row group of
transposed columns and the per-page metadata required by the footer.
"""

from std.sys import size_of
from max.algorithm import parallelize
from compact_protocol import CompactLimits, CompactType, CompactWriter
from mojo_snappy import compress_into, max_compressed_length
from pyroquet.format.codes import CompressionCodec
from pyroquet.format.flat_writer import (
    _WrittenField,
    _WrittenGroup,
    _i32,
    _i64,
    _plain_header,
    _string,
    _write_chunk,
    _write_schema_field,
)

# Physical Parquet types. A timestamp is an annotated INT64.
comptime INTEGER: UInt8 = 2
comptime DOUBLE: UInt8 = 5
comptime UTF8: UInt8 = 6
comptime MICROS: UInt8 = 10
comptime GROUP_ROWS = 8192


@inline(.always)
def append_word[dtype: DType, //](mut data: List[UInt8], value: Scalar[dtype]):
    # SAFETY: reserve exactly one scalar and initialize it immediately.
    # All supported targets are little-endian. Fields need not be aligned.
    var pos = len(data)
    data.resize(unsafe_uninit_length=pos + size_of[Scalar[dtype]]())
    data.unsafe_ptr().unsafe_offset(pos).unsafe_bitcast[
        Scalar[dtype]
    ]().unsafe_store[alignment=1](value)


struct RowBuffer(Copyable, Writer):
    """A worker owns the buffer until its rows are handed to the writer."""

    var data: List[UInt8]
    var describe: Bool

    def __init__(out self, capacity: Int = 0, describe: Bool = False):
        self.data = List[UInt8](capacity=capacity)
        self.describe = describe

    def write_string(mut self, string: StringSpan):
        self.data.extend(string.as_bytes())

    def write[*Ts: Writable](mut self, *args: *Ts):
        # The standard shortest-roundtrip float formatter emits decimal
        # digits as individual bytes. Bypass per-digit string conversion.
        comptime for i in range(len(Ts)):
            comptime if Ts[i] == UInt8:
                self.integer(Int64(rebind[UInt8](args[i])))
            else:
                args[i].write_to(self)

    def integer(mut self, x: Int64):
        # Flags, counts and zero-valued statistics dominate ordinary rows.
        if UInt64(x) < 10:
            self.data.append(UInt8(x) + 48)
        elif UInt64(x) < 100:
            self.data.append(UInt8(x) // 10 + 48)
            self.data.append(UInt8(x) % 10 + 48)
        else:
            x.write_to(self)

    def csv[T: Writable, //](mut self, value: T):
        comptime if T == Float64:
            var x = rebind[Float64](value)
            if abs(x) < 9007199254740992.0 and Float64(Int64(x)) == x:
                self.integer(Int64(x))
            else:
                x.write_to(self)
        elif conforms_to(T, Intable) and T != UInt64:
            self.integer(Int64(Int(value)))
        else:
            value.write_to(self)

    def fixed[dtype: DType, //](mut self, kind: UInt8, value: Scalar[dtype]):
        if self.describe:
            self.data.append(kind)
        else:
            append_word(self.data, value)

    def string(mut self, bytes: ImmSpan[UInt8, _]):
        if self.describe:
            self.data.append(UTF8)
        else:
            append_word(self.data, UInt32(len(bytes)))
            self.data.extend(bytes)

    def value[T: Writable, //](mut self, x: T):
        comptime if T == Float64:
            self.fixed(DOUBLE, rebind[Float64](x))
        elif T == String:
            self.string(rebind[String](x).as_bytes())
        elif T == StaticString:
            self.string(rebind[StaticString](x).as_bytes())
        elif conforms_to(T, Intable):
            self.fixed(INTEGER, Int64(Int(x)))
        else:
            comptime assert False, "Unknown Parquet field type"

    def clear(mut self):
        self.data.clear()


struct Column(Movable):
    var name: String
    var kind: UInt8
    var size: Int
    var encoded: List[UInt8]
    var data: List[UInt8]

    def __init__(out self, var name: String, kind: UInt8):
        self.name = name^
        self.kind = kind
        self.size = 0
        self.encoded = []
        self.data = List[UInt8](capacity=GROUP_ROWS * 8)

    def encode(mut self):
        # The parallel body cannot raise. Only the owning worker writes size.
        try:
            var capacity = max_compressed_length(len(self.data))
            self.encoded.resize(capacity, fill=0)
            self.size = compress_into(self.data[:], self.encoded[:])
        except:
            self.size = -1

    def field(self) -> _WrittenField[origin_of(self.name)]:
        return _WrittenField(
            Pointer(to=self.name),
            Int(INTEGER if self.kind == MICROS else self.kind),
            0,
            False,
            False,
            CompressionCodec.SNAPPY,
            0,
            is_string=self.kind == UTF8,
        )

    def schema(self, mut writer: CompactWriter) raises:
        if self.kind != MICROS:
            _write_schema_field(writer, self.field())
            return
        # Pyroquet's numeric writer has no timestamp type. Emit the UTC
        # annotation and its legacy ConvertedType for RustiFlow compatibility.
        writer.begin_struct()
        _i32(writer, 1, Int(INTEGER))
        _i32(writer, 3, 0)  # REQUIRED
        _string(writer, 4, self.name)
        _i32(writer, 6, 10)  # TIMESTAMP_MICROS
        writer.write_field(10, CompactType.STRUCT)  # LogicalType
        writer.begin_struct()
        writer.write_field(8, CompactType.STRUCT)  # TimestampType
        writer.begin_struct()
        writer.write_bool_field(1, True)  # isAdjustedToUTC
        writer.write_field(2, CompactType.STRUCT)  # TimeUnit
        writer.begin_struct()
        writer.write_field(2, CompactType.STRUCT)  # MicroSeconds
        writer.begin_struct()
        comptime for _ in range(5):
            writer.end_struct()


struct Output(Movable):
    var file: FileHandle
    var columns: List[Column]
    var chunks: List[_WrittenGroup]
    var offset: Int
    var total: Int
    var groups: Int
    var workers: Int
    var count: Int

    def __init__(
        out self,
        path: String,
        names: String,
        layout: List[UInt8],
        header: Bool,
        workers: Int,
    ) raises:
        self.columns = []
        self.chunks = []
        self.offset = 4
        self.total = 0
        self.groups = 0
        self.workers = workers
        self.count = 0
        if len(layout):
            var fields = names.split(",")
            if len(fields) != len(layout):
                raise Error("Parquet field count disagrees with schema")
            for i in range(len(layout)):
                self.columns.append(Column(String(fields[i]), layout[i]))
        self.file = open(path, "w")
        if len(layout):
            self.file.write_all("PAR1".as_bytes())
        elif header:
            self.file.write_all(names.as_bytes())
            self.file.write_all("\n".as_bytes())

    def flush_group(mut self) raises:
        if not self.count:
            return
        var cols = self.columns.unsafe_ptr()

        def encode(i: Int) {imm}:
            # SAFETY: the columns are stable, each task has a private
            # output buffer, and the writer runs only after they join.
            ref col = cols.unsafe_offset(i)[]
            col.encode()

        parallelize(
            encode, len(self.columns), min(self.workers, len(self.columns))
        )
        for i in range(len(self.columns)):
            ref column = self.columns[i]
            if column.size < 0:
                raise Error("Snappy compression failed for " + column.name)
            var header = _plain_header(
                self.count,
                len(column.data),
                compressed_size=column.size,
            )
            self.file.write_all(Span(header))
            self.file.write_all(column.encoded[: column.size])
            var size = len(header) + column.size
            self.chunks.append(
                _WrittenGroup(
                    Int64(self.offset),
                    Int64(size),
                    Int64(len(header) + len(column.data)),
                    Int64(self.count),
                    0,
                )
            )
            self.offset += size
            column.data.clear()
        self.total += self.count
        self.groups += 1
        self.count = 0

    def write(mut self, buf: RowBuffer) raises:
        if not len(self.columns):
            if len(buf.data):
                self.file.write_all(Span(buf.data))
            return
        # The same projection emitted the schema and these packed rows.
        # Transpose into bounded column chunks without parsing CSV.
        var pos = 0
        var n = len(buf.data)
        while pos < n:
            for i in range(len(self.columns)):
                ref col = self.columns[i]
                if pos + 4 > n:
                    raise Error("Incomplete packed record")
                # SAFETY: at least four bytes remain. Read the next eight
                # only after validating the type and the remaining length.
                var src = buf.data.unsafe_ptr().unsafe_offset(pos)
                if col.kind == UTF8:
                    var length = (
                        Int(
                            src.unsafe_bitcast[UInt32]().unsafe_load[
                                alignment=1
                            ]()
                        )
                        + 4
                    )
                    if pos + length > n:
                        raise Error("Incomplete string")
                    col.data.extend(Span(buf.data)[pos : pos + length])
                    pos += length
                else:
                    if pos + 8 > n:
                        raise Error("Incomplete numeric column")
                    append_word(
                        col.data,
                        src.unsafe_bitcast[UInt64]().unsafe_load[alignment=1](),
                    )
                    pos += 8
            self.count += 1
            if self.count == GROUP_ROWS:
                self.flush_group()

    def footer(self) raises -> List[UInt8]:
        var writer = CompactWriter(CompactLimits(max_bytes=Int(UInt32.max)))
        writer.begin_struct()
        _i32(writer, 1, 1)
        writer.write_field(2, CompactType.LIST)
        writer.write_collection(CompactType.STRUCT, 1 + len(self.columns))
        writer.begin_struct()
        _string(writer, 4, "schema")
        _i32(writer, 5, len(self.columns))
        writer.end_struct()
        for i in range(len(self.columns)):
            self.columns[i].schema(writer)
        _i64(writer, 3, Int64(self.total))
        writer.write_field(4, CompactType.LIST)
        writer.write_collection(CompactType.STRUCT, self.groups)
        for group in range(self.groups):
            writer.begin_struct()
            writer.write_field(1, CompactType.LIST)
            writer.write_collection(CompactType.STRUCT, len(self.columns))
            var start = group * len(self.columns)
            var bytes = Int64(0)
            for i in range(len(self.columns)):
                ref chunk = self.chunks[start + i]
                _write_chunk(writer, self.columns[i].field(), chunk)
                bytes += chunk.uncompressed_size
            _i64(writer, 2, bytes)
            _i64(writer, 3, self.chunks[start].rows)
            writer.end_struct()
        _string(writer, 6, "mojopps / Pyroquet")
        writer.end_struct()
        return writer^.finish()

    def close(deinit self) raises:
        if len(self.columns):
            self.flush_group()
            var metadata = self.footer()
            append_word(metadata, UInt32(len(metadata)))
            self.file.write_all(Span(metadata))
            self.file.write_all("PAR1".as_bytes())
        self.file^.close()
