"""Streaming, required Parquet columns using Pyroquet's flat page writer.

Project strings and numeric values separately. Transpose at most one row
group at a time, keeping only the page metadata needed for the footer.
"""

from std.sys import size_of, simd_width_of
from std.math import ceildiv
from std.memory import bitcast
from schedule import distribute
from decimal_bytes import pair, large_integer, fraction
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
    var numbers: List[UInt64]
    var describe: Bool

    def __init__(out self, capacity: Int = 0, describe: Bool = False):
        self.data = List[UInt8](capacity=capacity)
        self.describe = describe
        self.numbers = []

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

    @inline(.always)
    def integer(mut self, x: Int64):
        # Flags, counts and zero-valued statistics dominate ordinary rows.
        if UInt64(x) < 10:
            self.data.append(UInt8(x) + 48)
        elif UInt64(x) < 100:
            append_word(self.data, pair(UInt8(x)))
        elif x >= 0:
            large_integer(self.data, UInt64(x))
        else:
            x.write_to(self)

    def csv[T: Writable, //](mut self, value: T):
        comptime if T == Float64:
            var x = rebind[Float64](value)
            if abs(x) < 9007199254740992.0 and Float64(Int64(x)) == x:
                self.integer(Int64(x))
            elif not fraction(self.data, x):
                x.write_to(self)
        elif conforms_to(T, Intable) and T != UInt64:
            self.integer(Int64(Int(value)))
        else:
            value.write_to(self)

    def fixed[dtype: DType, //](mut self, kind: UInt8, value: Scalar[dtype]):
        if self.describe:
            self.data.append(kind)
        else:
            self.numbers.append(bitcast[.uint64](value))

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
        self.numbers.clear()

    def byte_count(self) -> Int:
        return len(self.data) + len(self.numbers) * 8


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
            self.encoded.resize(unsafe_uninit_length=capacity)
            # Only the initialized prefix returned by Snappy is written.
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
    var strings: List[Int]
    var numeric: List[Int]
    var matrix: List[UInt64]
    var chunks: List[_WrittenGroup]
    var offset: Int
    var total: Int
    var groups: Int
    var workers: Int
    var count: Int
    var _failed: Bool

    def __init__(
        out self,
        path: String,
        names: String,
        layout: List[UInt8],
        header: Bool,
        workers: Int,
    ) raises:
        self.columns = []
        self.strings = []
        self.matrix = []
        self.numeric = []
        self.chunks = []
        self.offset = 4
        self.total = 0
        self.groups = 0
        self.workers = workers
        self.count = 0
        self._failed = False
        if len(layout):
            var fields = names.split(",")
            if len(fields) != len(layout):
                raise Error("Parquet field count disagrees with schema")
            for i in range(len(layout)):
                self.columns.append(Column(String(fields[i]), layout[i]))
                if layout[i] == UTF8:
                    self.strings.append(i)
                else:
                    self.numeric.append(i)
            if not len(self.numeric):
                raise Error("Expected numeric flow columns")
            self.matrix = List[UInt64](capacity=GROUP_ROWS * len(self.numeric))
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
        var matrix = self.matrix.unsafe_ptr()
        var n = self.count
        var width = len(self.numeric)

        var numeric = self.numeric.unsafe_ptr()
        comptime tile = 2 * simd_width_of[DType.uint64]()

        # SAFETY: every numeric column appears once. Its disjoint byte
        # storage is stable through the join. The matrix has n full rows.
        def copy_tile[lanes: Int](base: Int) {imm}:
            comptime Target = MutPointer[UInt64, MutUntrackedOrigin]

            def target(j: Int) {imm} -> Target:
                var index = numeric.unsafe_offset(base + j)[]
                ref col = cols.unsafe_offset(index)[]
                col.data.resize(unsafe_uninit_length=n * 8)
                return (
                    col.data.unsafe_ptr()
                    .unsafe_bitcast[UInt64]()
                    .unsafe_origin_cast[MutUntrackedOrigin]()
                )

            var targets = Array[Target, lanes](fill_with=target)
            for r in range(n):
                comptime for j in range(lanes):
                    targets[j].unsafe_store[alignment=1](
                        r, matrix.unsafe_offset(r * width + base + j)[]
                    )

        def transpose(i: Int) {imm}:
            var base = i * tile
            if base + tile <= width:
                copy_tile[tile](base)
            else:
                for j in range(base, width):
                    copy_tile[1](j)

        var tasks = ceildiv(width, tile)
        distribute(transpose, tasks, min(tasks, self.workers))

        def encode(i: Int) {imm}:
            ref col = cols.unsafe_offset(i)[]
            col.encode()

        distribute(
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
        self.matrix.clear()
        self.total += self.count
        self.groups += 1
        self.count = 0

    def write(mut self, buf: RowBuffer) raises:
        # If a page write or layout check fails after a partial column,
        # neither retry the group nor append a footer over incomplete data.
        if self._failed:
            raise Error("Output already failed")
        self._failed = True
        self._write(buf)
        self._failed = False

    def _write(mut self, buf: RowBuffer) raises:
        if not len(self.columns):
            if len(buf.data):
                self.file.write_all(Span(buf.data))
            return
        # Variable-length strings are already length-prefixed. The fixed
        # fields form a dense matrix transposed by the compression workers.
        var pos = 0
        var width = len(self.numeric)
        var values = len(buf.numbers)
        if values % width:
            raise Error("Incomplete numeric row")
        var rows = values // width
        var start = 0
        while start < rows:
            var chunk = min(rows - start, GROUP_ROWS - self.count)
            self.matrix.extend(
                Span(buf.numbers)[start * width : (start + chunk) * width]
            )
            for _ in range(chunk):
                for i in self.strings:
                    if pos + 4 > len(buf.data):
                        raise Error("Incomplete packed record")
                    # SAFETY: the four-byte string length is in bounds.
                    var src = buf.data.unsafe_ptr().unsafe_offset(pos)
                    var length = (
                        Int(
                            src.unsafe_bitcast[UInt32]().unsafe_load[
                                alignment=1
                            ]()
                        )
                        + 4
                    )
                    if pos + length > len(buf.data):
                        raise Error("Incomplete string")
                    self.columns[i].data.extend(
                        Span(buf.data)[pos : pos + length]
                    )
                    pos += length
            start += chunk
            self.count += chunk
            if self.count == GROUP_ROWS:
                self.flush_group()
        if pos != len(buf.data):
            raise Error("Extra string data")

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
        if len(self.columns) and not self._failed:
            self.flush_group()
            var metadata = self.footer()
            append_word(metadata, UInt32(len(metadata)))
            self.file.write_all(Span(metadata))
            self.file.write_all("PAR1".as_bytes())
        self.file^.close()
