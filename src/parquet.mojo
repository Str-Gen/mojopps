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


struct _Range(Movable):
    """Absolute row interval and reusable offsets into one worker's strings."""

    var start: Int
    var end: Int
    var offsets: List[Int]

    def __init__(out self):
        self.start = 0
        self.end = 0
        self.offsets = []

    def index(mut self, data: ImmSpan[UInt8, _], strings: Int):
        self.offsets.clear()
        if self.end == self.start:
            return
        var n = (self.end - self.start) * strings
        self.offsets.reserve(n + 1)
        var pos = 0
        for _ in range(n):
            if len(data) - pos < 4:
                return
            # SAFETY: exactly four bytes of length are in range.
            var length = Int(
                data.unsafe_ptr()
                .unsafe_offset(pos)
                .unsafe_bitcast[UInt32]()
                .unsafe_load[alignment=1]()
            )
            if length > len(data) - pos - 4:
                return
            self.offsets.append(pos)
            pos += 4 + length
        if pos == len(data):
            self.offsets.append(pos)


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
    var _parts: List[_Range]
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
        self._parts = []
        self.numeric = []
        self.chunks = []
        self.offset = 4
        self.total = 0
        self.groups = 0
        self.workers = workers
        self.count = 0
        self._failed = False
        if workers < 1:
            raise Error("Expected at least one output worker")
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
            ref col = cols.unsafe_offset(i)[]
            col.encode()

        distribute(
            encode, len(self.columns), min(self.workers, len(self.columns))
        )
        self._publish()

    def _publish(mut self) raises:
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
        # SAFETY: the single borrowed row buffer is live through the join.
        self.write_batch(Span(unsafe_ptr=Pointer(to=buf), length=1))

    def write_batch(
        mut self, rows: ImmSpan[RowBuffer, _], expected: Optional[Int] = None
    ) raises:
        """Write consecutive buffers in order, even when they span several groups.
        """
        # Neither retry a partial column nor append a footer over incomplete data.
        if self._failed:
            raise Error("Output already failed")
        self._failed = True
        if len(self.columns):
            self._typed(rows, expected)
        else:
            for i in range(len(rows)):
                if len(rows[i].data):
                    self.file.write_all(Span(rows[i].data))
        self._failed = False

    def _typed(
        mut self, rows: ImmSpan[RowBuffer, _], expected: Optional[Int]
    ) raises:
        var width = len(self.numeric)
        var variable = len(self.strings)
        var count = len(rows)
        var total = 0
        while len(self._parts) < count:
            self._parts.append(_Range())
        for i in range(count):
            var words = len(rows[i].numbers)
            if words % width:
                raise Error("Incomplete numeric row")
            var n = words // width
            var size = len(rows[i].data)
            if n > Int.max - total or (variable and n > size // 4 // variable):
                raise Error("Incomplete packed record")
            if size and (not n or not variable):
                raise Error("Extra string data")
            self._parts[i].start = total
            total += n
            self._parts[i].end = total
        if expected and total != expected.value():
            raise Error("Unexpected typed row count")
        if not total:
            return

        var buffers = rows.unsafe_ptr()
        if variable:
            var scan = self._parts.unsafe_ptr()

            # SAFETY: each task indexes exactly one buffer. All string lengths
            # must be validated before a single column is touched.
            def inspect(i: Int) {imm}:
                scan.unsafe_offset(i)[].index(
                    Span(buffers.unsafe_offset(i)[].data), variable
                )

            distribute(inspect, count, min(count, self.workers))
            for i in range(count):
                ref part = self._parts[i]
                var n = part.end - part.start
                if n and len(part.offsets) != n * variable + 1:
                    raise Error("Incomplete string or extra string data")

        # A short run of adjacent columns shares the input cache lines.
        # Leave several independent tasks per large schema.
        comptime tile = min(4, simd_width_of[DType.uint64]())
        var groups = ceildiv(width, tile)
        var tasks = groups + variable
        var first = 0
        var begin = 0
        while begin < total:
            var parts = self._parts.unsafe_ptr()
            var cols = self.columns.unsafe_ptr()
            var numeric = self.numeric.unsafe_ptr()
            var strings = self.strings.unsafe_ptr()
            var finish = begin + min(total - begin, GROUP_ROWS - self.count)
            while self._parts[first].end <= begin:
                first += 1
            var last = first + 1
            while self._parts[last - 1].end < finish:
                last += 1
            var prefix = self.count
            var size = prefix + (finish - begin)
            var full = size == GROUP_ROWS

            # SAFETY: each numeric column belongs to a single task. All source
            # buffers and index arrays are immutable until distribute returns.
            def fixed[lanes: Int](base: Int) {imm}:
                # Each destination is a different column. Only the owning
                # task resizes it, once, before taking its address. These
                # pointers remain private to this call of fixed().
                comptime Target = MutPointer[UInt64, MutUntrackedOrigin]

                def target(j: Int) {imm} -> Target:
                    ref col = cols.unsafe_offset(
                        numeric.unsafe_offset(base + j)[]
                    )[]
                    col.data.resize(unsafe_uninit_length=size * 8)
                    return (
                        col.data.unsafe_ptr()
                        .unsafe_bitcast[UInt64]()
                        .unsafe_origin_cast[MutUntrackedOrigin]()
                    )

                var targets = Array[Target, lanes](fill_with=target)
                for w in range(first, last):
                    ref part = parts.unsafe_offset(w)[]
                    var lo = max(part.start, begin)
                    var hi = min(part.end, finish)
                    var src = buffers.unsafe_offset(w)[].numbers.unsafe_ptr()
                    for r in range(lo, hi):
                        comptime for j in range(lanes):
                            targets[j].unsafe_store[alignment=1](
                                prefix + (r - begin),
                                src.unsafe_offset(
                                    (r - part.start) * width + base + j
                                )[],
                            )
                if full:
                    comptime for j in range(lanes):
                        ref col = cols.unsafe_offset(
                            numeric.unsafe_offset(base + j)[]
                        )[]
                        col.encode()

            def gather(i: Int) {imm}:
                if i < groups:
                    var base = tile * i
                    if base + tile <= width:
                        fixed[tile](base)
                    else:
                        for col in range(base, width):
                            fixed[1](col)
                else:
                    var index = i - groups
                    ref col = cols.unsafe_offset(
                        strings.unsafe_offset(index)[]
                    )[]
                    for w in range(first, last):
                        ref part = parts.unsafe_offset(w)[]
                        var lo = max(part.start, begin) - part.start
                        var hi = min(part.end, finish) - part.start
                        ref data = buffers.unsafe_offset(w)[].data
                        for r in range(lo, hi):
                            var j = r * variable + index
                            col.data.extend(
                                Span(data)[
                                    part.offsets[j] : part.offsets[j + 1]
                                ]
                            )
                    if full:
                        col.encode()

            var workers = (
                min(tasks, self.workers) if full or finish - begin >= 128 else 1
            )
            distribute(gather, tasks, workers)
            self.count = size
            if full:
                self._publish()
            begin = finish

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
