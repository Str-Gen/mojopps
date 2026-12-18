"""Flat, required Parquet columns. PLAIN pages, one per column per row group."""

from std.sys import size_of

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


struct RowBuffer(Copyable):
    """A worker owns the buffer until its rows are handed to the writer."""

    var text: String
    var data: List[UInt8]
    var describe: Bool

    def __init__(out self, capacity: Int = 0, describe: Bool = False):
        self.text = String(capacity_bytes=capacity)
        self.data = []
        self.describe = describe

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
        self.text.resize(0)
        self.data.clear()


# Thrift compact wire tags for the subset used by Parquet metadata.
comptime I32 = 5
comptime I64 = 6
comptime BINARY = 8
comptime LIST = 9
comptime STRUCT = 12


struct Compact(Movable):
    var data: List[UInt8]
    var previous: Int
    var parents: List[Int]

    def __init__(out self):
        self.data = []
        self.previous = 0
        self.parents = []

    def start(mut self):
        self.parents.append(self.previous)
        self.previous = 0

    def stop(mut self):
        self.data.append(0)
        self.previous = self.parents.pop()

    def varint(mut self, var value: Int):
        while value >= 128:
            self.data.append(UInt8(value | 128))
            value >>= 7
        self.data.append(UInt8(value))

    def field(mut self, id: Int, tag: Int):
        # Field ids are increasing and the largest delta here is four.
        self.data.append(UInt8(((id - self.previous) << 4) | tag))
        self.previous = id

    def integer(mut self, id: Int, value: Int, tag: Int = I32):
        self.field(id, tag)
        # All numbers in these headers are nonnegative, so zigzag is 2x.
        self.varint(2 * value)

    def string(mut self, value: String):
        self.varint(value.byte_length())
        self.data.extend(value.as_bytes())

    def items(mut self, id: Int, kind: Int, n: Int):
        self.field(id, LIST)
        self.data.append(UInt8((min(n, 15) << 4) | kind))
        if n >= 15:
            self.varint(n)

    def page(mut self, count: Int, size: Int):
        self.data.clear()
        self.start()
        self.integer(1, 0)  # DATA_PAGE
        self.integer(2, size)
        self.integer(3, size)
        self.field(5, STRUCT)
        self.start()
        self.integer(1, count)
        self.integer(2, 0)  # PLAIN
        self.integer(
            3, 3
        )  # RLE level encoding. Required leaves have no levels.
        self.integer(4, 3)
        self.stop()
        self.stop()


struct Column(Movable):
    var name: String
    var kind: UInt8
    var data: List[UInt8]

    def __init__(out self, var name: String, kind: UInt8):
        self.name = name^
        self.kind = kind
        self.data = List[UInt8](capacity=GROUP_ROWS * 8)

    def physical(self) -> Int:
        return Int(INTEGER if self.kind == MICROS else self.kind)

    def schema(self, mut footer: Compact):
        footer.start()
        footer.integer(1, self.physical())
        footer.integer(3, 0)  # REQUIRED
        footer.field(4, BINARY)
        footer.string(self.name)
        if self.kind == UTF8 or self.kind == MICROS:
            footer.integer(6, 0 if self.kind == UTF8 else 10)
        footer.stop()

    def metadata(self, mut outp: Compact, count: Int, offset: Int, size: Int):
        outp.start()
        outp.integer(2, 0, I64)  # deprecated file_offset
        outp.field(3, STRUCT)
        outp.start()
        outp.integer(1, self.physical())
        outp.items(2, I32, 2)
        outp.varint(0)  # PLAIN
        outp.varint(6)  # RLE, zigzag
        outp.items(3, BINARY, 1)
        outp.string(self.name)
        outp.integer(4, 0)  # UNCOMPRESSED
        outp.integer(5, count, I64)
        outp.integer(6, size, I64)
        outp.integer(7, size, I64)
        outp.integer(9, offset, I64)
        outp.stop()
        outp.stop()


struct Output(Movable):
    var file: FileHandle
    var columns: List[Column]
    var metadata: Compact
    var offset: Int
    var total: Int
    var groups: Int
    var count: Int

    def __init__(
        out self, path: String, names: String, layout: List[UInt8], header: Bool
    ) raises:
        self.columns = []
        self.metadata = Compact()
        self.offset = 4
        self.total = 0
        self.groups = 0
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
        var start = self.offset
        var page = Compact()
        self.metadata.start()
        self.metadata.items(1, STRUCT, len(self.columns))
        for i in range(len(self.columns)):
            ref column = self.columns[i]
            page.page(self.count, len(column.data))
            self.file.write_all(Span(page.data))
            self.file.write_all(Span(column.data))
            var size = len(page.data) + len(column.data)
            column.metadata(self.metadata, self.count, self.offset, size)
            self.offset += size
            column.data.clear()
        self.metadata.integer(2, self.offset - start, I64)
        self.metadata.integer(3, self.count, I64)
        self.metadata.stop()
        self.total += self.count
        self.groups += 1
        self.count = 0

    def write(mut self, buf: RowBuffer) raises:
        if not len(self.columns):
            if buf.text.byte_length():
                self.file.write_all(buf.text.as_bytes())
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

    def close(deinit self) raises:
        if len(self.columns):
            self.flush_group()
            var footer = Compact()
            footer.start()
            footer.integer(1, 1)  # Parquet v1
            footer.items(2, STRUCT, 1 + len(self.columns))
            footer.start()
            footer.field(4, BINARY)
            footer.string("schema")
            footer.integer(5, len(self.columns))
            footer.stop()
            for i in range(len(self.columns)):
                self.columns[i].schema(footer)
            footer.integer(3, self.total, I64)
            footer.items(4, STRUCT, self.groups)
            footer.data.extend(Span(self.metadata.data))
            footer.field(6, BINARY)
            footer.string("mojopps")
            footer.stop()
            if len(footer.data) > 0xFFFFFFFF:
                raise Error("Parquet footer exceeds 4 GiB")
            append_word(footer.data, UInt32(len(footer.data)))
            self.file.write_all(Span(footer.data))
            self.file.write_all("PAR1".as_bytes())
        self.file^.close()
