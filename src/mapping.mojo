"""A read-only POSIX mapping. The caller must keep the file stable."""

from std.ffi import external_call
from std.io import RawFileDescriptor


struct Mapping(Movable):
    var _address: Int
    var size: Int

    def __init__(out self, path: String) raises:
        var file = open(path, "r")
        var size = Int(file.seek(0, 2))
        if size < 12:
            raise Error("Incomplete capture header")
        var fd = RawFileDescriptor(file)
        # PROT_READ, MAP_PRIVATE on Linux and macOS.
        var address = external_call["mmap", Int](
            Int(0), size, Int32(1), Int32(2), fd._raw(), Int(0)
        )
        file^.close()
        if address == -1:
            raise Error("Could not map capture")
        self._address = address
        self.size = size

    def data(self) -> ImmPointer[UInt8, origin_of(self)]:
        return ImmPointer[UInt8, origin_of(self)](
            unsafe_from_address=self._address
        )

    def __deinit__(deinit self):
        _ = external_call["munmap", Int32](self._address, self.size)
