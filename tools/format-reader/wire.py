"""Bytes with a position: every read moves on, and a structure ends where its bytes end."""

from __future__ import annotations

import struct


class FormatError(ValueError):
    """Bytes that no rule of the format explains."""


def require(condition, message: str) -> None:
    if not condition:
        raise FormatError(message)


class Cursor:
    """A reader over one image. Scalars are little-endian unless the name says otherwise."""

    __slots__ = ("b", "i", "end")

    def __init__(self, b, i: int = 0, end: int | None = None):
        self.b = b
        self.i = i
        self.end = len(b) if end is None else end

    def left(self) -> int:
        return self.end - self.i

    def take(self, n: int) -> bytes:
        require(0 <= n <= self.end - self.i, f"{n} bytes wanted at {self.i}, {self.end - self.i} are there")
        self.i += n
        return bytes(self.b[self.i - n:self.i])

    def _scalar(self, code: str, n: int):
        return struct.unpack(code, self.take(n))[0]

    def u8(self) -> int:
        require(self.i < self.end, f"a byte wanted at the end {self.end}")
        self.i += 1
        return self.b[self.i - 1]

    def u16(self) -> int:
        return self._scalar("<H", 2)

    def u16be(self) -> int:
        return self._scalar(">H", 2)

    def i16(self) -> int:
        return self._scalar("<h", 2)

    def i32(self) -> int:
        return self._scalar("<i", 4)

    def u32(self) -> int:
        return self._scalar("<I", 4)

    def u32be(self) -> int:
        return self._scalar(">I", 4)

    def i32be(self) -> int:
        return self._scalar(">i", 4)

    def i64(self) -> int:
        return self._scalar("<q", 8)

    def u64(self) -> int:
        return self._scalar("<Q", 8)

    def i64be(self) -> int:
        return self._scalar(">q", 8)

    def f64(self) -> float:
        return self._scalar("<d", 8)

    def uvarint(self, longest: int = 10, minimal: bool = True) -> int:
        """Groups of seven bits, least significant first, in the smallest number of bytes."""
        value = shift = 0
        for n in range(longest):
            x = self.u8()
            value |= (x & 0x7F) << shift
            shift += 7
            if x < 0x80:
                require(not minimal or n == 0 or x != 0, f"a varint that is longer than needed ends at {self.i}")
                require(value < 1 << 64, "a varint above 64 bits")
                return value
        raise FormatError(f"a varint of more than {longest} bytes ends at {self.i}")

    def svarint(self) -> int:
        v = self.uvarint()
        return v >> 1 ^ -(v & 1)

    def finish(self, what: str) -> None:
        require(self.i == self.end, f"{self.end - self.i} bytes behind the end of {what}, at {self.i}")


def bit_set(c: Cursor) -> list:
    """The presence bitmap: an i16 byte length, then the bits, least significant first (FMT-229)."""
    n = c.i16()
    require(n >= 0, "a negative bitmap length")
    raw = c.take(n)
    require(n == 0 or raw[-1] != 0, "a bitmap with a trailing zero byte")
    return [8 * i + j for i, x in enumerate(raw) for j in range(8) if x >> j & 1]


def bits_lsb(raw, count: int, width: int, start: int = 0) -> list:
    """Unsigned values of `width` bits each, packed from the least significant bit on."""
    if width == 0:
        return [0] * count
    v = int.from_bytes(raw[start // 8:(start + count * width + 7) // 8], "little") >> start % 8
    mask = (1 << width) - 1
    out = []
    # Cut into pieces of 512 values: shifting one huge number for every value is quadratic.
    step = 512 * width
    piece_mask = (1 << step) - 1
    while len(out) < count:
        piece = v & piece_mask
        v >>= step
        for _ in range(min(512, count - len(out))):
            out.append(piece & mask)
            piece >>= width
    return out
