"""The codecs of record bodies, column regions and overflow pages (FMT-216, FMT-220)."""

from __future__ import annotations

from wire import Cursor, require

ZERO_RUN, LZ4, BYTE_RUN, LZ77, CHUNKED = 0, 1, 2, 3, 4


def _runs(raw: bytes, marker: int, byte_run: bool) -> bytes:
    c = Cursor(raw)
    require(c.u8() == marker, "a run codec without its marker")
    size = c.uvarint(5)
    out = bytearray()
    while c.left():
        op = c.u8()
        if op < 0x80:
            out += c.take(op + 1)
        elif not byte_run:
            out += bytes(op - 0x7E if op < 0xFF else _count(c))
        elif op < 0xC0:
            out += bytes(op - 0x7E)
        elif op < 0xFD:
            out += c.take(1) * (op - 0xBE)
        elif op == 0xFD:
            out += bytes(_count(c))
        else:
            require(op == 0xFE, "the unassigned byte-run opcode ff")
            n = _count(c)
            out += c.take(1) * n
        require(len(out) <= size, "a run codec that makes more bytes than it says")
    require(len(out) == size, "a run codec that makes fewer bytes than it says")
    return bytes(out)


def _count(c: Cursor) -> int:
    n = c.uvarint(5)
    require(n >= 2, "a run of fewer than two bytes")
    return n


def lz4_block(raw: bytes, size: int | None) -> bytes:
    """An LZ4 block. A last token may be left unread when it brings no byte (FMT-216). Without a size it
    ends where its bytes end, behind literals."""
    c = Cursor(raw)
    out = bytearray()

    def extend(n: int) -> int:
        while True:
            x = c.u8()
            n += x
            if x != 255:
                return n

    while size is None or len(out) < size:
        token = c.u8()
        literals = token >> 4
        if literals == 15:
            literals = extend(literals)
        out += c.take(literals)
        if (c.left() == 0) if size is None else (len(out) >= size):
            break
        distance = c.u16()
        length = token & 15
        if length == 15:
            length = extend(length)
        length += 4
        require(0 < distance <= len(out), "a match in front of the first byte")
        start = len(out) - distance
        while length > 0:
            piece = out[start:start + length]
            out += piece
            length -= len(piece)
    require(size is None or len(out) == size, "an LZ block of another size")
    require(c.left() <= 1, f"{c.left()} bytes behind an LZ block")
    return bytes(out)


def decode(codec: int, raw: bytes, size: int | None = None) -> bytes:
    if codec == ZERO_RUN:
        out = _runs(raw, 0xFF, False)
    elif codec == BYTE_RUN:
        out = _runs(raw, 0xFE, True)
    elif codec == LZ77:
        out = _lz77(raw)
    elif codec == LZ4:
        out = lz4_block(raw, size)
    else:
        require(codec != 5, "codec 5 is reserved for Zstandard")
        require(False, f"unknown codec {codec}")
    require(size is None or len(out) == size, "a codec size that is not the outer one")
    return out


def _lz77(raw: bytes) -> bytes:
    c = Cursor(raw)
    require(c.u8() == 0xFD, "an LZ77 frame without its marker")
    size = c.uvarint(5)
    return lz4_block(raw[c.i:], size)
