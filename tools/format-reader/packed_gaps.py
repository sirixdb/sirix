"""Ascending numbers as packed gaps: long posting lists (FMT-290) and the keys of live names (FMT-291)."""

from __future__ import annotations

from wire import Cursor, bits_lsb, require

GAPS, BITMAP = 1, 2


def _gaps(c: Cursor, count: int, widest: int) -> list:
    """The width, the least gap and the packed rest of `count` gaps."""
    width = c.u8()
    require(width <= widest, f"gaps of {width} bits")
    least = c.uvarint(9)
    require(least > 0, "a gap of 0")
    return [least + rest for rest in bits_lsb(c.take((count * width + 7) // 8), count, width)]


def long_list(value: bytes) -> set:
    """The ordinals of a chunk of more than 64."""
    require(len(value) <= 8195, "a list longer than a bitmap")
    c = Cursor(value)
    form, count = c.u8(), c.u16() + 1
    if form == BITMAP:
        raw = c.take(len(value) - 3)
        require(raw and raw[-1], "a bitmap that does not end with an ordinal")
        out = [8 * i + j for i, x in enumerate(raw) for j in range(8) if x >> j & 1]
        require(len(out) == count, "a bitmap of another number of ordinals")
        return set(out)
    require(form == GAPS, f"a long list of form {form}")
    last = c.u16()
    start = c.i
    firsts, places = [c.u16()], [c.u16()]
    require(places[0] >= 4 and places[0] % 4 == 0, "a directory of a wrong length")
    for _ in range(places[0] // 4 - 1):
        firsts.append(c.u16())
        places.append(c.u16())
    out = []
    for first, place in zip(firsts, places):
        require(c.i - start == place, "a block at another place than its directory says")
        require(not out or out[-1] < first, "blocks out of order")
        out.append(first)
        gaps = c.u8()
        if gaps == 0:
            require(c.u8() == 0 and c.u8() == 0, "a block of one ordinal with a gap")
            continue
        for gap in _gaps(c, gaps, 16):
            out.append(out[-1] + gap)
        require(out[-1] < 1 << 16, "an ordinal behind the end of its chunk")
    c.finish("a long list")
    require(len(out) == count and out[-1] == last, "a long list of another number or end")
    return set(out)


def live_keys(c: Cursor) -> set:
    """The keys of the live names of one dictionary."""
    count = c.uvarint(9)
    if count == 0:
        c.finish("the live names of a dictionary")
        return set()
    out = [c.uvarint(9)]
    while len(out) < count:
        for gap in _gaps(c, min(128, count - len(out)), 63):
            out.append(out[-1] + gap)
    require(out[-1] < 1 << 63, "a key of a name above the limit")
    c.finish("the live names of a dictionary")
    return set(out)
