"""The column regions behind the body of a record page, as far as a record needs them back."""

from __future__ import annotations

import struct

from collections import namedtuple
from datetime import datetime, timedelta

from codecs_page import LZ77, decode
from wire import Cursor, bits_lsb, require

NUMBER, STRING, NAME_KEY, BOOLEAN, SKETCH, BOUNDS, ORDINAL, DOUBLE = 0, 1, 4, 5, 8, 9, 10, 11
KNOWN = (NUMBER, STRING, NAME_KEY, BOOLEAN, SKETCH, BOUNDS, ORDINAL, DOUBLE)
# A text that is a number of a dictionary of the value page, with the length of the text; negative: compressed.
Numbered = namedtuple("Numbered", "dictionary number length")
# From this width on a lane holds the values themselves in 64 bits, not their distance from the smallest.
WHOLE_WIDTH = 57


def region_table(c: Cursor) -> dict:
    """[count:i32] and for each region [kind:u8][codec:u8][raw length:i32][stored length:i32, coded only]."""
    out = {}
    for _ in range(c.i32()):
        kind, codec, length = c.u8(), c.u8(), c.i32()
        require(codec in (0, LZ77), f"region codec {codec}")
        stored = c.take(length if codec == 0 else c.i32())
        if kind not in KNOWN:
            continue  # FMT-257: no record depends on it, or the record page says so in a flag this reader refuses.
        require(kind not in out, f"region kind {kind} twice")
        out[kind] = stored if codec == 0 else decode(codec, stored, length)
    return out


class Column:
    """Values of one kind, tag after tag. ``tags`` maps the number of a path (or a name) to (start, count)."""

    def __init__(self, by_path: bool):
        self.by_path = by_path
        self.tags = {}
        self.values = []

    def add(self, tag: int, values: list) -> None:
        require(tag not in self.tags, f"column tag {tag} twice")
        self.tags[tag] = (len(self.values), len(values))
        self.values += values


def _short_bounds(c: Cursor) -> list:
    """(tag, count, smallest, largest) of each tag, the form that stores no 64-bit field."""
    out, tag = [], 0
    for _ in range(c.uvarint()):
        tag += c.svarint()
        count, low = c.uvarint(), c.svarint()
        out.append((tag, count, low, low + c.uvarint()))
    return out


def _bounds(raw: bytes) -> list:
    """Region kind 9."""
    c = Cursor(raw)
    version, _ = c.u8(), c.u8()
    if version == 2:
        out = _short_bounds(c)
    else:
        require(version == 1, f"version {version} of the bounds")
        page = (c.i64(), c.i64())
        n = c.i32()
        tags, counts = [c.i32() for _ in range(n)], [c.i32() for _ in range(n)]
        out = [(t, k, c.i64(), c.i64()) for t, k in zip(tags, counts)]
        require(not n or page == (min(x[2] for x in out), max(x[3] for x in out)), "bounds of another page")
    c.finish("the bounds of the numbers")
    return out


def _tag_table(c: Cursor, count: int, n: int | None = None) -> list:
    n = c.i32() if n is None else n
    tags, starts, counts = ([c.i32() for _ in range(n)] for _ in range(3))
    at = 0
    for s, k in zip(starts, counts):
        require(s == at, "a column tag that does not start behind the one before")
        at += k
    require(at == count, "column tags with another number of values")
    return list(zip(tags, counts))


def _packed(c: Cursor, count: int, width: int) -> list:
    return bits_lsb(c.take((count * width + 7) // 8), count, width, 0)


def _signed(v: int) -> int:
    return v - (1 << 64) if v >> 63 else v


def numbers(raw: bytes, bounds: bytes | None) -> Column:
    c = Cursor(raw)
    encoding, column = c.u8(), Column(c.u8() == 1)
    if encoding in (6, 7):
        require(encoding == 6 or bounds is not None, "a number column without its bounds")
        for tag, count, low, high in _short_bounds(c) if encoding == 6 else _bounds(bounds):
            width = (high - low).bit_length()
            if width >= WHOLE_WIDTH:
                column.add(tag, [c.i64() for _ in range(count)])
            else:
                column.add(tag, [low + v for v in _packed(c, count, width)])
    elif encoding in (2, 3, 4, 5):
        count, low, high = c.i32(), c.i64(), c.i64()
        base, width = (c.i64(), c.u8()) if encoding < 4 else (0, 0)
        tags = _tag_table(c, count)
        zones = [c.i64() for _ in range(2 * len(tags))]
        if encoding < 4:
            require(encoding == 3 or (base, width) == (0, 64), "a plain column with a base or a width")
            values = [_signed(base + v & (1 << 64) - 1) for v in _packed(c, count, width)]
        else:  # One block for all tags.
            require(c.u8() == 1, "an unknown version of a number lane")
            width, n, base = c.u8(), c.uvarint(), c.i64()
            require(n == count and width <= 64, "a number lane of another length or width")
            values = _deltas(c, n, width, base) if encoding == 5 else [base + x for x in _packed(c, n, width)]
            values = [_signed(v & (1 << 64) - 1) for v in values]
        for tag, k in tags:
            column.add(tag, values[len(column.values):len(column.values) + k])
        for i, (first, n) in enumerate(column.tags.values()):
            part = column.values[first:first + n]
            require((min(part), max(part)) == (zones[i], zones[len(tags) + i]), "bounds of a number tag")
        require((min(column.values), max(column.values)) == (low, high), "bounds of a number column")
    else:
        require(False, f"number column encoding {encoding}")
    c.finish("a number column")
    return column


def _deltas(c: Cursor, n: int, width: int, v: int) -> list:
    """The first value, the first step, and how much each further step differs from the one before."""
    step = c.i64()
    out = [v, v + step][:n]
    for d in _packed(c, max(n - 2, 0), width):
        step += d >> 1 ^ -(d & 1)
        out.append(out[-1] + step)
    return out


def booleans(raw: bytes) -> Column:
    c = Cursor(raw)
    require(c.u8() == 0, "an unknown boolean column")
    column, count = Column(c.u8() == 1), c.i32()
    tags = _tag_table(c, count)
    bits = bits_lsb(c.take((count + 7) // 8), count, 1, 0)
    for tag, k in tags:
        column.add(tag, bits[len(column.values):len(column.values) + k])
    c.finish("a boolean column")
    return column


def strings(raw: bytes) -> Column:
    """Values are (stored bytes, whether FSST made them) or Numbered."""
    c = Cursor(raw)
    encoding, column = c.u8(), Column(c.u8() == 1)
    if encoding in (0, 1):
        count, width = c.i32(), c.u8()
        n = c.i32()
        tags = _tag_table(c, count, n & 0x7FFFFFFF)
        sizes = [c.i32() for _ in tags]
        require(min(sizes, default=0) >= 0, "a string column of numbers whose dictionary it cannot name")
        if n < 0:  # Tags whose values are not here, because one of them is on an overflow page.
            c.take(4 * c.i32())
        texts = [_texts(c, n, 4) for n in sizes]
        ids = iter(_packed(c, count, width))
        for (tag, k), values in zip(tags, texts):
            column.add(tag, [values[next(ids)] for _ in range(k)])
        c.finish("a string column")
        return column
    require(encoding == 2, f"string column encoding {encoding}")
    require(c.u8() in (0, 1), "an unknown flag of a string column")
    n, left_out = c.uvarint(), c.uvarint()
    tag, tags, timed_tags = 0, [], []
    for _ in range(n):
        tag += c.svarint()
        count, form = c.uvarint(), c.uvarint()
        plain, lane, size, more = form & 1, form >> 1 & 3, form >> 3, None
        if lane == 3 and plain:
            more = (c.uvarint(), c.svarint(), c.uvarint())
            require(more[0] & 3 in (1, 2) and more[0] < 8 and more[2] <= 64, f"form {more[0]} of a column of times")
            plain = more[0] >> 2
        elif lane == 3:
            more = (c.uvarint(), c.uvarint(), c.uvarint())
            require(more[0] > 0 and more[1] >= size and more[2] < 3, "a column of numbers without its dictionary")
        tags.append((tag, count, plain, lane, count if plain else size, more))
        timed_tags.append(lane == 3 and form & 1)
    tag = 0
    for _ in range(left_out):
        tag += c.svarint()
    texts = []
    for (_, _, _, lane, n, more), timed in zip(tags, timed_tags):
        if timed:
            texts.append([_time(more[0] & 3, more[1] + v) for v in _packed(c, n, more[2])])
        elif lane == 3:
            numbers_ = _packed(c, n, more[1].bit_length())
            lengths = _lengths(c, n, 1 << more[2])
            texts.append([Numbered(more[0], *v) for v in zip(numbers_, lengths)])
        else:
            texts.append(_texts(c, n, 1 << lane))
    coded = [(count, n) for _, count, plain, _, n, _ in tags if not plain]
    width = max([1] + [(n - 1).bit_length() for _, n in coded if n])
    ids = iter(_packed(c, sum(k for k, _ in coded), width) if coded else ())
    for (tag, count, plain, _, _, _), values in zip(tags, texts):
        column.add(tag, values if plain else [values[next(ids)] for _ in range(count)])
    c.finish("a string column")
    return column


def _lengths(c: Cursor, n: int, size: int) -> list:
    return [int.from_bytes(c.take(size), "little", signed=True) for _ in range(n)]


def _texts(c: Cursor, n: int, size: int) -> list:
    return [(c.take(abs(x)), x < 0) for x in _lengths(c, n, size)]


def _time(form: int, v: int) -> tuple:
    moment = datetime(1970, 1, 1) + (timedelta(days=v) if form == 1 else timedelta(seconds=v))
    return moment.isoformat(" ")[:10 if form == 1 else 19].encode(), False


def name_keys(raw: bytes) -> dict:
    """Region kind 4: slot -> name key."""
    c = Cursor(raw)
    names = [c.i32() for _ in range(c.u8())]
    count = c.u16()
    bitmap = c.take(128)
    ids = c.take(count)
    c.finish("the name keys")
    slots = [s for s in range(1024) if bitmap[s >> 3] >> (s & 7) & 1]
    require(len(slots) == count, "name keys for another number of slots")
    return {s: names[i] for s, i in zip(slots, ids)}


def real_numbers(raw: bytes) -> Column:
    """Region kind 11: the numbers that are no 64-bit integers, a second copy of what the records hold."""
    c = Cursor(raw)
    require(c.u8() == 1, "an unknown version of the column of doubles")
    column, total = Column(c.u8() == 1), c.i32()
    n = c.i32()
    tags, starts, counts = ([c.i32() for _ in range(n)] for _ in range(3))
    column.bounds = [struct.unpack("<2d", c.take(8) + c.b[c.i + 8 * n - 8:c.i + 8 * n]) for _ in range(n)]
    c.take(8 * n)
    blocks, places = [c.i32() for _ in range(n)], [c.i32() for _ in range(n)]
    require(sum(counts) == total, "a column of doubles with another count")
    for tag, start, count, block in zip(tags, starts, counts, blocks):
        require(start == len(column.values) and block == c.i, "a block of doubles in another place")
        encoding = c.u8()
        if encoding == 0:
            values = list(struct.unpack(f"<{count}d", c.take(8 * count)))
        elif encoding in (1, 3):
            up, down, base, width, exceptions = c.u8(), c.u8(), c.i64(), c.u8(), c.u16()
            require(encoding == 1 or down == exceptions == 0, "exceptions of exact decimals")
            values = [_signed(base + v & (1 << 64) - 1) for v in _packed(c, count, width)]
            values = [v / 10 ** up if encoding == 3 else v * 10.0 ** down / 10.0 ** up for v in values]
            at = [c.u16() for _ in range(exceptions)]
            for i in at:
                values[i] = struct.unpack("<d", c.take(8))[0]
        else:
            require(encoding == 2, f"encoding {encoding} of doubles")
            right, words, code, exceptions = c.u8(), c.u8(), c.u8(), c.u16()
            left = [c.i64() & (1 << 64) - 1 for _ in range(words)]
            codes, rights = _packed(c, count, code), _packed(c, count, right)
            lefts = [left[k] if k < words else 0 for k in codes]
            at = [c.u16() for _ in range(exceptions)]
            for i in at:
                lefts[i] = c.u16()
            values = [struct.unpack("<d", (a << right | b).to_bytes(8, "little"))[0] for a, b in zip(lefts, rights)]
        column.add(tag, values)
    for count, place in zip(counts, places):
        if place != -1:
            require(place == c.i, "the places of doubles in another place")
            order = [c.u16() for _ in range(count)]
            require(order == sorted(set(order)), "places of doubles that do not ascend")
    c.finish("the column of doubles")
    return column


def linkage(regions: dict, slots: int) -> None:
    """The regions that only repeat what the records say: 8 a Bloom filter, 10 the record of each field, 11."""
    if 8 in regions:
        c = Cursor(regions[8])
        require(c.u8() == 1 and 0 < c.u8() <= 32 and c.i32() >= 0, "the head of a Bloom filter")
        size = c.i32()
        require(size % 8 == 0, "a Bloom filter that ends inside a byte")
        c.take(size // 8)
        c.finish("a Bloom filter")
    if 10 in regions:
        c = Cursor(regions[10])
        require(c.u8() == 1, "an unknown version of the record numbers")
        count, skipped, records, width = c.u16(), c.u16(), c.u16(), c.u8()
        require(skipped <= count <= slots and width == max(records - 1, 0).bit_length(), "the head of the record numbers")
        numbers_ = _packed(c, count - skipped, width) if width else [0] * (count - skipped)
        require(list(dict.fromkeys(numbers_)) == list(range(records)), "record numbers that do not start in order")
        c.finish("the record numbers")
    if 11 in regions:
        real_numbers(regions[11])
