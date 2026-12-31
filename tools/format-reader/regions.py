"""The column regions behind the body of a record page, as far as a record needs them back."""

from __future__ import annotations

from datetime import datetime, timedelta

from codecs_page import LZ77, decode
from wire import Cursor, bits_lsb, require

NUMBER, STRING, NAME_KEY, BOOLEAN, SKETCH, BOUNDS, ORDINAL, DOUBLE = 0, 1, 4, 5, 8, 9, 10, 11
# From this width on a lane holds the values themselves in 64 bits, not their distance from the smallest.
WHOLE_WIDTH = 63


def region_table(c: Cursor) -> dict:
    """[count:i32] and for each region [kind:u8][codec:u8][raw length:i32][stored length:i32, coded only]."""
    out = {}
    for _ in range(c.i32()):
        kind, codec, length = c.u8(), c.u8(), c.i32()
        require(codec in (0, LZ77), f"region codec {codec}")
        require(kind not in out, f"region kind {kind} twice")
        out[kind] = c.take(length) if codec == 0 else decode(codec, c.take(c.i32()), length)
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


def _tag_table(c: Cursor, count: int) -> list:
    n = c.i32()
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
            for tag, k in tags:
                column.add(tag, values[len(column.values):len(column.values) + k])
        else:
            require(c.u8() == 1, "an unknown version of a number lane")
            for tag, count in tags:
                width, n, v = c.u8(), c.uvarint(), c.i64()
                require(n == count, "a number lane of another length")
                column.add(tag, _deltas(c, n, width, v) if encoding == 5 else [v + x for x in _packed(c, n, width)])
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
    """Values are (stored bytes, whether FSST made them)."""
    c = Cursor(raw)
    encoding, column = c.u8(), Column(c.u8() == 1)
    if encoding in (0, 1):
        count, width = c.i32(), c.u8()
        tags = _tag_table(c, count)
        sizes = [c.i32() for _ in tags]
        texts = [_texts(c, n, 4) for n in sizes]
        ids = iter(_packed(c, count, width))
        for (tag, k), values in zip(tags, texts):
            column.add(tag, [values[next(ids)] for _ in range(k)])
        c.finish("a string column")
        return column
    require(encoding == 2, f"string column encoding {encoding}")
    require(c.u8() in (0, 1), "an unknown flag of a string column")
    n, left_out = c.uvarint(), c.uvarint()
    tag, tags = 0, []
    for _ in range(n):
        tag += c.svarint()
        count, form = c.uvarint(), c.uvarint()
        lane = form >> 1 & 3
        time = None
        if lane == 3:
            require(form & 1, "a column of numbers of a dictionary that is not on the page")
            time = (c.u8(), c.svarint(), c.u8())
            require(time[0] in (5, 6), f"form {time[0]} of a column of times")
            require(form >> 3 == count, "a column of times with another count")
        tags.append((tag, count, form, time))
    tag = 0
    for _ in range(left_out):
        tag += c.svarint()
    texts = []
    for _, count, form, time in tags:
        if time:
            texts.append([_time(time[0], time[1] + v) for v in _packed(c, count, time[2])])
        else:
            texts.append(_texts(c, count if form & 1 else form >> 3, 1 << (form >> 1 & 3)))
    coded = [(count, len(values)) for (_, count, form, _), values in zip(tags, texts) if not form & 1]
    width = max([1] + [(n - 1).bit_length() for _, n in coded])
    ids = iter(_packed(c, sum(n for n, _ in coded), width) if coded else ())
    for (tag, count, form, _), values in zip(tags, texts):
        column.add(tag, values if form & 1 else [values[next(ids)] for _ in range(count)])
    c.finish("a string column")
    return column


def _texts(c: Cursor, n: int, size: int) -> list:
    lengths = [int.from_bytes(c.take(size), "little", signed=True) for _ in range(n)]
    return [(c.take(abs(x)), x < 0) for x in lengths]


def _time(form: int, v: int) -> tuple:
    moment = datetime(1970, 1, 1) + (timedelta(days=v) if form == 5 else timedelta(seconds=v))
    return moment.strftime("%Y-%m-%d" if form == 5 else "%Y-%m-%d %H:%M:%S").encode(), False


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
