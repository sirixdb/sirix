"""The slots of a projection index: metadata, row groups, segments, fences and the structures derived from them."""

from __future__ import annotations

import struct

from indexes import Indexes, blob, signed8
from wire import Cursor, bits_lsb, require
from xxh3 import xxh3_64

LONG, BOOLEAN, STRING_DICT, DOUBLE, STRING_SET, STRING_GLOBAL, TIMESTAMP, DATE, STRING_SEGMENT = range(9)
KEYS, BODY, DICT, SET_COUNTS, STRING_BLOOM, DICT_HASHES = range(6)
MAX_COLUMNS = 13_105
HASH_BASE = 4 * MAX_COLUMNS + 8
COLUMN_MAJOR = 1 << 41
FENCES = 1 << 42
BLOOM_BLOCKS = 1 << 43
SUMMARIES = 1 << 44
BLOOM_TAILS = SUMMARIES + BLOOM_BLOCKS
FLAGS = 1 << 45
SORTED = 1 << 46
PROOFS = SORTED + (4 << 32)
TAILS = SORTED + FLAGS
ORDER = 1 << 50


def packed(c: Cursor, n: int, width: int) -> list:
    return bits_lsb(c.take((n * width + 7) // 8), n, width)


def string(c: Cursor) -> str:
    return c.take(c.i32()).decode("utf-8")


def _signed(v: int) -> int:
    v &= (1 << 64) - 1
    return v - (1 << 64) if v >> 63 else v


def integers(c: Cursor, n: int) -> list:
    """FMT-240."""
    base, selector = c.i64(), c.u8()
    if selector <= 56 or selector == 64:
        return [_signed(base + v) for v in packed(c, n, selector)]
    if selector == 66:
        divisor, width = c.i64(), c.u8()
        require(n >= 64 and divisor >= 2 and 1 <= width <= 28, "a common divisor out of its limits")
        return [_signed(base + divisor * v) for v in packed(c, n, width)]
    require(selector == 67, f"unknown integer lane {selector}")
    count = c.u8() + 1
    entries = [base] + [c.i64() for _ in range(count - 1)]
    require(n >= 4 * count >= 8 and entries == sorted(set(entries)), "the entries of an integer lane")
    codes = packed(c, n, (count - 1).bit_length())
    require(max(codes) < count, "a code without an entry")
    return [entries[v] for v in codes]


def frame_of_reference(c: Cursor, n: int) -> list:
    base, width = c.i64(), c.u8()
    require(width <= 56 or width == 64, f"a width of {width} bits")
    return [_signed(base + v) for v in packed(c, n, width)]


def doubles(c: Cursor, n: int) -> list:
    """The numbers of a double column; the stored form orders their bits like signed numbers."""
    if c.b[c.i + 8] != 65:
        return [turn(v) for v in frame_of_reference(c, n)]
    base, _, e, f, exceptions = c.i64(), c.u8(), c.u8(), c.u8(), c.i32()
    require(base == 0 and f <= e <= 18 and 0 <= exceptions <= n, "the head of a decimal lane")
    out = [d * 10.0 ** f / 10.0 ** e for d in frame_of_reference(c, n)]
    for _ in range(exceptions):
        row, bits = c.i32(), c.i64()
        require(0 <= row < n, "an exception outside of its lane")
        out[row] = turn(bits)
    return out


def turn(v: int) -> float:
    v = (v ^ ((v >> 63) & 0x7FFFFFFFFFFFFFFF)) & (1 << 64) - 1
    return struct.unpack("<d", v.to_bytes(8, "little"))[0]


class Segment:
    def __init__(self, raw: bytes, column: int, kind: int, rows: int, segment_kind: int):
        c = Cursor(raw)
        require(c.take(4) == b"PIXS" and c.u8() == 0, "no segment of version 0")
        require(c.u8() == segment_kind, "a segment of another kind")
        self.column, self.kind, self.rows = column, kind, rows
        [self._keys, self._body, self._dictionary, self._counts, self._bloom, self._hashes][segment_kind](c)
        c.finish(f"a segment of kind {segment_kind}")

    def _keys(self, c: Cursor) -> None:
        n = self.rows
        self.first, self.last = c.i64(), c.i64()
        self.keys, self.exceptions, self.labels = [], [], []
        if not n:
            c.take(c.left())
            return
        mode, base, width = c.u8(), c.i64(), c.u8()
        require(mode in (0, 1), f"unknown key mode {mode}")
        if mode == 0:
            self.keys = [base]
            for d in packed(c, n - 1, width):
                self.keys.append(self.keys[-1] + d)
        else:
            self.keys = [base + d for d in packed(c, n, width)]
        dense = c.u8()
        require(dense in (0, 1), "unknown order exceptions")
        self.exceptions = bits_lsb(c.take(8 * ((n + 63) // 64)), n, 1) if dense else [0] * n
        self.labels = labels(c, n)
        require(all(a < b for a, b in zip(self.labels, self.labels[1:])), "order labels that do not ascend")

    def _presence(self, c: Cursor, n: int) -> list:
        mark = c.u8()
        require(mark <= 2, f"unknown presence {mark}")
        return bits_lsb(c.take(8 * ((n + 63) // 64)), n, 1) if mark == 2 else [1 - mark] * n

    def _body(self, c: Cursor) -> None:
        n = self.rows
        self.flags = c.u8()
        require(self.flags <= 7, "unknown flags of a column")
        self.min, self.max = (1 << 63) - 1, -(1 << 63)
        self.present, self.cells = [], []
        if not n:
            return
        self.min, self.max = c.i64(), c.i64()
        self.present = self._presence(c, n)
        if self.kind == BOOLEAN:
            self.cells = bits_lsb(c.take(8 * ((n + 63) // 64)), n, 1)
        elif self.kind == STRING_DICT:
            self.cells = packed(c, n, c.u8())
        elif self.kind == STRING_SET:
            counts = packed(c, n, c.u8())
            ids = iter(packed(c, sum(counts), c.u8()))
            self.cells = [[next(ids) for _ in range(k)] for k in counts]
        elif self.kind == DOUBLE:
            self.cells = doubles(c, n)
        else:
            self.cells = integers(c, n)

    def _dictionary(self, c: Cursor) -> None:
        mode = c.u8()
        require(mode <= 3, f"unknown dictionary mode {mode}")
        if mode & 1:
            table = c.take(c.i32())
            require(table, "a string table that is empty")
            t = Cursor(table)
            sizes = t.take(t.u8())
            symbols = [t.take(s) for s in sizes]
            t.finish("a string table")
            self.values = [_unpack(c.take(c.i32()), symbols) for _ in range(c.i32())]
        else:
            sizes = [c.i32() for _ in range(c.i32())]
            self.values = [c.take(s) for s in sizes]
        self.counts = packed(c, len(self.values), c.u8()) if mode & 2 else None

    def _counts(self, c: Cursor) -> None:
        self.counts = [(c.take(c.u16()), c.u16()) for _ in range(c.u16())]

    def _bloom(self, c: Cursor) -> None:
        bits = c.i32()
        require(512 <= bits <= 16384 and bits & bits - 1 == 0, "a Bloom filter of another size")
        self.words = [c.u64() for _ in range(bits // 64)]

    def _hashes(self, c: Cursor) -> None:
        self.hashes = [c.u64() for _ in range(c.i32())]


def _unpack(raw: bytes, symbols: list) -> bytes:
    c, out = Cursor(raw), bytearray()
    mark = c.u8() if raw else 1
    require(mark in (0, 1), "a packed text without its mark")
    if mark == 0:
        return c.take(c.left())
    while c.left():
        code = c.u8()
        out += c.take(1) if code == 255 else symbols[code]
    return bytes(out)


def fnv1a(raw: bytes) -> int:
    h = 0xCBF29CE484222325
    for x in raw:
        h = (h ^ x) * 0x100000001B3 & (1 << 64) - 1
    return h


def labels(c: Cursor, n: int) -> list:
    form = c.i32()
    if form >= 0:
        ends = [c.i32() for _ in range(n + 1)]
        require(ends[0] == 0 and ends[-1] == form and ends == sorted(ends), "order labels out of order")
        raw = c.take(form)
        return [raw[a:b] for a, b in zip(ends, ends[1:])]
    if form == -1:
        # Labels at equal steps: [tail:u8][width:u8][smallest step:i64][steps] and whole labels at some rows,
        # [count:i32][width:u8][rows but the first][width:u8][lengths][bytes]. A step adds to the last `tail` bytes.
        tail, width, base, anchors = c.u8(), c.u8(), c.i64(), c.i32()
        require(1 <= anchors <= n and tail <= 8, "the head of the order labels")
        rows = [0, *packed(c, anchors - 1, c.u8())]
        sizes = packed(c, anchors, c.u8())
        whole = dict(zip(rows, [c.take(s) for s in sizes]))
        require(rows == sorted(set(rows)) and rows[-1] < n, "whole labels out of order")
        steps = iter(packed(c, n - anchors, width))
        out = []
        for row in range(n):
            if row in whole:
                out.append(whole[row])
            else:
                last = out[-1]
                size = len(last) - tail
                value = int.from_bytes(last[size:], "big") + base + next(steps)
                out.append(last[:size] + value.to_bytes(tail, "big"))
        return out
    require(form == -2, f"unknown order labels {form}")
    # Bytes shared with the label before: [length of all labels:i32][width:u8][width:u8][shortest rest:i32]
    # [shared lengths][lengths of the rests][rests].
    total, shared_width, rest_width, shortest = c.i32(), c.u8(), c.u8(), c.i32()
    shared = packed(c, n, shared_width)
    rests = [shortest + v for v in packed(c, n, rest_width)]
    out, last = [], b""
    for common, rest in zip(shared, rests):
        require(common <= len(last), "a label that shares more than there is")
        last = last[:common] + c.take(rest)
        out.append(last)
    require(sum(map(len, out)) == total, "order labels of another length")
    return out


class Projection:
    """All slots of one projection in one revision."""

    def __init__(self, indexes: Indexes, reference):
        self.indexes = indexes
        self.slots = {}
        self.tail_keys = []
        for key, value, sides in indexes.entries(reference, 10):
            self.slots[signed8(key)] = (value, sides)

    def side(self, slot: int) -> bytes:
        return self.indexes.side(self.slots[slot][1], slot << 16)

    def blob(self, slot: int) -> bytes:
        return blob(self.slots[slot][0], lambda: self.side(slot))

    def segment(self, slot: int) -> bytes:
        value = self.slots[slot][0]
        if value[0] == 1:
            require(len(value) == 1, "a reference to a segment with bytes behind it")
            return self.side(slot)
        require(value[0] == 0, f"unknown form {value[0]} of a segment")
        return value[1:]

    def metadata(self):
        c = Cursor(self.blob(0))
        require(c.u32() == 0x4D585049, "no metadata of a projection")
        self.version, flags = c.u8(), c.u8()
        require(self.version <= 1 and flags < 16, "metadata of another version")
        self.stale, self.reason = flags & 1, flags >> 1
        self.live, self.build = c.i32(), c.i32()
        self.path = string(c)
        self.columns = [(string(c), string(c), c.u8()) for _ in range(c.i32())]
        self.summaries = [(c.u16(), c.u16()) for _ in range(c.u16())]
        self.dictionaries = {}
        for _ in range(c.u16()):
            column = c.u16()
            self.dictionaries[column] = c.i64()
        self.anchors = {}
        if c.left():
            for _ in range(c.i32()):
                key = (c.i64(), c.u16())
                self.anchors[key] = (c.i64(), c.i32())
        c.finish("the metadata of a projection")

    def groups(self) -> list:
        if self.version == 0:
            return sorted(s >> 16 for s in self.slots if 0 < s < 1 << 40 and s & 0xFFFF == 0)
        return sorted(s - COLUMN_MAJOR for s in self.slots if COLUMN_MAJOR < s < COLUMN_MAJOR + (1 << 25))

    def slot(self, group: int, kind: int) -> int:
        return group << 16 | kind if self.version == 0 else COLUMN_MAJOR | kind << 25 | group

    def descriptor(self, raw: bytes):
        c = Cursor(raw)
        require(c.take(4) == b"PIXD" and c.u8() <= 1, "no descriptor of a row group")
        rows, columns = c.i32(), c.u16()
        first, last = c.i64(), c.i64()
        kinds = list(c.take(columns))
        entries = [(c.u16(), c.i32(), c.u64(), c.u8(), c.i64(), c.i64()) for _ in range(c.u16())]
        c.finish("a descriptor")
        require(all(a[0] < b[0] for a, b in zip(entries, entries[1:])), "segments out of order")
        return rows, first, last, kinds, entries

    def group(self, group: int) -> tuple:
        """(row count, column kinds, segments by id) of a row group as the segments say it."""
        rows, first, last, kinds, entries = self.descriptor(self.blob(self.slot(group, 0)))
        require(kinds == [k for _, _, k in self.columns], "a row group of other columns")
        tail = self.slots.get(TAILS + (group << 16))
        if tail:
            c = Cursor(self.blob(TAILS + (group << 16)))
            require(c.take(4) == b"PIXH" and c.u8() == 1, "no head of an open tail")
            rows, first, last, kinds, entries = self.descriptor(c.take(c.i32()))
            blobs, more = c.i32(), c.i32()
            c.finish("the head of an open tail")
            self.tail_keys = [k for i in range(blobs) for k in self.rows(TAILS + (group << 16) + i + 1, kinds)]
            require(len(self.tail_keys) == more, "an open tail of another length")
        out = {}
        for number, size, check, flags, low, high in entries:
            raw = self.segment(self.slot(group, number + 1))
            require(len(raw) == size and xxh3_64(raw) == check, f"segment {number} is not the one that was written")
            if number == 0:
                s = Segment(raw, -1, -1, rows, KEYS)
                require(rows == 0 or (s.first, s.last) == (first, last), "other first and last keys than the segment")
            elif number >= HASH_BASE:
                s = Segment(raw, number - HASH_BASE, kinds[number - HASH_BASE], rows, DICT_HASHES)
            else:
                column = (number - 1) // 4
                s = Segment(raw, column, kinds[column], rows, (number - 1) % 4 + 1)
                if (number - 1) % 4 == 0:
                    require((s.flags, s.min, s.max) == (flags, low, high), "other bounds than the segment has")
            out[number] = s
        for column, kind in enumerate(kinds):
            if kind == STRING_DICT and rows:
                values = out[4 * column + 2].values
                require(out[HASH_BASE + column].hashes == [fnv1a(v) for v in values], "hashes of other values")
        return rows, kinds, out

    def rows(self, slot: int, kinds: list) -> list:
        """The record keys of one blob of an open tail."""
        c = Cursor(self.blob(slot))
        require(c.take(4) == b"PIXT" and c.u8() == 1, "no rows of an open tail")
        n = c.i32()
        require(c.u16() == len(kinds) and list(c.take(len(kinds))) == kinds, "tail rows of other columns")
        out = []
        for _ in range(n):
            out.append(c.i64())
            require(c.u8() <= 1, "order flags of a tail row")
            c.take(c.u16())
            for kind in kinds:
                flags = c.u8()
                require(flags < 16, "flags of a tail cell")
                if kind == BOOLEAN:
                    c.u8()
                elif kind == STRING_DICT:
                    c.take(c.i32())
                elif kind == STRING_SET:
                    for _ in range(c.i32()):
                        c.take(c.i32())
                else:
                    c.i64()
        c.finish("the rows of an open tail")
        return out

    def derived(self):
        """Reads every slot that is neither metadata nor a row group. Returns how many there are of each family."""
        seen = {}
        self.families = {}
        for slot in self.slots:
            family = self.family(slot)
            if family:
                read = getattr(self, "_" + family)
                self.families.setdefault(family, {})[slot] = read(slot)
                seen[family] = seen.get(family, 0) + 1
        return seen

    def family(self, slot: int) -> str | None:
        if slot < 0:
            return "locator"
        if 16 <= slot < 1 << 16:
            return "bloom_manifest"
        if slot < FENCES:
            require(slot == 0 or slot >= 1 << 16, f"unknown slot {slot}")
            return None
        for start, name in ((ORDER, "order"), (TAILS, None), (SORTED + (6 << 32), "separator"),
                            (SORTED + (5 << 32), "extrema"), (PROOFS, "proof"), (SORTED + (3 << 32), "bounds"),
                            (SORTED + (2 << 32), "group_summary"), (SORTED + (1 << 32), "directory"),
                            (SORTED, "sorted_leaf"), (FLAGS, "flag_summary"), (BLOOM_TAILS, "bloom_tail"),
                            (SUMMARIES, "value_summary"), (BLOOM_BLOCKS, "bloom_block"), (FENCES, "fence")):
            if slot >= start:
                return name
        return None

    def _locator(self, slot: int):
        c = Cursor(self.slots[slot][0])
        require(c.u8() == 0, "a locator of another version")
        out = c.i32()
        c.finish("a locator")
        return out

    def _order(self, slot: int):
        value = self.slots[slot][0]
        require(value[0] == 1 and len(value) <= 1 + (1 << 14), "an order label without its mark")
        return value[1:]

    def _bloom_manifest(self, slot: int):
        c = Cursor(self.blob(slot))
        require(c.u32() == 0x464D4250 and c.u8() == 1, "no manifest of Bloom filters")
        out = c.i32(), c.i32(), c.i32(), c.i32()
        c.finish("a manifest of Bloom filters")
        require(out[2] == 256 and out[3] == (out[1] + 255) // 256, "a manifest with another number of chunks")
        return out

    def _bloom_block(self, slot: int):
        c = Cursor(self.blob(slot))
        require(c.u32() == 0x50424C4D and c.u8() == 0 and c.i32() == 256, "no block of Bloom filters")
        ends = [c.i32() for _ in range(257)]
        raw = c.take(c.left())
        require(ends[0] == 0 and ends == sorted(ends) and ends[-1] == len(raw), "a block of another length")
        return [Segment(raw[a:b], 0, STRING_DICT, 0, STRING_BLOOM) for a, b in zip(ends, ends[1:]) if b > a]

    def _bloom_tail(self, slot: int):
        return Segment(self.blob(slot), 0, STRING_DICT, 0, STRING_BLOOM)

    def _value_summary(self, slot: int):
        c = Cursor(self.blob(slot))
        require(c.u32() == 0x43534950, "no summary of values")
        missing = c.u8()
        require(missing <= 1, "a summary of another version")
        out = []
        for _ in range(c.u16()):
            size = c.u16()
            out.append((None if size == 0xFFFF else c.take(size), c.i64()))
        c.finish("a summary of values")
        require(any(v is None for v, _ in out) == bool(missing), "a summary whose version says something else")
        return out

    def _flag_summary(self, slot: int):
        c = Cursor(self.blob(slot))
        if slot == FLAGS + (1 << 20):
            require(c.u32() == 0x53464950 and c.u8() == 1, "no head of the flag summaries")
            out = c.u8(), c.u8(), c.u8(), c.i32(), c.i32(), c.i32()
            c.finish("the head of the flag summaries")
            require(out[0] == len(self.columns) and out[1:3] == (32, 0), "flag summaries of other columns")
            return out
        raw = c.take(c.left())
        require(len(raw) % (len(self.columns) + 1) == 0, "a flag summary of another length")
        return raw

    def _proof(self, slot: int):
        c = Cursor(self.blob(slot))
        require(c.u32() == 0x31504E50 and c.i32() == 6, "no numeric proof")
        if slot == PROOFS + (1 << 32) - 1:
            require(c.i32() == len(self.columns), "proofs of other columns")
            c.finish("the head of the numeric proofs")
            return None
        column, chunk = c.i32(), c.i32()
        require(slot == PROOFS + (column << 18) + chunk, "a proof in the place of another")
        proven = c.u64()
        out = []
        for i in range(64):
            entry = c.u64(), c.i64(), c.i64(), c.i32(), c.i32()
            require(proven >> i & 1 or entry == (0, 0, 0, 0, 0), "an entry that is not proven and not zero")
            if proven >> i & 1:
                out.append((chunk * 64 + i + 1, column, entry))
        c.finish("a numeric proof")
        return out

    def _fence(self, slot: int):
        c = Cursor(self.blob(slot))
        if slot == FENCES + (1 << 20):
            require(c.u32() == 0x4F464950 and c.u8() == 1 and c.take(3) == bytes(3), "no head of the fences")
            out = [c.i32() for _ in range(6)], [c.i32() for _ in range(25)]
            c.finish("the head of the fences")
            return out
        out = []
        while c.left():
            first, last, following, before, owner = c.i64(), c.i64(), c.i32(), c.i32(), c.i32()
            skip = [c.i32() for _ in range(25)]
            upper, free = c.i64(), c.i32()
            require(c.i32() == 0, "spare bytes of a fence that are not zero")
            out.append((first, last, following, before, owner, skip, upper, free, [c.i32() for _ in range(25)]))
        require(len(out) <= 32, "a chunk of more than 32 fences")
        return out

    def _sorted_leaf(self, slot: int):
        return sorted_rows(self.blob(slot))

    _group_summary = _separator = _sorted_leaf

    def _directory(self, slot: int):
        c = Cursor(self.blob(slot))
        if slot != SORTED + (1 << 32):
            return sorted_rows(self.blob(slot))
        require(c.u32() == 0x31445350 and c.u8() == 6, "no head of a sorted view")
        out = c.u8(), c.i32(), c.i32(), c.i32(), c.i32(), c.i64(), c.i64(), c.take(c.u8())
        c.finish("the head of a sorted view")
        return out

    def _bounds(self, slot: int):
        c = Cursor(self.blob(slot))
        require(c.u32() == 0x31425350 and c.u8() == 2 and c.u8() == 4 and c.u16() == 0, "no bounds of a sorted view")
        flags = c.u64()
        require(flags >> 32 == 0 and flags >> 16 & ~flags & 0xFFFF == 0, "flags of the bounds")
        out = flags, [(c.i64(), c.i64()) for _ in range(16)]
        c.finish("the bounds of a sorted view")
        return out

    def _extrema(self, slot: int):
        if slot != SORTED + (5 << 32):
            return sorted_rows(self.blob(slot))
        c = Cursor(self.blob(slot))
        require(c.u32() == 0x414D5347, "no head of the group extrema")
        out = c.i32(), c.i32(), c.i32(), c.i64()
        c.finish("the head of the group extrema")
        return out


def sorted_rows(raw: bytes) -> list:
    """PSL1: (key, payload) of a chunk of a sorted view, of a directory node or of a summary."""
    c = Cursor(raw)
    require(c.u32() == 0x314C5350, "no sorted rows")
    scheme, n = c.u8(), c.u16()
    require(1 <= n <= 256, "a chunk of too many rows")
    if scheme == 1:
        prefix = c.take(c.u16())
        ends = [c.i32() for _ in range(n + 1)]
        require(ends[0] == c.i and ends[-1] == len(raw), "sorted rows of another length")
        out = []
        for end in ends[1:]:
            size, payload = c.u16(), c.u16()
            out.append((prefix + c.take(size), c.take(payload)))
            require(c.i == end, "a sorted row of another length")
    else:
        require(scheme == 2, f"unknown sorted rows {scheme}")
        entries, words, value_width, record_width = c.u16(), c.u8(), c.u8(), c.u8()
        require(words <= 4 and value_width <= 8 and record_width <= 8, "the head of sorted columns")
        low, high, record = c.i64(), c.i64(), c.u64()
        columns = [(c.u8(), c.u64()) for _ in range(words)]
        ends = [c.u16() for _ in range(entries + 1)]
        raw_entries = c.take(ends[-1])
        names = [raw_entries[a:b] for a, b in zip(ends, ends[1:])]
        ids = list(c.take(n)) if entries > 1 else [0] * n

        def lane(width):
            return [int.from_bytes(c.take(width), "little") for _ in range(n)]

        values, records = [low + v for v in lane(value_width)], [record + v for v in lane(record_width)]
        payloads = [[(base + v) & (1 << 64) - 1 for v in lane(width)] for width, base in columns]
        require((min(values), max(values)) == (low, high), "other extremes than a sorted chunk says")
        out = [(names[i] + b"\1" + (v + (1 << 63)).to_bytes(8, "big") + r.to_bytes(8, "big"),
                b"".join(p[k].to_bytes(8, "little") for p in payloads))
               for k, (i, v, r) in enumerate(zip(ids, values, records))]
        c.finish("sorted columns")
    require(all(a[0] < b[0] for a, b in zip(out, out[1:])), "sorted rows out of order")
    return out
