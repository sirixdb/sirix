"""A record page: which slots it holds, and the fields of each record with everything put back that columns hold."""

from __future__ import annotations

import regions
from codecs_page import decode
from pages import Page
from wire import Cursor, bit_set, bits_lsb, require
from xxh3 import crc32c, xxh3_64

RAW = 0
ELEMENT, ATTRIBUTE, TEXT, INSTRUCTION, COMMENT, XML_DOCUMENT, NAMESPACE = 1, 2, 3, 7, 8, 9, 13
OBJECT, ARRAY, BOOLEAN_VALUE, NUMBER_VALUE, NULL_VALUE, STRING_VALUE, JSON_DOCUMENT = 24, 25, 27, 28, 29, 30, 31
NAMED_BOOLEAN, NAMED_NUMBER, NAMED_STRING, NAMED_NULL, NAMED_OBJECT, NAMED_ARRAY = 48, 49, 50, 51, 52, 53

_UP = "parent right left "
_CHILDREN = "first last "
_REVISIONS = "previous revision "
_NAMED = _UP + "name path " + _REVISIONS
_CONTAINER = _UP + _CHILDREN + "name path " + _REVISIONS + "hash children descendants"
FIELDS = {kind: tuple(names.split()) for kind, names in {
    ELEMENT: _UP + _CHILDREN + "path prefix local uri " + _REVISIONS + "hash children descendants lists",
    ATTRIBUTE: "parent path prefix local uri " + _REVISIONS + "value",
    TEXT: _UP + _REVISIONS + "value",
    INSTRUCTION: _UP + _CHILDREN + "path prefix local uri " + _REVISIONS + "children descendants value",
    COMMENT: _UP + _REVISIONS + "value",
    XML_DOCUMENT: "first last children descendants previous revision hash",
    NAMESPACE: "parent path prefix local uri " + _REVISIONS + "hash",
    OBJECT: _UP + _CHILDREN + _REVISIONS + "hash children descendants",
    ARRAY: _UP + _CHILDREN + "path " + _REVISIONS + "hash children descendants",
    BOOLEAN_VALUE: _UP + _REVISIONS + "value",
    NUMBER_VALUE: _UP + _REVISIONS + "value",
    NULL_VALUE: _UP + _REVISIONS,
    STRING_VALUE: _UP + _REVISIONS + "value",
    JSON_DOCUMENT: "first last children descendants previous revision hash",
    NAMED_BOOLEAN: _NAMED + "value",
    NAMED_NUMBER: _NAMED + "value",
    NAMED_STRING: _NAMED + "value",
    NAMED_NULL: _NAMED,
    NAMED_OBJECT: _CONTAINER,
    NAMED_ARRAY: _CONTAINER,
}.items()}
_KEYS = {"parent", "right", "left", "first", "last", "path"}


class Record:
    """One slot. A decoded kind has ``fields``; any other kind keeps its bytes in ``raw``."""

    __slots__ = ("key", "kind", "fields", "raw", "dewey", "elided")

    def __init__(self, key: int, kind: int):
        self.key = key
        self.kind = kind
        self.fields = {}
        self.raw = None
        self.dewey = None
        self.elided = None


def record_fields(kind: int, key: int, name: str, raw: bytes):
    """The value of one field from its bytes."""
    if name in ("value", "lists"):
        return raw
    c = Cursor(raw)
    if name == "hash":
        v = c.u64()
    elif name == "descendants":
        v = c.uvarint() if raw else None
    elif name in _KEYS:
        v = c.uvarint()
        v = None if v == 0 else key + ((v - 1) >> 1 ^ -((v - 1) & 1))
    else:
        v = c.svarint()
    c.finish(f"the field {name} of a record of kind {kind}")
    return v


def key_column(raw: bytes, keys: list) -> list:
    """One node key for each record.

    Form 0x01: none for all of them. 0x02: one i64 for all of them. 0x04: an i64 for the first and one more for each.
    Form 0x08: a bit for "as the record before", else the step from the key before. The first follows a none, -1.
    Form 0x10: a code for each record. 0 none, 1 a fixed distance, 2 as the record before, 3 a distance of its own.
    With 0x20 the bits or codes are runs: uvarint count, and u8 code and uvarint length of each.
    """
    c = Cursor(raw)
    form = c.u8()
    require(form in (0x01, 0x02, 0x04, 0x08, 0x10, 0x28, 0x30), f"key column form {form:#x}")
    n = c.u16be()
    require(n == len(keys), "a key column of another length")
    if form in (0x01, 0x02, 0x04):
        first = -1 if form == 0x01 else c.i64be()
        c.finish("a key column")
        keys = range(first, first + n) if form == 0x04 else [first] * n
        return [None if key == -1 else key for key in keys]
    usual, bits = (c.svarint(), 2) if form & 0x10 else (0, 1)
    if form & 0x20:
        runs = [(c.u8(), c.uvarint()) for _ in range(c.uvarint())]
        require(sum(k for _, k in runs) == n and all(code >> bits == 0 for code, _ in runs), "the runs of a key column")
        codes = [code for code, k in runs for _ in range(k)]
    else:
        codes = bits_lsb(c.take((bits * n + 7) // 8), n, bits, 0)
    out, last = [], None if form & 0x10 else -1
    for key, code in zip(keys, codes):
        if bits == 1:
            last += 0 if code else c.svarint()
        else:
            last = None if code == 0 else key + usual if code == 1 else last if code == 2 else key + c.svarint()
        out.append(None if last == -1 else last)
    c.finish("a key column")
    return out


def path_column(raw: bytes) -> dict:
    """Slot -> number of the path node."""
    c = Cursor(raw)
    n = c.u8()
    lane = 0
    if n:
        paths = [c.i32() for _ in range(n)]
    else:
        lane = c.u8()  # Bits 0-1: 1, 2 or 4 bytes a number. 2: runs of positions. 3: steps instead of distances to the lowest.
        require(lane & ~0x0F == 0 and lane & 3 != 3, f"form {lane:#x} of the short path column")
        width, n, low = 1 << (lane & 3), c.u8(), c.i32()
        paths = [int.from_bytes(c.take(width), "little") for _ in range(n)]
        if lane & 0x08:
            for i in range(1, n):
                paths[i] = paths[i - 1] + (paths[i] >> 1 ^ -(paths[i] & 1))
        paths = [low + p for p in paths]
        require(min(paths) == low, "a path column with another smallest path")
    count = c.u16()
    bitmap = c.take(128)
    if not lane & 0x04:
        ids = list(c.take(count))
    else:
        ids, v = [], 0
        for _ in range(c.uvarint()):
            step, run = c.svarint(), c.uvarint()
            for _ in range(run):
                v += step
                ids.append(v)
    c.finish("a path column")
    slots = [s for s in range(1024) if bitmap[s >> 3] >> (s & 7) & 1]
    require(len(slots) == count == len(ids), "a path column for another number of slots")
    return {s: paths[i] for s, i in zip(slots, ids)}


class Leaf:
    """A record page (kind 1)."""

    def __init__(self, page: Page):
        c = page.cursor
        self.page = page
        self.key, self.revision, self.index = c.uvarint(), c.i32(), c.u8()
        head = Cursor(c.take(32))
        require((head.i64(), head.i32()) == (self.key, self.revision), "a head with another key or revision")
        populated = head.u16()
        heap_end, heap_used = head.i32(), head.i32()
        require(heap_end == heap_used, "a heap whose two sizes differ")
        require(head.u8() == self.index, "a head with another index type")
        self.flags = head.u8()
        require(self.flags & ~7 == 0, "unknown flags in the head of a record page")
        self.salt = head.take(8)
        bitmap = c.take(128)
        self.slots = [s for s in range(1024) if bitmap[s >> 3] >> (s & 7) & 1]
        require(populated == len(self.slots) == c.i32(), "a record page with another number of slots")
        heap = c.i32()
        templates, flags, more = c.u8(), 0, 0
        if templates:
            flags = c.u8()
            require(flags & 0x40 == 0, "structural flag 0x40")
            if flags & 0x80:
                more = c.u8()
                require(more and more & ~3 == 0, f"extended flags {more:#x}")
        pool = c.i32()
        self.chunks = 0
        self.symbols = None
        if page.flags & 0x01:
            meta, stored = self._chunked(c, heap)
        else:
            length = c.i32()
            codec = c.u8()
            blob = decode(codec, c.take(length))
            meta, stored = blob[:len(blob) - heap], blob[len(blob) - heap:]
        self.regions = regions.region_table(c)
        regions.linkage(self.regions, len(self.slots))
        self.overflow = self._overflow(c)
        self.side = self._side(c) if page.flags & 0x02 else {}
        self._symbols(c)
        c.finish("a record page")
        self.records = {}
        self._decode(Cursor(meta), stored, templates, flags, more, pool)
        self.memory = heap_end

    def _chunked(self, c: Cursor, heap: int) -> tuple:
        self.symbols = c.uvarint() or None
        length = c.i32()
        end = c.i + length
        raw, stored, codec, checksum = c.i32(), c.i32(), c.u8(), c.u64()
        table = [(c.u16(), c.u16(), c.i32(), c.i32(), c.u8(), c.u64()) for _ in range(c.u8())]

        def frame(raw_length, stored_length, codec, checksum):
            data = c.take(stored_length)
            require(checksum == (xxh3_64(data) if data else 0), "the checksum of a chunk")
            if codec == 4:
                require(raw_length == stored_length, "a stored chunk of another length")
                return data
            return decode(codec, data, raw_length)

        meta = frame(raw, stored, codec, checksum)
        out, at = [], 0
        for first, n, raw, stored, codec, checksum in table:
            require(first == at, "a chunk that does not start behind the one before")
            at += n
            out.append(frame(raw, stored, codec, checksum))
        require(at == len(self.slots) and c.i == end, "chunks for another number of records")
        self.chunks = len(table)
        heap_bytes = b"".join(out)
        require(len(heap_bytes) == heap, "chunks of another size")
        return meta, heap_bytes

    def _overflow(self, c: Cursor) -> dict:
        slots = bit_set(c)
        n = c.i32()
        require(n == len(slots), "overflow references for another number of slots")
        if n == 0:
            return {}
        form, width = c.u8(), c.u8()
        require(form in (0, 4) and 1 <= width <= 8, f"overflow references with form {form} and width {width}")
        out = {}
        for s in slots:
            out[s] = (int.from_bytes(c.take(width), "little") * 8, c.u32be() if form == 4 else None)
        return out

    @staticmethod
    def _side(c: Cursor) -> dict:
        """What stays on the page of a record whose bytes are elsewhere: its kind and its DeweyID."""
        slots, out = bit_set(c), {}
        require(c.i32() == len(slots), "remains of another number of slots")
        images = Cursor(c.take(c.i32()))
        for s in slots:
            kind = images.u8()
            out[s] = (kind, images.take(images.i32()))
        images.finish("the remains of the slots")
        return out

    def _symbols(self, c: Cursor) -> None:
        if self.page.flags & 0x01:
            return
        n = c.i32()
        if n == -1:
            self.symbols = c.uvarint()
        else:
            require(n == 0, "a string table inside a record page")

    def _decode(self, c: Cursor, heap: bytes, templates: int, flags: int, more: int, pool: int) -> None:
        n = len(self.slots)
        base = self.key << 10
        directory = [c.u16be() for _ in range(n)]
        kinds, lengths = [d & 63 for d in directory], [d >> 6 for d in directory]
        require(sum(lengths) == len(heap), "a directory for another heap")
        h = Cursor(heap)
        if not templates:
            require(pool == 0, "templates of a page without templates")
            c.finish("the directory")
            for slot, kind, length in zip(self.slots, kinds, lengths):
                self._inline(base + slot, slot, kind, h.take(length))
            return
        end = c.i + pool
        shapes = []
        for _ in range(templates):
            kind = c.u8()
            shapes.append((kind, tuple(c.take(c.u8()))))
        require(c.i == end, "templates of another size")
        chosen = c.take(n)
        zero = c.take((n + 7) // 8) if flags & 0x01 else b""
        keys = [base + s for s in self.slots]

        def column() -> list:
            return key_column(c.take(c.i32be()), keys)

        moved = {}
        if flags & 0x02:
            moved["parent"] = column()
        if more & 0x01:
            moved["right"] = column()
        if more & 0x02:
            moved["left"] = column()
        paths = path_column(c.take(c.i32be())) if flags & 0x04 else {}
        derived = bool(flags & 0x20)
        values = {}
        if flags & 0x08:
            values = self._values(c, kinds, paths) if derived else self._listed_values(c, kinds)
        names = None
        if flags & 0x10:
            if derived:
                wide = c.u8()
                require(wide & ~1 == 0, "unknown flags of the name section")
                if wide:  # Widths other than the shortest. The field is not rebuilt here, so they say nothing.
                    self._exceptions(c, [i for i, k in enumerate(kinds) if NAMED_BOOLEAN <= k <= NAMED_NULL], c.u8)
            else:
                c.take(c.i32be())
            names = regions.name_keys(self.regions[regions.NAME_KEY])
        c.finish("the sections of a record page")
        for i, (slot, kind, length) in enumerate(zip(self.slots, kinds, lengths)):
            start = h.i
            require(h.u8() == kind, "a record whose kind is not that of the directory")
            require(h.u8() == chosen[i], "a record with another template than its page says")
            shape_kind, offsets = shapes[chosen[i]]
            require(shape_kind == kind, "a template of another kind")
            names_of = FIELDS[kind]
            require(len(offsets) == len(names_of), f"{len(offsets)} fields of a record of kind {kind}")
            record = Record(keys[i], kind)
            for f, name in enumerate(names_of):
                width = offsets[f + 1] - offsets[f] if f + 1 < len(offsets) else None
                if name in moved and width:
                    record.fields[name] = moved[name][i]
                elif name == "path" and slot in paths:
                    record.fields[name] = paths[slot]
                elif name == "hash" and zero and zero[i >> 3] >> (i & 7) & 1:
                    record.fields[name] = 0
                elif name == "name" and names and kind <= NAMED_NULL:
                    record.fields[name] = names[slot]
                elif name == "value" and i in values:
                    record.elided = values[i]
                    record.fields[name] = None
                else:
                    raw = h.take(width) if width is not None else self._rest(h, record, start + length)
                    record.fields[name] = record_fields(kind, keys[i], name, raw)
            if record.dewey is None:
                self._rest(h, record, start + length, empty=True)
            self.records[slot] = record

    def _rest(self, h: Cursor, record: Record, end: int, empty: bool = False) -> bytes:
        """The last field, and behind it the DeweyID with its length where the page stores them."""
        raw = h.take(end - h.i)
        if self.flags & 0x01:
            length = int.from_bytes(raw[-2:], "little")
            require(len(raw) >= 2 + length, "a DeweyID longer than its record")
            record.dewey = raw[len(raw) - 2 - length:-2]
            raw = raw[:len(raw) - 2 - length]
        require(not empty or not raw, "bytes behind the last field of a record")
        return raw

    def _inline(self, key: int, slot: int, kind: int, raw: bytes) -> None:
        record = Record(key, kind)
        self.records[slot] = record
        if kind == RAW:
            h = Cursor(raw)
            record.raw = self._rest(h, record, len(raw))
            record.kind = record.raw[0]
            return
        names = FIELDS[kind]
        require(raw[0] == kind, "a record whose kind is not that of the directory")
        offsets = raw[1:1 + len(names)]
        h = Cursor(raw, 1 + len(names))
        body = self._rest(h, record, len(raw))
        for f, name in enumerate(names):
            end = offsets[f + 1] if f + 1 < len(offsets) else len(body)
            record.fields[name] = record_fields(kind, key, name, body[offsets[f]:end])

    def _values(self, c: Cursor, kinds: list, paths: dict) -> dict:
        """Which records left their value to a column, and that value: (entry -> (type, value))."""
        flags = c.u8()
        require(flags & ~15 == 0, f"flags {flags:#x} of the value section")
        candidates = [i for i, k in enumerate(kinds) if k in (NAMED_BOOLEAN, NAMED_NUMBER, NAMED_STRING)]
        if flags & 0x01:
            chosen = candidates
        else:
            n = len(kinds)
            chosen = [i for i, b in enumerate(bits_lsb(c.take((n + 7) // 8), n, 1, 0)) if b]
        types = self._exceptions(c, chosen, c.u8) if flags & 0x02 else {}
        places = self._exceptions(c, chosen, c.svarint) if flags & 0x04 else {}
        if flags & 0x08:
            self._exceptions(c, chosen, c.svarint)
        columns = self._columns()
        names = {}
        if any(not column.by_path for column in columns.values()):
            names = regions.name_keys(self.regions[regions.NAME_KEY])
        out, seen = {}, {}
        for i in chosen:
            kind = kinds[i]
            column = columns[kind]
            place, slot = places.get(i), self.slots[i]
            tag = (paths if column.by_path else names).get(slot)
            if tag in column.tags:  # A record with an exception counts as well.
                start, count = column.tags[tag]
                rank = seen.get((kind, tag), 0)
                seen[kind, tag] = rank + 1
                if place is None and rank < count:
                    place = start + rank
            require(place is not None and 0 <= place < len(column.values), "a record without a value in its column")
            out[i] = (types.get(i), column.values[place])
        return out

    def _listed_values(self, c: Cursor, kinds: list) -> dict:
        """The form that is not derived: slot distance, type, width and place of each value."""
        columns, out, slot = self._columns(), {}, -1
        entries = {s: i for i, s in enumerate(self.slots)}
        for _ in range(c.i32be()):
            slot += c.svarint()
            kind, _ = c.u8(), c.svarint()
            i = entries[slot]
            out[i] = (kind, columns[kinds[i]].values[c.svarint()])
        return out

    def _columns(self) -> dict:
        columns = {}
        for kind, region, read in ((NAMED_NUMBER, regions.NUMBER,
                                    lambda b: regions.numbers(b, self.regions.get(regions.BOUNDS))),
                                   (NAMED_STRING, regions.STRING, regions.strings),
                                   (NAMED_BOOLEAN, regions.BOOLEAN, regions.booleans)):
            if region in self.regions:
                columns[kind] = read(self.regions[region])
        return columns

    @staticmethod
    def _exceptions(c: Cursor, chosen: list, value) -> dict:
        out, at = {}, -1
        count = c.svarint()
        require(count > 0, "an empty list of exceptions")
        for _ in range(count):
            step = c.svarint()
            require(0 < step < len(chosen) - at, "an exception for a record that is not there")
            at += step
            out[chosen[at]] = value()
        return out


def checked_overflow(raw: bytes, checksum: int | None) -> bytes:
    require(checksum is None or crc32c(raw) == checksum, "the checksum of an overflow page")
    return raw
