"""The envelope of a page, its child references and the pages that hold nothing but references."""

from __future__ import annotations

from roaring import roaring64
from wire import Cursor, FormatError, bit_set, require

RECORD, NAME, UBER, INDIRECT, REVISION_ROOT, PATH_SUMMARY, CAS, OVERFLOW, PATH, DEWEY, HOT_LEAF, HOT_INNER, \
    VECTOR, PROJECTION, VALID_TIME, AGGREGATE, CHANGE_LOG, HISTORY, VALUE = \
    1, 2, 3, 4, 5, 6, 8, 9, 10, 11, 12, 13, 15, 16, 17, 18, 19, 21, 24

KIND_NAMES = {
    RECORD: "record page", PATH_SUMMARY: "path summary", UBER: "uber page", INDIRECT: "indirect page",
    REVISION_ROOT: "revision root", NAME: "name page", CAS: "CAS indexes", OVERFLOW: "overflow page",
    PATH: "path indexes", DEWEY: "Dewey page", HOT_LEAF: "HOT leaf", HOT_INNER: "HOT inner page",
    VECTOR: "vector indexes", PROJECTION: "projection indexes", VALID_TIME: "valid-time indexes",
    AGGREGATE: "aggregate indexes", CHANGE_LOG: "change logs", HISTORY: "node-history page", VALUE: "value page",
}
# Which flags the 1.0 rules assign to a kind; 0x80 belongs to all (FMT-201, FMT-210, FMT-216, FMT-241, FMT-249).
FLAGS = {RECORD: 0x43, HOT_LEAF: 0x41, OVERFLOW: 0x03, HISTORY: 0x4F}
NO_KEY = -15


class Reference:
    """The head of a child, its checksum and the older fragments, newest first: (revision, key)."""

    __slots__ = ("key", "hash", "fragments")

    def __init__(self, key: int, checksum: int | None, fragments: tuple):
        self.key = key
        self.hash = checksum
        self.fragments = fragments

    def __repr__(self) -> str:
        return f"<{self.key} {self.fragments}>"


def reference_block(c: Cursor, n: int) -> list:
    """FMT-228 and FMT-229."""
    if n == 0:
        return []
    base = c.uvarint() * 8
    form = c.u8()
    require(form in (0, 3), f"unknown hash form {form} of a reference block")
    refs, regular, hashes = [], 0, 0
    for _ in range(n):
        a = c.uvarint()
        older, hashed, special = a & 1, a & 2, a & 4
        if not special:
            require(a & ~7 <= base, "a head key below 0")
            key = base - (a & ~7)
            regular = max(regular, key)
        elif a >> 3 == 0:
            key = NO_KEY
        else:
            require(a >> 3 == 1, "an unknown special key")
            key = c.i64()
            require((key < 0 or key % 8 != 0) and key != NO_KEY, "a raw key that needs none")
        checksum = None
        if hashed:
            require(form == 3, "a hash in a block without hashes")
            checksum = int.from_bytes(c.take(8), "big")
            hashes += 1
        fragments = []
        if older:
            nf = c.uvarint()
            require(2 <= nf <= 511, "a fragment count outside 1 to 255")
            raw = nf & 1
            revision, at = c.uvarint(), key
            require(revision < 1 << 32, "a revision above 32 bits")
            for i in range(nf >> 1):
                if i:
                    revision -= c.svarint()
                at = c.i64() if raw else at - 8 * c.svarint()
                require(raw or at >= 0, "a fragment key below 0")
                fragments.append((revision, at))
            require(not raw or key < 0 or key % 8 or any(k < 0 or k % 8 for _, k in fragments), "raw keys without need")
        refs.append(Reference(key, checksum, tuple(fragments)))
    require(base == regular, "a base that is not the largest head key")
    require(form == 0 or hashes, "a hash form without a hash")
    return refs


class Page:
    """What the envelope of every page says; the body begins at the cursor."""

    def __init__(self, image: bytes):
        c = Cursor(image)
        self.image = image
        self.kind = c.u8()
        require(self.kind in KIND_NAMES and self.kind != UBER, f"unknown page kind {self.kind}")
        require(c.u8() == 0, "unsupported page version")
        self.flags = c.u8()
        unknown = self.flags & ~(FLAGS.get(self.kind, 0) | 0x80)
        require(not unknown, f"unknown flags {unknown:#x} of a {KIND_NAMES[self.kind]}")
        self.extensions = {}
        if self.flags & 0x80:
            end = c.uvarint(5)
            end += c.i
            require(end <= c.end, "an extension block behind the page")
            last = -1
            while c.i < end:
                tag, size = c.u8(), c.uvarint(5)
                require(tag > last, "extension tags that do not ascend")
                require(tag < 0x80, f"unknown required extension tag {tag:#x}")
                last = tag
                self.extensions[tag] = c.take(size)
            require(c.i == end, "an extension entry behind its block")
        self.older = []
        if self.flags & 0x40:
            n = c.u8()
            require(n > 0, "an empty list of checksums")
            self.older = [int.from_bytes(c.take(8), "big") for _ in range(n)]
        self.cursor = c


def container(c: Cursor) -> dict:
    """The reference delegate of a container page: the references by slot.

    The three bodies are named by FMT-228 and laid out nowhere (gap G-03): u8 body; 0 = u8 count, block, then a
    u16 slot for each; 1 and 2 = the presence bitmap, then the block.
    """
    body = c.u8()
    if body == 0:
        n = c.u8()
        require(n <= 4, "a four-slot body with more than four references")
        refs = reference_block(c, n)
        slots = [c.u16() for _ in refs]
    else:
        require(body in (1, 2), f"unknown reference body {body}")
        slots = bit_set(c)
        refs = reference_block(c, len(slots))
    require(all(a < b for a, b in zip(slots, slots[1:])), "slots that do not ascend")
    return dict(zip(slots, refs))


def bitmap_container(c: Cursor) -> dict:
    """The form of the revision root and of the value page: the bitmap without a byte in front of it."""
    slots = bit_set(c)
    return dict(zip(slots, reference_block(c, len(slots))))


def text(c: Cursor) -> str:
    n = c.i32()
    require(n >= 0, "a negative text length")
    return c.take(n).decode("utf-8")


def flag(c: Cursor) -> bool:
    x = c.u8()
    require(x in (0, 1), f"a flag byte of {x}")
    return x == 1


# Reference slots of the revision root, by observation (gap G-04): only 1, 11, 12, 13 and 15 stand in the text.
DOCUMENT_SLOT, HISTORY_SLOT, PATH_SUMMARY_SLOT, NAME_SLOT, CAS_SLOT, PATH_SLOT, DEWEY_SLOT = 0, 2, 3, 4, 5, 6, 7
VECTOR_SLOT, PROJECTION_SLOT, VALID_TIME_SLOT, AGGREGATE_SLOT, CHANGE_LOG_SLOT, VALUE_SLOT = 8, 9, 10, 11, 12, 15


class RevisionRoot:
    def __init__(self, page: Page):
        c = page.cursor
        require(page.kind == REVISION_ROOT, "a revision record that names no revision root")
        self.last_revert = None
        if 0x41 in page.extensions:
            raw = page.extensions[0x41]
            require(len(raw) == 4, "a last-revert entry that is not an i32")
            self.last_revert = int.from_bytes(raw, "little")
        self.refs = bitmap_container(c)
        require(not set(self.refs) - ({0, *range(2, 13), 15}), f"unknown reference slots {sorted(self.refs)}")
        self.revision = c.i32()
        self.max_node_key = c.i64()
        self.max_history_key = c.i64()
        self.micros = c.i64()
        self.message = text(c) if flag(c) else None
        self.document_levels = c.u8()
        self.history_levels = c.u8()
        self.user = (text(c), text(c)) if flag(c) else None
        c.finish("the revision root")


class IndexContainer:
    """CAS, path, projection, valid-time, aggregate and change-log containers: HOT roots by index number."""

    def __init__(self, page: Page):
        c = page.cursor
        self.refs = container(c)
        self.allocated = allocator(c)
        c.finish("an index container")


def allocator(c: Cursor) -> dict:
    n = c.i32()
    require(0 <= n <= c.left() // 12, "an allocator map of a wrong length")
    out, last = {}, None
    for _ in range(n):
        index = c.i32()
        require(last is None or index > last, "index numbers that do not ascend")
        last = index
        out[index] = c.i64()
    return out


def _counted(c: Cursor, read) -> list:
    n = c.i32()
    require(0 <= n <= c.left(), "a list of a wrong length")
    return [read() for _ in range(n)]


class PathSummaryPage:
    """Index number -> the trie of its path nodes."""

    def __init__(self, page: Page):
        c = page.cursor
        self.refs = container(c)
        self.max_keys = _counted(c, c.i64)
        self.levels = _counted(c, c.u8)
        require(len(self.levels) == len(self.max_keys), "path summaries with other levels")
        c.finish("the path summary")


def _live(c: Cursor) -> set:
    out = roaring64(c)
    c.finish("the live names of a dictionary")
    return out


class NamePage:
    """Dictionary number -> the trie of its names. ``live`` are the keys of its names that are in use."""

    def __init__(self, page: Page):
        c = page.cursor
        self.refs = container(c)
        self.max_keys = _counted(c, c.i64)
        self.allocated = allocator(c)
        self.levels = _counted(c, c.u8)
        self.live = _counted(c, lambda: _live(Cursor(c.take(c.i32()))))
        c.finish("the name page")


class DeweyPage:
    def __init__(self, page: Page):
        c = page.cursor
        self.refs = container(c)
        self.max_key = c.i64()
        self.level = c.u8()
        c.finish("the Dewey page")


class ValuePage:
    """FMT-274: a dictionary number -> its trie, each with the largest key and the height."""

    def __init__(self, page: Page):
        require(page.kind == VALUE, "a value page of another kind")
        c = page.cursor
        self.refs = bitmap_container(c)
        self.tries = {s: (c.uvarint(), c.u8()) for s in self.refs}
        c.finish("the value page")
