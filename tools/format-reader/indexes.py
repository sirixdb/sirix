"""The HOT tries of a revision: secondary indexes, projections, aggregates and change logs."""

from __future__ import annotations

import hot
import pages
from pages import Page, Reference, require
from roaring import roaring64
from wire import Cursor
from xxh3 import xxh3_64

CONTAINERS = {
    pages.CAS_SLOT: (pages.CAS, 6), pages.PATH_SLOT: (pages.PATH, 5), pages.PROJECTION_SLOT: (pages.PROJECTION, 10),
    pages.VALID_TIME_SLOT: (pages.VALID_TIME, 11), pages.AGGREGATE_SLOT: (pages.AGGREGATE, 12),
    pages.CHANGE_LOG_SLOT: (pages.CHANGE_LOG, 13),
}


class Indexes:
    """The HOT tries that one revision names."""

    def __init__(self, resource, revision: int):
        self.resource = resource
        self.revision = revision
        self.root = resource.root(revision)

    def tries(self):
        """(index kind, index number, reference of the root page) of every HOT trie."""
        r = self.resource
        for slot, (kind, index_kind) in CONTAINERS.items():
            reference = self.root.refs.get(slot)
            if reference is None or reference.key == pages.NO_KEY:
                continue
            page = r.page(reference)
            require(page.kind == kind, f"slot {slot} of the root names a {pages.KIND_NAMES[page.kind]}")
            if not hasattr(page, "container"):
                page.container = pages.IndexContainer(page)
            for number, ref in page.container.refs.items():
                if ref.key != pages.NO_KEY:
                    yield index_kind, number, ref
        names = r.name_page(self.root)
        for number, ref in names.refs.items():
            if number >= len(names.levels):
                yield 7, number - len(names.levels), ref

    def leaves(self, reference: Reference, index_kind: int):
        """Every leaf below a page in key order, each as its fragments, newest first."""
        stack = [(reference, None)]
        while stack:
            ref, height = stack.pop()
            page = self.resource.page(ref)
            if page.kind == pages.HOT_INNER:
                if not hasattr(page, "inner"):
                    page.inner = hot.Inner(page)
                require(not ref.fragments, "a HOT inner page with older fragments")
                require(height is None or page.inner.height < height, "heights that do not descend")
                stack += [(child, page.inner.height) for child in reversed(page.inner.children)]
                continue
            require(page.kind == pages.HOT_LEAF, f"a {pages.KIND_NAMES[page.kind]} in a HOT trie")
            fragments = [self._leaf(page)]
            checks = page.older or [None] * len(ref.fragments)
            require(len(checks) == len(ref.fragments), "checksums for another number of fragments")
            for (revision, key), checksum in zip(ref.fragments, checks):
                older = self._leaf(self.resource._page(key, checksum))
                require(older.revision == revision, f"a HOT fragment of revision {older.revision}")
                fragments.append(older)
            require(all(f.index_kind == index_kind for f in fragments), "a HOT leaf of another index")
            yield fragments

    @staticmethod
    def _leaf(page: Page) -> hot.Leaf:
        if not hasattr(page, "hot"):
            page.hot = hot.Leaf(page)
        return page.hot

    def entries(self, reference: Reference, index_kind: int):
        """(key, value, side references) of a trie, without removed entries, in key order."""
        last = None
        for fragments in self.leaves(reference, index_kind):
            merged, seen = {}, set()
            for f in fragments:
                for key, value in f.entries:
                    if key not in seen:
                        seen.add(key)
                        if value != f.tombstone:
                            merged[key] = value
                if f.complete:
                    break
            for key in sorted(merged):
                require(last is None or key > last, "keys of a HOT trie out of order")
                last = key
                yield key, merged[key], fragments[0].sides

    def side(self, sides: dict, key: int) -> bytes:
        require(key in sides, f"no side reference {key:#x}")
        return self.resource.outside((sides[key], None))


def signed8(raw: bytes) -> int:
    """An i64 in the order of its bytes: big-endian with the sign turned."""
    require(len(raw) == 8, "a key that is not eight bytes long")
    return int.from_bytes(raw, "big") - (1 << 63)


def blob(value: bytes, side) -> bytes:
    """A PIXB marker and its payload, which follows it or lies on the overflow page that `side` reads."""
    c = Cursor(value)
    require(c.take(4) == b"PIXB" and c.u8() == 0, "no PIXB marker of version 0")
    size, check = c.u32(), c.u64()
    if size >> 31:
        size &= 0x7FFFFFFF
        payload = c.take(c.left())
    else:
        c.finish("a PIXB marker")
        payload = side()
    require(len(payload) == size and xxh3_64(payload) == check, "a projection payload that is not the one written")
    return payload


def postings(entries, side) -> dict:
    """Logical key with its chunk -> node keys. The entries are those of a trie of kind 5, 6, 7 or 11."""
    out = {}
    base = None
    for key, value, sides in entries:
        c = Cursor(value)
        if base is not None and len(key) == len(base) + 4 and key.startswith(base):
            chunk = int.from_bytes(base[-4:], "big")
            require(chunk < 1 << 31 and key[-4] & 0x80, "a posting delta without its mark")
            changed = node_references(value)
            require(len(changed) == 1, "a posting delta of more than one node")
            (out[base].discard if key[-1] & 1 else out[base].add)(chunk << 16 | next(iter(changed)))
            continue
        if value[0] == 0xFD:
            c.u8()
            reference, size, check = c.i64be(), c.u32be(), int.from_bytes(c.take(8), "big")
            c.finish("a posting marker")
            value = side(sides, reference)
            require(len(value) == size and xxh3_64(value) == check, "a posting list that is not the one written")
        base = key
        chunk = int.from_bytes(key[-4:], "big")
        out[key] = {chunk << 16 | v for v in node_references(value)}
    return out


def node_references(value: bytes) -> set:
    """FMT-235: 0, a count and up to 64 values of eight bytes, or ff and a Roaring64Bitmap."""
    c = Cursor(value)
    form = c.u8()
    if form == 0:
        out = {int.from_bytes(c.take(8), "big") for _ in range(c.u8())}
        c.finish("a posting list")
        return out
    require(form == 0xFF, f"posting form {form}")
    out = roaring64(c)
    c.finish("a posting list")
    return out

