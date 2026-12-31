"""Revisions of a resource: the tries of record pages, the fragments of a page, names and overflow pages."""

from __future__ import annotations

import pages
from codecs_page import decode
from document import Document
from history import HistoryPage, outside_history
from leaf import JSON_DOCUMENT, Leaf
from pages import Page, Reference, container, require
from store import Store
from wire import Cursor, FormatError

DOCUMENT_INDEX, PATH_SUMMARY_INDEX, NAME_INDEX, DEWEY_INDEX, VECTOR_INDEX, VALUE_INDEX = 1, 4, 7, 8, 9, 15


def overflow_payload(image: bytes) -> bytes:
    """FMT-216."""
    page = Page(image)
    require(page.kind == pages.OVERFLOW, "an overflow reference that names another page")
    c = page.cursor
    n = c.i32()
    if page.flags & 0x01:
        stored = c.i32()
        out = decode(c.u8(), c.take(stored), n)
    else:
        out = c.take(n)
    c.finish("an overflow page")
    return out


class Symbols:
    """A string table (kind 36): [length:i32][number of symbols:u8][their lengths:u8][their bytes]."""

    def __init__(self, raw: bytes):
        c = Cursor(raw)
        require(c.u8() == 36, "a string table of another kind")
        require(c.i32() == c.left(), "a string table of another length")
        lengths = c.take(c.u8())
        require(all(1 <= n <= 8 for n in lengths), "a symbol that is not 1 to 8 bytes long")
        self.symbols = [c.take(n) for n in lengths]
        c.finish("a string table")

    def unpack(self, raw: bytes) -> bytes:
        c, out = Cursor(raw), bytearray()
        require(c.u8() == 1, "a packed string without its mark")
        while c.left():
            code = c.u8()
            if code == 255:
                out += c.take(1)
            else:
                require(code < len(self.symbols), "a code without a symbol")
                out += self.symbols[code]
        return bytes(out)


class Resource:
    def __init__(self, directory: str):
        self.store = Store(directory)
        self.cache = {}
        self.reached = {}
        self.roots = {}
        self.tables = {}

    def page(self, reference: Reference) -> Page:
        return self._page(reference.key, reference.hash)

    def _page(self, key: int, checksum: int | None, crc: int | None = None):
        page = self.cache.get(key)
        if page is None or checksum is not None or crc is not None:
            image = self.store.image(key, checksum, crc)
            if page is None:
                page = Page(image)
                self.cache[key] = page
        self.reached.setdefault(key, page.kind)
        return page

    def root(self, revision: int) -> pages.RevisionRoot | None:
        if revision not in self.roots:
            offset, micros, checksum = self.store.records[revision]
            if offset is None:
                self.roots[revision] = None
            else:
                image = self.store.image(offset, checksum)
                self.reached.setdefault(offset, pages.REVISION_ROOT)
                root = pages.RevisionRoot(Page(image))
                require(root.revision == revision, f"the root of revision {revision} says {root.revision}")
                require(root.micros == micros, f"the root of revision {revision} has another time than its record")
                self.roots[revision] = root
        return self.roots[revision]

    def leaf(self, key: int, checksum: int | None) -> Leaf:
        page = self._page(key, checksum)
        require(page.kind == pages.RECORD, f"the page at {key} is no record page")
        if not hasattr(page, "leaf"):
            page.leaf = Leaf(page)
        return page.leaf

    def fragments(self, reference: Reference) -> list:
        """The fragments of a record page, newest first."""
        head = self.leaf(reference.key, reference.hash)
        out = [head]
        checks = head.page.older or [None] * len(reference.fragments)
        require(len(checks) == len(reference.fragments), "checksums for another number of fragments")
        for (revision, key), checksum in zip(reference.fragments, checks):
            older = self.leaf(key, checksum)
            require(older.revision == revision, f"a fragment of revision {older.revision} in the place of {revision}")
            require((older.key, older.index) == (head.key, head.index), "a fragment of another page")
            out.append(older)
        return out

    def trie(self, reference: Reference | None, levels: int, index: int):
        """(page key, reference) of every record page below a root."""
        if reference is None or reference.key == pages.NO_KEY:
            return
        stack = [(reference, levels, 0)]
        while stack:
            ref, level, prefix = stack.pop()
            if level == 0:
                yield prefix, ref
                continue
            page = self.page(ref)
            require(page.kind == pages.INDIRECT, f"an inner page of kind {page.kind}")
            if not hasattr(page, "refs"):
                page.refs = container(page.cursor)
                page.cursor.finish("an indirect page")
            stack += [(r, level - 1, prefix << 10 | s) for s, r in reversed(page.refs.items())]

    def records(self, reference: Reference | None, levels: int, index: int) -> dict:
        """Node key -> record. A record on an overflow page has its payload in ``record.outside``."""
        out = {}
        for key, ref in self.trie(reference, levels, index):
            out.update(self.record_page(key, ref, index))
        return out

    def record_page(self, key: int, reference: Reference, index: int) -> dict:
        merged = {}
        for leaf in self.fragments(reference):
            require((leaf.key, leaf.index) == (key, index), f"record page {leaf.key} of index {leaf.index} in the "
                                                             f"place of page {key} of index {index}")
            for slot in leaf.slots:
                if slot not in merged:
                    merged[slot] = (leaf.records[slot], leaf.overflow.get(slot), leaf)
            for slot, place in leaf.overflow.items():
                if slot not in merged:
                    merged[slot] = (None, place, leaf)
        return {key << 10 | slot: merged[slot] for slot in sorted(merged)}

    def outside(self, place: tuple) -> bytes:
        key, crc = place
        raw = self.store.image(key, None, crc)
        self.reached.setdefault(key, pages.OVERFLOW)
        return overflow_payload(raw)

    def histories(self, revision: int) -> dict:
        """Node key -> the revisions in which the node was changed, or REMOVED."""
        root, out = self.root(revision), {}
        for key, reference in self.trie(root.refs.get(pages.HISTORY_SLOT), root.history_levels, 3):
            said = {}
            for fragment in self._history_fragments(reference):
                require(fragment.key == key, f"history page {fragment.key} in the place of {key}")
                for slot, what in fragment.runs.items():
                    said.setdefault(slot, what)
                for slot, place in fragment.overflow.items():
                    if slot not in said:
                        said[slot] = outside_history(self.outside(place))
            out.update({key << 10 | s: said[s] for s in sorted(said)})
        return out

    def _history_fragments(self, reference: Reference) -> list:
        def read(key, checksum):
            page = self._page(key, checksum)
            if not hasattr(page, "history"):
                page.history = HistoryPage(page)
            return page.history

        head = read(reference.key, reference.hash)
        checks = head.page.older or [None] * len(reference.fragments)
        require(len(checks) == len(reference.fragments), "checksums for another number of fragments")
        out = [head]
        for (revision, key), checksum in zip(reference.fragments, checks):
            out.append(read(key, checksum))
            require(out[-1].revision == revision, f"a history fragment of revision {out[-1].revision}")
        return out

    def name_page(self, root: pages.RevisionRoot) -> pages.NamePage:
        page = self.page(root.refs[pages.NAME_SLOT])
        if not hasattr(page, "names"):
            page.names = pages.NamePage(page)
        return page.names

    def names(self, root: pages.RevisionRoot) -> dict:
        """Dictionary number -> (name key -> name)."""
        out = {}
        page = self.name_page(root)
        for number, ref in page.refs.items():
            if number >= len(page.levels):
                continue  # The root of a NAME index: its slot is the number of dictionaries plus its own number.
            found = out[number] = {}
            for key, (record, place, _) in self.records(ref, page.levels[number], NAME_INDEX).items():
                raw = record.raw if place is None else self.outside(place)
                if raw is not None and raw[0] == 32:
                    c = Cursor(raw, 1)
                    name_key = c.i32()
                    found[name_key] = pages.text(c)
                    c.finish("a name")
        return out

    def document(self, revision: int) -> str:
        root = self.root(revision)
        require(root is not None, f"revision {revision} was pruned")
        nodes = self.records(root.refs[pages.DOCUMENT_SLOT], root.document_levels, DOCUMENT_INDEX)
        document = Document(nodes, self.names(root), self.outside, self.symbols)
        return document.json() if nodes[0][0].kind == JSON_DOCUMENT else document.xml()

    def symbols(self, leaf: Leaf) -> Symbols:
        """The string table a record page names: a record of the first dictionary of the value page."""
        require(leaf.symbols is not None, "a packed string on a page without a string table")
        if leaf.symbols not in self.tables:
            newest = self.root(self.store.count - 1)
            page = pages.ValuePage(Page(self.page(newest.refs[pages.VALUE_SLOT]).image))
            _, level = page.tries[0]
            key = leaf.symbols
            for k, ref in self.trie(page.refs[0], level, VALUE_INDEX):
                if k == key >> 10:
                    record, place, _ = self.record_page(k, ref, VALUE_INDEX)[key]
                    self.tables[key] = Symbols(record.raw if place is None else self.outside(place))
            require(key in self.tables, f"string table {key} is not there")
        return self.tables[leaf.symbols]
