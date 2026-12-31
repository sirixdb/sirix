"""What each byte of the two files of a resource is, and which pages no revision names."""

from __future__ import annotations

import pages
from aggregates import Aggregate
from changelog import ChangeLog
from history import outside_history
from indexes import Indexes, postings
from pages import Page
from projections import Projection
from store import DATA_START, RING, SLOT
from tree import (DEWEY_INDEX, DOCUMENT_INDEX, NAME_INDEX, PATH_SUMMARY_INDEX, VALUE_INDEX, VECTOR_INDEX, Resource)
from wire import require


class Account:
    """Reads everything that a resource names. ``pages`` counts the frames, ``unread`` lists those nothing names."""

    def __init__(self, resource: Resource, lanes: list = ()):
        self.resource = resource
        self.lanes = list(lanes)
        self.spare = {}
        self.items = {}
        for revision in range(resource.store.count):
            if resource.root(revision) is not None:
                self._revision(revision)
        self._data()
        self._revisions()

    def _count(self, name: str, n: int) -> None:
        self.items[name] = self.items.get(name, 0) + n

    def _records(self, reference, level: int, index: int) -> None:
        for _, (_, place, _) in self.resource.records(reference, level, index).items():
            if place:
                self.resource.outside(place)
            self._count(f"records of index {index}", 1)

    def _revision(self, revision: int) -> None:
        r, root = self.resource, self.resource.root(revision)
        self._records(root.refs.get(pages.DOCUMENT_SLOT), root.document_levels, DOCUMENT_INDEX)
        self._count("histories", len(r.histories(revision)))
        names = r.name_page(root)
        for number, level in enumerate(names.levels):
            if number in names.refs:
                self._records(names.refs[number], level, NAME_INDEX)
        for slot, index, read in ((pages.PATH_SUMMARY_SLOT, PATH_SUMMARY_INDEX, pages.PathSummaryPage),
                                  (pages.VECTOR_SLOT, VECTOR_INDEX, pages.PathSummaryPage)):
            reference = root.refs.get(slot)
            if reference and reference.key != pages.NO_KEY:
                page = r.page(reference)
                if not hasattr(page, "tries"):
                    page.tries = read(page)
                for number, ref in page.tries.refs.items():
                    self._records(ref, page.tries.levels[number], index)
        reference = root.refs.get(pages.DEWEY_SLOT)
        if reference and reference.key != pages.NO_KEY:
            page = pages.DeweyPage(Page(r.page(reference).image))
            for ref in page.refs.values():
                # The page says a height of 1 and names a record page.
                self._records(ref, page.level if r.page(ref).kind == pages.INDIRECT else 0, DEWEY_INDEX)
        reference = root.refs.get(pages.VALUE_SLOT)
        if reference and reference.key != pages.NO_KEY:
            page = pages.ValuePage(Page(r.page(reference).image))
            for number, ref in page.refs.items():
                self._records(ref, page.tries[number][1], VALUE_INDEX)
        self._indexes(Indexes(r, revision))

    def _indexes(self, indexes: Indexes) -> None:
        for kind, number, reference in indexes.tries():
            entries = list(indexes.entries(reference, kind))
            sides = {place for _, _, named in entries for place in named.values()}
            for place in sides:
                self.resource.outside((place, None))
            self._count(f"entries of index {kind}", len(entries))
            if kind in (5, 6, 7, 11):
                postings(entries, indexes.side)
            elif kind == 10:
                projection = Projection(indexes, reference)
                projection.metadata()
                if not projection.stale:
                    for group in projection.groups():
                        projection.group(group)
                    projection.derived()
            elif kind == 13:
                ChangeLog(entries)
            elif self.lanes:
                Aggregate(entries, self.lanes)

    def _zero(self, name: str, raw: bytes) -> None:
        self.spare[name] = self.spare.get(name, 0) + len(raw)
        require(not any(raw), f"bytes that no rule names: {name}")

    def _data(self) -> None:
        store = self.resource.store
        data = store.data
        self._zero("behind the superblock", data[64:SLOT])
        for at, found in zip((SLOT, 2 * SLOT), store.beacons):
            if found:
                self._zero("behind a root copy", data[at + 12 + found[2]:at + RING])
        for at in (SLOT, 2 * SLOT):
            for i in range(16):
                entry = data[at + RING + 48 * i:at + RING + 48 * i + 48]
                if int.from_bytes(entry[:4], "little") not in store.ring and any(entry):
                    self.spare["records in the ring that no copy can use"] = \
                        self.spare.get("records in the ring that no copy can use", 0) + 48
        self.pages, self.unread, end = {}, [], DATA_START
        for at, size in store.frames():
            end = at + 4 + size
            stop = min(end + 7 & -8, len(data))
            self._zero("between two frames", data[end:stop])
            end = stop
            if at in self.resource.reached:
                name = pages.KIND_NAMES[self.resource.reached[at]]
                n, total = self.pages.get(name, (0, 0))
                self.pages[name] = (n + 1, total + 4 + size)
            else:
                self.unread.append((at, size, store.unwrap(store.frame(at))[0]))
        self._zero("behind the last frame", data[end:])

    def _revisions(self) -> None:
        store = self.resource.store
        self._zero("behind the superblock of the revisions", store.revisions[64:SLOT])
        tail = store.revisions[SLOT + 32 * store.count:]
        # A crash between the record of a revision and the root copy that publishes it leaves records and pages behind.
        self.unpublished = 0
        while any(tail[32 * self.unpublished:]):
            self.unpublished += 1
        self._zero("behind the last revision record", tail[32 * self.unpublished:])
