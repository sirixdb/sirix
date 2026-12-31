"""The value dictionaries of projections: records 37 to 43 and 59 to 62 in the second dictionary of the value page."""

from __future__ import annotations

import pages
from codecs_page import decode
from pages import Page
from wire import Cursor, bits_lsb, require

VALUES, VALUE_INDEX = 1, 15


class Values:
    """Every record of the second dictionary of the value page of one revision."""

    def __init__(self, resource, root):
        page = pages.ValuePage(Page(resource.page(root.refs[pages.VALUE_SLOT]).image))
        found = resource.records(page.refs[VALUES], page.tries[VALUES][1], VALUE_INDEX)
        self.records = {}
        for key, (record, place, _) in found.items():
            raw = resource.outside(place) if place else record.raw
            if key:
                self.records[key] = raw

    def _open(self, key: int, kind: int) -> Cursor:
        require(key in self.records, f"value record {key} is not there")
        c = Cursor(self.records[key])
        require(c.u8() == kind, f"value record {key} is not of kind {kind}")
        return c

    def header(self, key: int) -> tuple:
        """(number of values, forward root, reverse root, generation, ordered, block index, ranks)."""
        c = self._open(key, 39)
        require(c.i32() == 0, "a dictionary of another version")
        out = c.i32(), c.i64(), c.i64(), c.i32()
        out += (c.i32(), c.i64(), c.i64()) if c.left() else (0, 0, 0)
        c.finish("the head of a dictionary")
        return out

    def _radix(self, key: int):
        """The last keys below a node: [1][stride:u8][n:u16]([byte][key:i64])*."""
        if self.records[key][0] != 41:
            yield key
            return
        c = self._open(key, 41)
        require(c.u8() == 1, "a radix node of another version")
        c.u8()
        entries = [(c.u8(), c.i64()) for _ in range(c.u16())]
        c.finish("a radix node")
        require(all(a[0] < b[0] for a, b in zip(entries, entries[1:])), "a radix node out of order")
        for _, below in entries:
            yield from self._radix(below)

    def dictionary(self, key: int) -> dict:
        """Number -> bytes of a dictionary."""
        count, _, reverse, _, ordered, index, ranks = self.header(key)
        out = {}
        for bucket in self._radix(reverse) if reverse else ():
            c = self._open(bucket, 43)
            first, values, blocks, singles = c.i32(), c.i32(), c.i32(), c.i32()
            found = {}
            for _ in range(blocks):
                start, n, block = c.i32(), c.i32(), c.i64()
                found.update(self._block(block, start, n))
            for _ in range(singles):
                number, value = c.i32(), self._open(c.i64(), 37)
                found[number] = value.take(value.i32())
                value.finish("a value")
            c.finish("a bucket of values")
            require(sorted(found) == list(range(first, first + values)), "a bucket of other values")
            out.update(found)
        require(sorted(out) == list(range(1, count + 1)), "a dictionary of another size")
        if index:
            self._index(index, out)
        if ranks:
            place = self._ranks(ranks, count)
            out = {number: out[at] for number, at in place.items()}
        return out

    def _block(self, key: int, first: int, n: int) -> dict:
        c = self._open(key, 59)
        start, count, size = c.i32(), c.i32(), c.i32()
        front = size < 0
        if count < 0:  # Packed: [-count][stored length][raw length][LZ77 frame] of the two lanes and the rests.
            count, raw = -count, c.i32()
            c = Cursor(decode(3, c.take(size), raw))
            front = True
            size = None
        require((start, count) == (first, n), "a block of other values than its bucket says")
        if front:
            shared = [c.uvarint() for _ in range(n)]
            rests = [c.uvarint() for _ in range(n)]
            require(size is None or sum(rests) == -size, "a block of another length")
            out, last = {}, b""
            for i, (common, rest) in enumerate(zip(shared, rests)):
                require(common <= len(last), "a value that shares more than there is")
                last = last[:common] + c.take(rest)
                out[first + i] = last
        else:
            ends = [c.i32() for _ in range(n)]
            require(ends[-1] == size and ends == sorted(ends), "a block of another length")
            raw = c.take(size)
            out = {first + i: raw[a:b] for i, (a, b) in enumerate(zip([0, *ends], ends))}
        c.finish("a block of values")
        return out

    def _index(self, key: int, values: dict) -> None:
        """Where each block begins: [n:i32]([distance to the first number:varint][length:varint])* and the bounds."""
        c = self._open(key, 60)
        steps = [(c.uvarint(), c.uvarint()) for _ in range(c.i32())]
        first, last = 0, b""
        for step, size in steps:
            first += step
            bound = c.take(size)
            require(first in values and last <= bound <= values[first], "a bound that is not one")
            require(first == 1 or bound > values[first - 1], "a bound that does not part two blocks")
            last = bound
        c.finish("the index of a dictionary")

    def _lane(self, key: int, count: int) -> list:
        c = self._open(key, 61)
        require(c.i32() == 1 and c.i32() == count, "ranks of another dictionary")
        width = c.u8()
        require(0 < width <= 32, "ranks of a wrong width")
        lane = bits_lsb(c.take((count * width + 7) // 8), count, width)
        require(not any(c.take(c.left())), "spare bytes behind the ranks that are not zero")
        require(sorted(lane) == list(range(1, count + 1)), "ranks that are no permutation")
        return lane

    def _ranks(self, key: int, count: int) -> dict:
        """Number -> place. The record behind it, which nothing names, holds the numbers by place."""
        places, numbers = self._lane(key, count), self._lane(key + 1, count)
        require(all(numbers[p - 1] == i for i, p in enumerate(places, 1)), "two lanes of ranks that do not agree")
        return dict(enumerate(places, 1))

    def directory(self, key: int) -> list:
        """Per segment its first page and column tag -> (head, number of values)."""
        c = self._open(key, 62)
        starts = [c.i64() for _ in range(c.i32())]
        out = []
        for start in starts:
            slots = []
            for _ in range(c.i32()):
                tags = [c.i32() for _ in range(c.i32())]
                slots.append((tags, c.i64(), c.i32()))
            out.append((start, slots))
        c.finish("a directory of dictionaries")
        return out
