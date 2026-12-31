"""The bytes of a Roaring64Bitmap as the RoaringBitmap library 1.6 writes them.

No rule of the format says these bytes. They are the trie of the library, whose leaves name places in a table of
containers, and that table with the size and the last place it had in memory. This follows the source of the library.
"""

from __future__ import annotations

from wire import Cursor, require

NODE4, NODE16, NODE48, NODE256, LEAF = range(5)
_BODY = {NODE4: 4, NODE16: 16, NODE48: 256, NODE256: 32}


def roaring64(c: Cursor) -> set:
    mark = c.u8()
    require(mark in (0, 1), f"a bitmap that begins with {mark}")
    if mark == 0:
        return set()
    keys = c.u64()
    places, open_children = [], 1
    while open_children:
        open_children -= 1
        kind, count = c.u8(), c.u16()
        prefix = c.take(c.u8())
        if kind == LEAF:
            require(count == 0 and not prefix, "a leaf of a bitmap with children")
            places.append((int.from_bytes(c.take(6), "big"), c.u64()))
        else:
            require(kind in _BODY and count > 0, f"a bitmap node of kind {kind} with {count} children")
            c.take(_BODY[kind])
            open_children += count
    require(len(places) == keys, "a bitmap with another number of keys")
    require(all(a[0] < b[0] for a, b in zip(places, places[1:])), "keys of a bitmap out of order")
    table = []
    first = c.i32()
    require(0 <= first <= c.left(), "a container table of a wrong length")
    for _ in range(first):
        require(c.u8() == 0xFE, "a trimmed container table")
        n = c.i32()
        require(0 <= n <= c.left(), "a container table of a wrong length")
        table.append([_container(c) for _ in range(n)])
    used = c.u64()
    c.take(8)  # The place of the last container that was added. It says nothing of the content.
    require(used == len(places) == sum(x is not None for row in table for x in row), "containers that no key names")
    out = set()
    for high, place in places:
        row, at = place >> 32, place & 0xFFFFFFFF
        require(row < len(table) and at < len(table[row]) and table[row][at] is not None, "a container that is missing")
        out.update(high << 16 | low for low in table[row][at])
    return out


def _container(c: Cursor) -> list | None:
    mark = c.u8()
    require(mark in (0, 1), "a container without its mark")
    if not mark:
        return None
    kind, n = c.u8(), c.i32()
    require(0 < n <= 1 << 16, "a container of a wrong size")
    if kind == 0:
        out = []
        for _ in range(c.u16()):
            start, more = c.u16(), c.u16()
            out += range(start, start + more + 1)
        require(not out or out[-1] < 1 << 16, "a run behind the end of its container")
    elif kind == 1:
        bits = int.from_bytes(c.take(8192), "little")
        out = [i for i in range(1 << 16) if bits >> i & 1] if n < 1 << 16 else list(range(1 << 16))
    else:
        require(kind == 2, f"container kind {kind}")
        out = [c.u16() for _ in range(n)]
    require(len(out) == n and all(a < b for a, b in zip(out, out[1:])), "a container of another size or order")
    return out
