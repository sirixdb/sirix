"""The change log of a projection (FMT-237, FMT-238; prefixes 0, 1, 2, 5, 6, 7 and 8 of DISK_FORMAT)."""

from __future__ import annotations

import struct

from wire import Cursor, bits_lsb, require

MAX = (1 << 31) - 1
STRING, STRING_SET, TIMESTAMP = 2, 5, 6


def lane(c: Cursor, width: int, n: int) -> list:
    raw = c.take((n * width + 7) // 8)
    used = n * width % 8
    require(not used or raw[-1] >> used == 0, "unused bits that are not zero")
    return bits_lsb(raw, n, width)


def number_lane(c: Cursor, n: int) -> list:
    base, width = c.svarint(), c.u8()
    require(width <= 64, "a lane of more than 64 bits")
    if width == 0:
        return [base] * n
    divisor = c.uvarint()
    out = [base + divisor * v for v in lane(c, width, n)]
    require(all(-(1 << 63) <= v < 1 << 63 for v in out), "a value outside of 64 bits")
    return out


class Slab:
    def __init__(self, raw: bytes):
        c = Cursor(raw)
        require(c.take(4) == b"SCLG" and c.uvarint() == 5, "no slab of format 5")
        self.projection, self.revision, self.base, columns = (c.uvarint() for _ in range(4))
        require(1 <= columns <= 65535 and self.base < self.revision <= MAX, "the head of a slab")
        self.kinds = lane(c, 3, columns)
        require(0 not in self.kinds, "a cell kind of 0")
        n = c.uvarint()
        self.keys = []
        if n:
            self.keys = [c.uvarint()]
            for _ in range(n - 1):
                gap = c.uvarint()
                require(gap > 0, "record keys that do not ascend")
                self.keys.append(self.keys[-1] + gap)
            self._entries(c, n, columns)
        c.finish("a slab")

    def _entries(self, c: Cursor, n: int, columns: int) -> None:
        shapes = c.uvarint()
        require(1 <= shapes <= n, "the shapes of a slab")
        rows = lane(c, 2, 2 * shapes)
        flags = lane(c, 4, 2 * shapes * columns)
        changed = lane(c, 1, shapes * columns)
        differs = lane(c, 1, shapes * columns)
        shape = lane(c, (shapes - 1).bit_length(), n)
        first_use = list(dict.fromkeys(shape))
        require(3 not in rows and first_use == list(range(shapes)), "shapes that are not in the order of their use")
        texts, count = [], c.uvarint()
        if count:
            sizes = number_lane(c, count)
            texts = [c.take(s) for s in sizes]
        self.rows, self.values = [(rows[2 * s], rows[2 * s + 1]) for s in shape], []
        used = []
        for column, kind in enumerate(self.kinds):
            stored, cells = 0, []
            for s in shape:
                pair = []
                for side in (0, 1):
                    f = flags[(2 * s + side) * columns + column]
                    pair.append(f & 1 and (not f & 2 or kind == TIMESTAMP))
                twice = pair[0] and pair[1] and not differs[s * columns + column]
                require(not differs[s * columns + column] or pair[0] and pair[1], "a differing cell without values")
                cells.append((pair[0], pair[1], twice, changed[s * columns + column]))
                stored += bool(pair[0]) + bool(pair[1]) - bool(twice)
            if not stored:
                values = []
            elif kind == STRING_SET:
                sizes = number_lane(c, stored)
                total = sum(sizes)
                ids = iter(number_lane(c, total) if total else [])
                values = [[next(ids) for _ in range(s)] for s in sizes]
                used += [i for v in values for i in v]
                values = [[texts[i] for i in v] for v in values]
            else:
                values = number_lane(c, stored)
                if kind == STRING:
                    used += values
                    values = [texts[i] for i in values]
            left = iter(values)
            out = []
            for before, after, twice, _ in cells:
                old = next(left) if before else None
                out.append((old, old if twice else next(left) if after else None))
            self.values.append(out)
        require(list(dict.fromkeys(used)) == list(range(len(texts))), "texts that are not in the order of their use")


def flag_block(parts: dict, columns: int) -> dict:
    """Offset of a record in its block -> its flags, the kind of the record last."""
    head = parts[0]
    if not head:
        return {}
    c = Cursor(head)
    n, rows, base, stride, width = c.uvarint(), c.uvarint(), c.svarint(), c.uvarint(), c.u8()
    require(1 <= rows <= n <= 1024 and -1023 <= base <= 1023 and stride <= 1023 and width <= 10, "a flag block")
    offsets = [base + i * stride + r for i, r in enumerate(lane(c, width, n))]
    require(offsets == sorted(set(offsets)) and 0 <= offsets[0] and offsets[-1] <= 1023, "offsets of a flag block")
    of = lane(c, (rows - 1).bit_length(), n)
    require(set(of) == set(range(rows)), "a flag row that nothing uses")
    size = (3 * (columns + 1) + 7) // 8
    if c.left():
        table = [lane(c, 3, columns + 1) for _ in range(rows)]
        c.finish("a flag block")
    else:
        shared, each = max(1, 256 // size), -(-size // 2048)
        table = []
        for d in range(rows):
            first, at = 1 + d // shared * each, d % shared * size
            raw = b"".join(parts[first + i] for i in range(each))
            table.append(lane(Cursor(raw, at, at + size), 3, columns + 1))
    return {o: table[r] for o, r in zip(offsets, of)}


class ChangeLog:
    """Every slot of one tree of the change log."""

    def __init__(self, entries):
        self.slabs, self.flags, self.other = {}, {}, {}
        self.header = None
        chunks, extents, blocks = {}, {}, {}
        operands, heads = {}, {}
        for key, value, _ in entries:
            k = Cursor(key)
            prefix = k.u8()
            v = Cursor(value)
            if prefix == 0:
                self.header = struct.unpack(">iiiq", v.take(20))
                require(self.header[0] == 5, "a change log of another format")
                v.finish("the head of a change log")
            elif prefix == 1:
                blocks.setdefault(int.from_bytes(k.take(7), "big"), {})[int.from_bytes(k.take(2), "big")] = value
            elif prefix == 2:
                revision, chunk = k.i32be(), k.i32be()
                if chunk == -1:
                    extents[revision] = struct.unpack(">iiqq", v.take(24))
                    v.finish("the extent of a slab")
                else:
                    chunks.setdefault(revision, []).append((chunk, value))
            elif prefix == 5:
                number = k.i32be()
                self.other[prefix, number] = v.i32be() if number == -1 else v.u8()
                v.finish("a reserved aggregate")
            elif prefix == 7:
                revision, aggregate = k.i32be(), k.i32be()
                heads[revision, aggregate] = value
            elif prefix == 6:
                revision, aggregate = k.i32be(), k.i32be()
                rest = k.take(k.left())
                operands.setdefault((revision, aggregate, rest[:16], rest[16:-2]), []).append(
                    (int.from_bytes(rest[-2:], "big"), value))
            else:
                require(prefix in (4, 8, 10), f"unknown prefix {prefix} of a change log")
                self.other[key] = value
            if prefix not in (4, 8, 10):
                k.finish("a key of a change log")
        for revision, (size, count, *_) in extents.items():
            parts = sorted(chunks.pop(revision, []))
            raw = b"".join(p for _, p in parts)
            require([i for i, _ in parts] == list(range(count)) and len(raw) == size, "the chunks of a slab")
            require(all(len(p) == 2048 for _, p in parts[:-1]), "a chunk of a slab that is not full")
            self.slabs[revision] = Slab(raw)
            require(self.slabs[revision].revision == revision, "a slab of another revision")
        require(not chunks, "chunks of a slab without its extent")
        for block, parts in blocks.items():
            for offset, row in flag_block(parts, self.header[2]).items():
                self.flags[block << 10 | offset] = row
        self.operands = {key: operand_block(b"".join(p for _, p in sorted(parts))) for key, parts in operands.items()}
        self.operand_heads = {key: operand_head(value) for key, value in heads.items()}


def operand_head(raw: bytes) -> tuple:
    c = Cursor(raw)
    require(c.take(4) == b"TAS1" and len(raw) == 60, "no head of aggregate operands")
    out = [c.i32be() for _ in range(7)] + [c.i64be(), c.i32be(), c.i64be(), c.i64be()]
    c.finish("the head of aggregate operands")
    return tuple(out)


def operand_block(raw: bytes) -> list:
    c = Cursor(raw)
    require(c.i32be() == len(raw), "a block of operands of another length")
    out = []
    for _ in range(c.u16be()):
        size, operand = c.u16be(), c.u16be()
        out.append((c.take(size), c.take(operand)))
    c.finish("a block of operands")
    require(all(a[0] < b[0] for a, b in zip(out, out[1:])), "groups of operands out of order")
    return out
