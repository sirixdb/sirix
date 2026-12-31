"""A temporal aggregate index (FMT-601 to FMT-604)."""

from __future__ import annotations

import struct

from wire import Cursor, bits_lsb, require

M64, M128 = (1 << 64) - 1, (1 << 128) - 1


class Bits:
    def __init__(self, raw: bytes):
        self.value, self.at, self.size = int.from_bytes(raw, "little"), 0, 8 * len(raw)

    def take(self, width: int) -> int:
        out = self.value >> self.at & (1 << width) - 1
        self.at += width
        require(self.at <= self.size, "a table of a part that ends too early")
        return out

    def finish(self) -> None:
        require(self.size - self.at < 8 and self.value >> self.at == 0, "bits behind the tables of a part")


def zigzag(v: int) -> int:
    return v >> 1 ^ -(v & 1)


def signed(v: int, width: int = 64) -> int:
    v &= (1 << width) - 1
    return v - (1 << width) if v >> width - 1 else v


class Part:
    """``lanes`` is one (sum, extrema) for each declared lane."""

    def __init__(self, raw: bytes, height: int | None, lanes: list):
        c = Cursor(raw)
        self.kind, self.height, count = c.u8(), c.u8(), c.u8()
        require(self.kind in (1, 2) and count == len(lanes) and height in (None, self.height), "a part of another shape")
        tree, extrema = self.kind == 1, [e for _, e in lanes]
        shift, coordinate, records = c.u8(), c.u8(), c.u8()
        widths = [(c.u8(), c.u8() if s else None) for s, _ in lanes]
        identity = c.u8() if tree and any(extrema) else 0
        ranges = [(c.take(3) if tree else c.take(2)) if e else None for e in extrema]
        require(shift <= 62 and coordinate <= 63 and records <= 64 and identity <= 63, "a width of a part")
        signs = ["u"] + (["u", "u"] if tree and any(extrema) else []) + ["u", "s"]
        for s, _ in lanes:
            signs += ["s"] + (["s", "s"] if s else [])
        if any(extrema):
            signs += ["u"] if tree else []
            for e in extrema:
                signs += (["s", "s"] if tree else ["s"]) if e else []
        half = c.take((len(signs) + 1) // 2)
        sizes = [half[i // 2] >> 4 * (i % 2) & 15 for i in range(2 * len(half))]
        require(not any(sizes[len(signs):]) and max(sizes) <= 8, "the lengths of the numbers of a part")
        numbers = []
        for sign, size in zip(signs, sizes):
            data = c.take(size)
            require(not size or data[-1], "a number that is longer than needed")
            v = int.from_bytes(data, "little")
            numbers.append(zigzag(v) if sign == "s" else v)
        rest = iter(numbers)
        endpoints = next(rest)
        nodes, vector_bits = (next(rest), next(rest)) if tree and any(extrema) else (0, 0)
        base, record_base = next(rest), next(rest)
        bases = []
        for s, _ in lanes:
            missing = next(rest)
            low, high = (next(rest), next(rest)) if s else (0, 0)
            bases.append((missing, ((high + (low >> 63)) << 64 | low & M64) & M128))
        identity_base = next(rest) if tree and any(extrema) else 0
        value_bases = [tuple(next(rest) for _ in range(2 if tree else 1)) if e else None for e in extrema]
        b = Bits(c.take(c.left()))
        self.points = [(base + b.take(coordinate)) << shift for _ in range(endpoints)]
        require(all(x < y for x, y in zip(self.points, self.points[1:])), "coordinates that do not ascend")
        self.rows = []
        for _ in self.points:
            row = [signed(record_base + b.take(records))]
            for (missing, total), (mb, sb) in zip(widths, bases):
                row.append(signed(mb + b.take(missing)))
                if total is not None:
                    row.append(signed(sb + b.take(total), 128))
            self.rows.append(tuple(row))
        self.nodes, child = [], nodes.bit_length()
        for _ in range(nodes):
            node = [identity_base + b.take(identity), b.take(child), b.take(child)]
            node.append([(b.take(vector_bits.bit_length()), b.take(r[0])) for r in ranges if r])
            require(node[1] <= nodes and node[2] <= nodes, "a child that is not there")
            self.nodes.append(node)
        self.candidates = []
        if tree:
            start, seen = b.at, {}
            lanes_of = [i for i, r in enumerate(ranges) if r]
            for node in self.nodes:
                for lane, (at, size) in zip(lanes_of, node[3]):
                    if size:
                        seen.setdefault(at, (lane, size))
            for at, (lane, size) in sorted(seen.items()):
                require(b.at == start + at, "a vector in the place of another")
                _, value, excess = ranges[lane]
                entries = [(value_bases[lane][0] + b.take(value), value_bases[lane][1] + b.take(excess))
                           for _ in range(size)]
                require(all(x[0] < y[0] for x, y in zip(entries, entries[1:])), "values that do not ascend")
            require(b.at == start + vector_bits, "vectors of another length")
        else:
            rank = max(endpoints - 1, 0).bit_length()
            for r, vb in zip(ranges, value_bases):
                if r:
                    require(r[0] <= 64, "too many candidates")
                    rows = [(b.take(rank), b.take(rank), signed(vb[0] + b.take(r[1])), b.take(1)) for _ in range(r[0])]
                    require(all(f < t < endpoints for f, t, _, _ in rows), "a candidate out of its range")
                    self.candidates.append(rows)
        b.finish()

    def at(self, coordinate: int) -> tuple | None:
        """The totals over all changes up to a coordinate."""
        found = None
        for point, row in zip(self.points, self.rows):
            if point <= coordinate:
                found = row
        return found


def ordered(c: Cursor) -> int:
    raw = c.take(c.u8())
    require(len(raw) <= 8 and raw[:1] != b"\0", "a number of a key that is longer than needed")
    return int.from_bytes(raw, "big")


def group_key(c: Cursor) -> tuple:
    out = []
    while c.left():
        code = c.u8()
        if code == 0:
            out.append(None)
        elif code in (4, 5):
            out.append(code == 5)
        elif 0x38 <= code <= 0x48:
            n = code - 0x40
            v = int.from_bytes(c.take(abs(n)), "big")
            out.append(v if n >= 0 else v - (1 << -8 * n))
            require(n < 0 or v.bit_length() > 8 * (n - 1) or n == 0, "an item that is longer than needed")
        else:
            require(0x81 <= code <= 0x88 or code == 0x80, f"an unknown item {code:#x} of a group")
            out.append(c.take(int.from_bytes(c.take(code - 0x80), "big")))
    return tuple(out)


class Aggregate:
    def __init__(self, entries, lanes: list):
        self.header = None
        self.groups, self.revisions, self.parts, chunks = {}, {}, {}, {}
        for key, value, _ in entries:
            k = Cursor(key)
            prefix = k.u8()
            if prefix == 0:
                self.header = struct.unpack(">iqq", value)
                require(self.header[0] == 6, "an aggregate of another format")
            elif prefix == 1:
                self.groups[group_key(k)] = self._head(value)
            elif prefix == 3:
                part, chunk = ordered(k), ordered(k)
                chunks.setdefault(part, {})[chunk] = value
            else:
                require(prefix == 4, f"unknown prefix {prefix} of an aggregate")
                source = k.i32be()
                self.revisions[source] = struct.unpack(">i" if source == -1 else ">iiiiqqq", value)
            k.finish("a key of an aggregate")
        height = None
        for part, pieces in chunks.items():
            require(sorted(pieces) == list(range(len(pieces))), "a chunk of a part that is missing")
            raw = b""
            for i in range(len(pieces)):
                require(raw[2040 * i:] == (pieces[i][:8] if i else b""), "two chunks that do not agree")
                raw = raw[:2040 * i] + pieces[i]
            require(len(pieces) == max(1, -(-(len(raw) - 8) // 2040)), "a part in another number of chunks")
            self.parts[part] = Part(raw, height, lanes)
            height = self.parts[part].height
        named = [p for head in self.groups.values() for p, _ in head]
        require(sorted(named) == sorted(self.parts), "parts that no group names")

    @staticmethod
    def _head(raw: bytes) -> list:
        c = Cursor(raw)
        n = c.u8()
        rows, checkpoint, delta, base, width = c.uvarint(), c.uvarint(), c.uvarint(), c.uvarint(), c.u8()
        require(1 <= n <= 91 and width <= 64, "the head of a group")
        b = Bits(c.take(c.left()))
        out = [(base + b.take(width), b.take(3)) for _ in range(n)]
        b.finish()
        require(min(p for p, _ in out) == base and 1 <= out[0][1] <= 6, "the parts of a group")
        return out
