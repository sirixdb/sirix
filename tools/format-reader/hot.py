"""HOT leaves and inner pages (FMT-210, FMT-211, FMT-233 to FMT-235, HOT_INDEX_SPECIFICATION 3.3.2)."""

from __future__ import annotations

from pages import HOT_INNER, HOT_LEAF, Page, reference_block
from wire import Cursor, bits_lsb, require

CAS_INDEX, PATH_INDEX, NAME_INDEX, VALID_TIME_INDEX = 6, 5, 7, 11
POSTING_TOMBSTONE = b"\xfe"


def packed(c: Cursor, n: int, width: int) -> list:
    return bits_lsb(c.take((n * width + 7) // 8), n, width)


def spans(c: Cursor, n: int, least: int, total: int) -> list:
    """The ends of n ranges of a pool of `total` elements."""
    require(total >= n * least, "a span column with a total below its parts")
    rest = packed(c, n, (total - n * least).bit_length())
    ends = [(i + 1) * least + r for i, r in enumerate(rest)]
    require(ends[-1] == total and all(a <= b for a, b in zip([0, *ends], ends)), "ends that do not ascend")
    return ends


def cut(pool: bytes, ends: list) -> list:
    return [pool[a:b] for a, b in zip([0, *ends], ends)]


def _key_columns(c: Cursor, n: int) -> list:
    least, longest = c.u8(), c.u8()
    require(least <= longest <= 64, "suffix lengths out of order")
    stored, constant = c.take(longest), c.take(longest)
    require(not any(a & b for a, b in zip(stored, constant)), "a bit that is stored and constant")
    lengths = [least + v for v in packed(c, n, (longest - least).bit_length())]
    require(max(lengths) <= longest, "a suffix above the longest length")
    words = []
    for at in range(0, longest, 8):
        mask = int.from_bytes(stored[at:at + 8].ljust(8, b"\0"), "big")
        runs, inside = 0, False
        for bit in range(63, -1, -1):
            on = mask >> bit & 1 == 1
            runs += on and not inside
            inside = on
        require(runs <= 2, "a word of more than two stored runs")
        words.append((mask, int.from_bytes(constant[at:at + 8].ljust(8, b"\0"), "big")))
    values = [[fixed for _, fixed in words] for _ in range(n)]
    word = 0
    while word < len(words):
        group, width = [], 0
        while word < len(words) and width + words[word][0].bit_count() <= 64:
            group.append(word)
            width += words[word][0].bit_count()
            word += 1
        codes = packed(c, n, width)
        shift = width
        for w in group:
            mask = words[w][0]
            size = mask.bit_count()
            shift -= size
            places = [bit for bit in range(63, -1, -1) if mask >> bit & 1]
            for i, code in enumerate(codes):
                part = code >> shift & (1 << size) - 1
                for k, bit in enumerate(places):
                    values[i][w] |= (part >> size - 1 - k & 1) << bit
    return [b"".join(v.to_bytes(8, "big") for v in row)[:length] for row, length in zip(values, lengths)]


def _postings(c: Cursor, n: int) -> list:
    least, total, base, width, carried = c.u8(), c.u16(), c.u16(), c.u8(), c.u16()
    require(width <= 16 and carried <= n, "a posting section out of its limits")
    ends = spans(c, n, least, total)
    ordinals = [base + v for v in packed(c, total, width)]
    entries = [c.u16() for _ in range(carried)]
    require(entries == sorted(set(entries)) and all(e < n for e in entries), "carried entries out of order")
    carried_ends = [c.u16() for _ in range(carried)]
    require(carried_ends == sorted(carried_ends), "carried ends out of order")
    pool = cut(c.take(carried_ends[-1] if carried else 0), carried_ends)
    values = []
    by_entry = dict(zip(entries, pool))
    for i, (a, b) in enumerate(zip([0, *ends], ends)):
        if i in by_entry:
            require(a == b, "a carried value with ordinals")
            values.append(by_entry[i])
        elif a == b:
            values.append(POSTING_TOMBSTONE)
        else:
            part = ordinals[a:b]
            require(len(part) <= 64 and part[-1] <= 65535, "a plain posting out of its limits")
            values.append(b"\0" + bytes([len(part)]) + b"".join(o.to_bytes(8, "big") for o in part))
    return values


class Leaf:
    def __init__(self, page: Page):
        require(page.kind == HOT_LEAF, "no HOT leaf")
        c = page.cursor
        self.page_key = c.uvarint()
        self.revision = c.i32()
        self.index_kind = c.u8()
        prefix = c.take(c.u16())
        word = c.u32()
        n = word & 0x7FFFFFFF
        self.complete = word >> 31 == 1
        require(n <= 512, "a leaf of more than 512 entries")
        keys, values = [], []
        if n:
            forms = c.u8()
            postings = self.index_kind in (CAS_INDEX, PATH_INDEX, NAME_INDEX, VALID_TIME_INDEX)
            require(forms >> 4 == (1 if postings else 0), f"value form {forms >> 4} of index kind {self.index_kind}")
            require(forms & 15 <= 1, "an unknown key form")
            if forms & 15:
                keys = _key_columns(c, n)
            else:
                least, total = c.u16(), c.u16()
                ends = spans(c, n, least, total)
                keys = cut(c.take(total), ends)
            require(all(a < b for a, b in zip(keys, keys[1:])), "keys of a leaf out of order")
            if postings:
                values = _postings(c, n)
            else:
                least, total = c.u16(), c.u16()
                ends = spans(c, n, least, total)
                values = cut(c.take(total), ends)
        self.entries = [(prefix + k, v) for k, v in zip(keys, values)]
        self.tombstone = POSTING_TOMBSTONE if self.index_kind in (CAS_INDEX, PATH_INDEX, NAME_INDEX,
                                                                  VALID_TIME_INDEX) else b""
        self.sides = {}
        if page.flags & 1:
            last = None
            for _ in range(c.uvarint(5)):
                key, offset = c.i64(), c.i64()
                require(last is None or key > last, "side references out of order")
                require(offset >= 0, "a side reference below 0")
                last = key
                self.sides[key] = offset
        c.finish("a HOT leaf")


class Inner:
    def __init__(self, page: Page):
        require(page.kind == HOT_INNER, "no HOT inner page")
        c = page.cursor
        self.page_key = c.uvarint()
        self.revision = c.i32()
        self.height = c.u8()
        self.node_type = c.u8()
        layout = c.u8()
        n = c.i32()
        require(self.node_type in (0, 1) and layout in (0, 1), "an unknown HOT node type")
        require(2 <= n <= (16 if self.node_type == 0 else 32), f"a HOT inner page of {n} children")
        if layout == 0:
            self.start = c.u16()
            mask = c.u64()
            self.first_bit = c.i16()
            require(self.first_bit == 8 * self.start + 64 - mask.bit_length(), "another first bit than the mask has")
            self.positions = [self.start + i for i in range(8)]
            self.masks = [mask]
        else:
            self.first_bit = c.i16()
            positions = c.u16()
            self.positions = [(self.first_bit >> 3) + d for d in c.take(positions)]
            require(self.positions[0] == self.first_bit >> 3 and self.positions == sorted(set(self.positions)),
                    "extraction bytes out of order")
            self.masks = [c.u64() for _ in range((positions + 7) // 8)]
        bits = sum(m.bit_count() for m in self.masks)
        require(0 < bits <= 32, "a HOT inner page of more than 32 bits")
        read = c.u8 if bits <= 8 else c.u16 if bits <= 16 else c.u32
        self.partial = [read() for _ in range(n)]
        require(self.partial[0] == 0 and self.partial == sorted(set(self.partial)), "partial keys out of order")
        self.children = reference_block(c, n)
        c.finish("a HOT inner page")

    def route(self, key: bytes) -> int:
        """The child that the rules of HOT_INDEX_SPECIFICATION 2.6.2 send a key to."""
        dense = 0
        for w, mask in enumerate(self.masks):
            word = 0
            for i in range(8):
                p = 8 * w + i
                at = self.positions[p] if p < len(self.positions) else None
                word = word << 8 | (key[at] if at is not None and at < len(key) else 0)
            for bit in range(63, -1, -1):
                if mask >> bit & 1:
                    dense = dense << 1 | word >> bit & 1
        if dense in self.partial:
            return self.partial.index(dense)
        return max(i for i, p in enumerate(self.partial) if p & dense == p)
