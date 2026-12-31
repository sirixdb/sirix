"""The node-history page (FMT-241, FMT-242, FMT-244) and the revision list of a record of kind 35."""

from __future__ import annotations

from pages import HISTORY, Page
from wire import Cursor, bits_lsb, require

REMOVED = "removed"
LAST = (1 << 31) - 1


def _lane(c: Cursor, n: int, width: int) -> list:
    raw = c.take((n * width + 7) // 8)
    used = n * width % 8
    require(not used or raw[-1] >> used == 0, "unused bits of a lane that are not zero")
    return bits_lsb(raw, n, width, 0)


def packed_history(raw: bytes) -> list:
    c = Cursor(raw)
    n = c.uvarint(minimal=True)
    out = [c.uvarint(minimal=True)]
    left = n - 1
    first_block = True
    while left > 0:
        head = c.u8()
        require(head & 0x80 == 0, "bit 7 of the head of a history block")
        width, alone, period = head & 31, 0, 0
        covered = held = min(32, left)
        if head & 0x40:
            p, groups = c.u8(), c.u8()
            require(p & 0x80 == 0, "bit 7 of the period of a history block")
            period, alone = p & 63, p >> 6
            require(1 <= period <= 32 and (not alone or first_block), "the period of a history block")
            require(1 <= groups <= 64 and (groups - 1) * 32 < left, "the groups of a history block")
            covered, held = min(groups * 32, left), period + alone
            require(held <= 32 and held < covered, "a repetition that covers no more than it holds")
        extra, outliers = 0, 0
        if head & 0x20:
            extra, outliers = c.u8(), c.u8()
            require(1 <= extra <= 31 - width and 1 <= outliers <= held, "the outliers of a history block")
        gaps = _lane(c, held, width)
        last = -1
        for v in _lane(c, outliers, 5 + extra) if outliers else ():
            require(last < v & 31 < held, "outliers that do not ascend")
            last = v & 31
            gaps[last] |= v >> 5 << width
        while len(gaps) < covered:
            gaps.append(gaps[-period])
        for gap in gaps:
            out.append(out[-1] + 1 + gap)
        left -= covered
        first_block = False
    c.finish("a packed history")
    require(out[-1] <= LAST, "a revision above the last one")
    return out


class HistoryPage:
    """``runs`` is slot -> list of revisions or REMOVED, for every slot the page says something of."""

    def __init__(self, page: Page):
        require(page.kind == HISTORY, "a history page of another kind")
        c, flags = page.cursor, page.flags
        self.page = page
        self.key, self.revision = c.uvarint(minimal=True), c.uvarint(minimal=True)
        self.salt = c.take(8)
        counts = [c.uvarint(minimal=True) for _ in range(4)]
        require(all(n <= 256 for n in counts), "more runs than slots")
        r = sum(counts)
        s = c.uvarint(minimal=True)
        require(s <= r, "more short lists than runs")
        base = first_width = delta_count = delta_width = 0
        if s:
            base, first_width, delta_count = c.uvarint(minimal=True), c.u8(), c.uvarint(minimal=True)
            if delta_count:
                delta_width = c.u8()
            require(first_width <= 31 and delta_width <= 31 and delta_count <= 9 * s, "the widths of the short lists")
        long = size = joined = common = 0
        if flags & 0x02:
            long, size = c.uvarint(minimal=True), c.uvarint(minimal=True)
        if flags & 0x08:
            require(flags & 0x02, "joined lists without long ones")
            joined, common = c.uvarint(minimal=True), c.uvarint(minimal=True)
            require(1 <= common <= joined <= r, "the numbers of joined and common lists")
        largest = s + long + joined + (flags & 0x01)
        codes = _lane(c, r, largest.bit_length())
        firsts = [base + v for v in _lane(c, s, first_width)]
        ends = _lane(c, s + 1, delta_count.bit_length()) if delta_count else [0] * (s + 1)
        deltas = _lane(c, delta_count, delta_width) if delta_count else []
        require(ends[0] == 0 and ends[-1] == delta_count, "the ends of the short lists")
        require(not s or min(firsts) == base, "a base that is not the smallest first revision")
        lists = [None]
        for i in range(s):
            require(ends[i] <= ends[i + 1] <= ends[i] + 9, "a short list of another length")
            revisions = [firsts[i]]
            for d in deltas[ends[i]:ends[i + 1]]:
                revisions.append(revisions[-1] + 1 + d)
            lists.append(revisions)
        starts = self._starts(c, r, counts)
        if flags & 0x02:
            n = long + joined + common
            long_ends = _lane(c, n + 1, size.bit_length())
            numbers = _lane(c, joined, (common - 1).bit_length()) if joined else []
            body = c.take(size)
            require(long_ends[0] == 0 and long_ends[-1] == size, "the ends of the long lists")
            require(all(a < b for a, b in zip(long_ends, long_ends[1:])), "long lists that do not ascend")
            parts = [packed_history(body[a:b]) for a, b in zip(long_ends, long_ends[1:])]
            require(all(len(p) >= 11 for p in parts[:long]), "a long list that is short")
            lists += parts[:long]
            for own, number in zip(parts[long:long + joined], numbers):
                require(number < common, "a common list that is not there")
                shared = {v for v in parts[long + joined + number] if v > own[0]}
                lists.append([own[0]] + sorted(shared ^ set(own[1:])))
        lists += [REMOVED] * (flags & 0x01)
        self.runs = {}
        previous = 0
        for i, (start, code) in enumerate(zip(starts, codes)):
            require(code < len(lists) and code != previous, "a run that says what the one before says")
            previous = code
            for slot in range(start, starts[i + 1] if i + 1 < r else 1024):
                if code:
                    self.runs[slot] = lists[code]
        self.overflow = {}
        if flags & 0x04:
            n, form, width = c.uvarint(minimal=True), c.u8(), c.u8()
            require(1 <= n <= 1024 and form in (0, 4) and 1 <= width <= 8, "the overflow slots of a history page")
            slots = [c.u16() for _ in range(n)]
            keys = [int.from_bytes(c.take(width), "little") * 8 for _ in slots]
            checks = [c.u32be() if form else None for _ in slots]
            self.overflow = dict(zip(slots, zip(keys, checks)))
            require(not set(slots) & set(self.runs), "a history in two places")
        c.finish("a node-history page")

    @staticmethod
    def _starts(c: Cursor, r: int, counts: list) -> list:
        if r > 128:
            bitmap = c.take(128)
            starts = [s for s in range(1024) if bitmap[s >> 3] >> (s & 7) & 1]
            require([sum(s >> 8 == q for s in starts) for q in range(4)] == counts, "another number of starts")
            return starts
        raw, starts, at = c.take(r), [], 0
        for quarter, n in enumerate(counts):
            starts += [quarter << 8 | b for b in raw[at:at + n]]
            at += n
        require(all(a < b for a, b in zip(starts, starts[1:])), "starts that do not ascend")
        return starts


def outside_history(raw: bytes) -> list:
    """A record of kind 35 on an overflow page: [35][compression flag:u8][number:i32][list]."""
    c = Cursor(raw)
    require(c.u8() == 35, "a history of another kind")
    packed, n = c.u8(), c.i32()
    require(packed in (0, 1) and n > 0, "the head of a history")
    if packed:
        out = packed_history(c.take(c.left()))
        require(len(out) == n, "a history of another length")
        return out
    out = [c.i32() for _ in range(n)]
    c.finish("a history")
    return out
