#!/usr/bin/env python3
"""Images written by hand from FMT-250 to FMT-259 and FMT-292 to FMT-297 of spec/FMT-disk-format.md: the forms the 68 stores do not have, and what a reader has to refuse.

Needs no file. run() returns the number of checks; a check that does not hold raises AssertionError.
"""
import struct
import zlib
from collections import Counter

from base import Bad, M64, R, codec, crc32c, fnv1a, lz77, overflow_payload, xxh3, zig
from decoder import Store, column, path_column
from records import dewey
from regions import civil, region_bounds, region_numbers, region_reals, region_table, region_texts

FULL = {"document": "JSON", "hashes": True, "children counts": True, "descendant counts": True, "path summary": True,
        "path statistics": True, "DeweyIDs": False}
LEAN = {k: v if isinstance(v, str) else False for k, v in FULL.items()}
XML = dict(FULL, document="XML")
IDS = dict(LEAN, DeweyIDs=True)
h = bytes.fromhex


class Checks:
    def __init__(self):
        self.n = 0

    def same(self, got, want, what):
        assert got == want, f"{what}\n got  {got}\n want {want}"
        self.n += 1

    def refused(self, f, text, what):
        try:
            x = f()
        except Bad as e:
            assert text in str(e), f"{what}: refused with '{e}', expected '{text}'"
            self.n += 1
            return
        raise AssertionError(f"{what}: accepted: {str(x)[:300]}")


# ------------------------------------------------------------------ writing
def uv(u):
    o = bytearray()
    while u > 127:
        o.append(u & 127 | 128)
        u >>= 7
    return bytes(o + bytes([u]))


def sv(v): return uv(zig(v))
def i32(*v): return struct.pack(f"<{len(v)}i", *v)
def i64(*v): return struct.pack(f"<{len(v)}q", *v)
def u16(*v): return struct.pack(f"<{len(v)}H", *v)
def be32(v): return v.to_bytes(4, "big")
def nk(v, own): return b"\0" if v == -1 else uv(1 + zig(v - own))


def lane(vals, w):
    x = 0
    for i, v in enumerate(vals):
        x |= v << i * w
    return x.to_bytes((len(vals) * w + 7) // 8, "little")


def bitmap(bits, n): return sum(1 << b for b in bits).to_bytes((n + 7) // 8, "little")


def short(bits):
    b = bitmap(bits, max(bits) + 1) if bits else b""
    return u16(len(b)) + b


def frame(c, b):
    """the frame of codec c with literals only; 4 = as it is"""
    if c == 4:
        return b
    if c == 3:
        n = len(b)
        ext = b"" if n < 15 else b"\xff" * ((n - 15) // 255) + bytes([(n - 15) % 255])
        return b"\xfd" + uv(n) + bytes([min(n, 15) << 4]) + ext + b
    o = (b"\xff" if c == 0 else b"\xfe") + uv(len(b))
    for i in range(0, len(b), 128):
        o += bytes([len(b[i:i + 128]) - 1]) + b[i:i + 128]
    return o


def chunk_row(plain, c, wrong=0):
    s = frame(c, plain) if plain else b""
    return i32(len(plain), len(s)) + bytes([c]) + ((xxh3(s) if s else 0) ^ wrong).to_bytes(8, "little"), s


def page(slots, sections, heap, *, key=0, rev=1, index=1, flags=0, ext=b"", hf=None, full=None, tpl=0, sf=0, xf=0, pool=0,
         regions=(), refs=None, form=4, kw=1, remains=(), table=0, chunks=None, codecs=(4, 4), imgs=None, wrong=0):
    """chunks: list of (entries, bytes of the heap); codecs: of the sections and of the chunks"""
    o = bytes([1, 0, flags | (2 if remains else 0) | (1 if chunks is not None else 0)]) + ext
    o += uv(key) + i32(rev) + bytes([index])
    full = len(heap) if full is None else full
    hf = (0 if refs else 4) if hf is None else hf
    o += i64(key) + i32(rev) + u16(len(slots)) + i32(full, full) + bytes([index, hf]) + bytes(8)
    o += bitmap(slots, 1024) + i32(len(slots), len(heap)) + bytes([tpl])
    if tpl:
        o += bytes([sf]) + (bytes([xf]) if sf & 128 else b"")
    o += i32(pool)
    if chunks is None:
        b = frame(0, sections + heap)
        o += i32(len(b)) + b"\0" + b
    else:
        head, data = chunk_row(sections, codecs[0], wrong)
        t, a, p = head + bytes([len(chunks)]), 0, 0
        for n, l in chunks:
            head, b = chunk_row(heap[p:p + l], codecs[1])
            t, data = t + u16(a, n) + head, data + b
            a, p = a + n, p + l
        o += uv(table) + i32(len(t + data)) + t + data
    o += i32(len(regions))
    for k, b in regions:
        o += bytes([k, 0]) + i32(len(b)) + b
    refs = refs or {}
    o += short(refs) + i32(len(refs))
    if refs:
        o += bytes([form, kw])
        for s, f in sorted(refs.items()):
            o += f.to_bytes(kw, "little") + (crc32c(imgs[f]).to_bytes(4, "big") if form == 4 else b"")
    if remains:
        b = b"".join(bytes([k]) + i32(len(x)) + x for _, k, x in remains)
        o += short([x[0] for x in remains]) + i32(len(remains), len(b)) + b
    if chunks is None:
        o += i32(-1) + uv(table) if table else i32(0)
    return o


def one(img, st=LEAN, more=(), tables=None, values=()):
    """the page as frame 1 of a store with more pages, symbol tables and records of the value page"""
    s = Store(st, [(1, img), *more])
    s.tables = dict(tables or {})
    for key, kind, f in values:
        s.learn(key, kind, f)
    return s.page(1, img)


def directory(lens, kinds=None): return b"".join((l << 6 | k).to_bytes(2, "big") for l, k in zip(lens, kinds or [0] * len(lens)))


def raw_page(recs, ids=None, **kw):
    """slot -> raw record"""
    b = [x + (ids[s] + u16(len(ids[s])) if ids else b"") for s, x in recs.items()]
    kw.setdefault("hf", 5 if ids else 4)
    return page(list(recs), directory([len(x) for x in b]), b"".join(b), **kw)


def raws(recs, st=LEAN, ids=None, **kw): return one(raw_page(recs, ids, **kw), st)["records"]


def named(kind, own, name, path, val, k0=1):
    """a record of kind 48 to 50: kind, offsets, fields"""
    f = [nk(k0, own), nk(own + 1, own), nk(-1, own), sv(name), nk(path, own), sv(-1), sv(1), val]
    return kind, [sum(map(len, f[:i])) for i in range(8)], f


def text(b, form=0): return bytes([form]) + sv(len(b)) + b


# ------------------------------------------------------------------ FMT-296, every kind in a page
def check_raw_document_records_of_every_kind(t):
    own = 5
    p = nk(1, own) + nk(6, own) + nk(-1, own)
    kid = nk(7, own) + nk(9, own)
    count, hsh, desc = sv(3), (M64 - 1).to_bytes(8, "little"), uv(300)
    pr = sv(-1) + sv(1)
    q = sv(-1) + sv(77) + sv(0)
    head3 = {"parent": 1, "right": 6, "left": -1}
    kids = {"first": 7, "last": 9}
    names = {"prefix": -1, "local": 77, "uri": 0}
    pv = {"previous": -1, "revision": 1}
    val = {"value": {"form": 0, "bytes": "6869"}}
    nm = {"name": 77, "path": 2}
    for st in (FULL, LEAN):
        full = st is FULL
        c, hh, de = (count, hsh, desc) if full else (b"", b"", b"")
        dd = {"descendants": 300 if full else None}
        ch, ha = ({"children": 3}, {"hash": M64 - 1}) if full else ({}, {})
        cases = {
            1: (p + kid + nk(2, own) + q + pr + c + hh + de + sv(2) + nk(6, own) + nk(7, own) + sv(0),
                head3 | kids | {"path": 2} | names | pv | ch | ha | dd | {"lists": [[6, 7], []]}),
            2: (nk(1, own) + nk(2, own) + q + pr + text(b"hi"), {"parent": 1, "path": 2} | names | pv | val),
            3: (p + pr + text(b"hi"), head3 | pv | val),
            5: (b"", {}),
            7: (p + kid + nk(2, own) + q + pr + c + text(b"hi"), head3 | kids | {"path": 2} | names | pv | ch | val),
            9: (nk(7, own) + hh + de, {"first": 7} | ha | dd),
            13: (nk(1, own) + nk(2, own) + q + pr, {"parent": 1, "path": 2} | names | pv),
            24: (p + kid + pr + c + hh + de, head3 | kids | pv | ch | ha | dd),
            25: (p + kid + nk(2, own) + pr + c + hh + de, head3 | kids | {"path": 2} | pv | ch | ha | dd),
            27: (p + pr + b"\1", head3 | pv | {"value": True}),
            28: (p + pr + b"\3" + sv(-2**63), head3 | pv | {"value": {"tag": 3, "value": str(-2**63)}}),
            29: (p + pr, head3 | pv),
            31: (nk(7, own) + de, {"first": 7} | dd),
            48: (p + sv(77) + nk(2, own) + pr + b"\0", head3 | nm | pv | {"value": False}),
            49: (p + sv(77) + nk(2, own) + pr + b"\5\2\1\0" + sv(-2), head3 | nm | pv | {"value": {"tag": 5, "value": "2.56E+4"}}),
            50: (p + sv(77) + nk(2, own) + pr + text(b"hi"), head3 | nm | pv | val),
            51: (p + sv(77) + nk(2, own) + pr, head3 | nm | pv),
            52: (p + kid + sv(77) + nk(2, own) + pr + hh + count + de, head3 | kids | nm | pv | ha | {"children": 3} | dd),
        }
        cases[8] = cases[30] = cases[3]
        cases[53] = cases[52]
        for k, (b, want) in cases.items():
            t.same(raws({own: bytes([k]) + b}, st)["5"], {"kind": k, "dewey": None, "fields": want}, f"raw kind {k}")
            t.refused(lambda: raws({own: bytes([k]) + b + b"\0"}, st), "left", f"raw kind {k} with a byte behind it")
    z = zlib.compress(b"hi" * 50)
    t.same(raws({own: b"\3" + p + pr + text(z, 1)}, XML)["5"]["fields"]["value"], {"form": 1, "bytes": z.hex()}, "zlib text")
    t.refused(lambda: raws({own: b"\3" + p + pr + text(z + b"\0", 1)}, XML), "zlib", "bytes behind a zlib stream")
    t.refused(lambda: raws({own: b"\3" + p + pr + text(b"", 1)}, XML), "zlib", "form 1 of 0 bytes")
    t.refused(lambda: raws({own: b"\x1e" + p + pr + text(b"\1\0", 1)}), "symbol table", "compressed text without a table")
    t.refused(lambda: raws({own: b"\x1e" + p + pr + text(b"a", 3)}), "form 3", "text form 3")


# ------------------------------------------------------------------ FMT-297
def check_engine_records_no_store_has(t):
    raw = lambda b, **kw: raws({1: b}, index=kw.pop("index", 15), **kw)["1"]["raw"]
    t.same(raws({0: b"\x22", 1: b"\x22"}, IDS, {0: b"", 1: h("0401")}, index=8)["1"], {"kind": 34, "dewey": "0401", "raw": {}}, "kind 34")
    t.same(raw(b"\x23\0" + i32(2, 4, 9)), {"revisions": [4, 9]}, "history form 0")
    packed = uv(41) + uv(3) + b"\x40" + bytes([1, 2])           # 40 gaps of 0: period 1, 2 groups, width 0
    t.same(raw(b"\x23\1" + i32(len(packed)) + packed), {"revisions": list(range(3, 44))}, "history form 1, repeating")
    packed = uv(4) + uv(3) + b"\x22" + bytes([5, 1]) + lane([1, 2, 100 & 3], 2) + lane([2 | (100 >> 2) << 5], 10)
    t.same(raw(b"\x23\1" + i32(len(packed)) + packed), {"revisions": [3, 5, 8, 109]}, "history form 1, outlier")
    t.same(raw(b"\x26" + i32(2) + i64(-1, 5) + i32(7, 8)), {"hashes": [-1, 5], "ids": [7, 8]}, "kind 38")
    t.same(raw(b"\x2c" + i32(2) + b"ab"), {"bytes": "6162"}, "kind 44")
    t.same(raw(b"\x2d" + i32(4, 2) + i64(8, 0)), {"id": 4, "height": 2, "left": 8, "right": 0}, "kind 45")
    parts = uv(0) + uv(3) + uv(1) + uv(3) + uv(0) + uv(3) + b"abcdab"
    want = {"first": 1, "values": [b"abc".hex(), b"abc".hex(), b"adab".hex()]}
    t.same(raw(b"\x3b" + i32(1, 3, -6) + parts), want, "block with shared prefixes")
    t.same(raw(b"\x3b" + i32(1, -3, len(frame(3, parts)), len(parts)) + frame(3, parts)), want, "coded block")
    t.same(raw(b"\x3b" + i32(1, 3, 10, 3, 6, 10) + b"abcabcadab"), want, "plain block")
    t.refused(lambda: raw(b"\x3b" + i32(1, 3, -5) + parts), "rests", "length of the rests")
    path = lambda unused, up=5, last=-1: b"\x10" + uv(up) + i32(-1, 1) + i64(-1, -1, -1, last) + i32(-1, -1, 7) + uv(unused) + b"\x30" + uv(200) + i32(1)
    t.same(raws({6: path(0)}, index=4)["6"]["raw"],
           {"parent": 1, "previous": -1, "revision": 1, "right": -1, "left": -1, "first": -1, "last": -1, "descendants": None,
            "uri": -1, "prefix": -1, "local": 7, "pathKind": 48, "nodes": 200, "level": 1}, "kind 16 without counts")
    t.same(raws({6: path(0, 7)}, index=4)["6"]["raw"]["parent"], -1, "kind 16 without a parent")
    t.same(raws({6: path(0, last=-2)}, dict(LEAN, document="XML"), index=4)["6"]["raw"]["last"], -2, "kind 16 in XML")
    t.refused(lambda: raws({6: path(3)}, index=4), "not used", "kind 16 with the unused number")
    t.refused(lambda: raws({6: path(0, last=6)}, index=4), "not used", "kind 16 with a last child")
    t.same(raw(b"\x28" + i64(1) + i32(2, 3) + i64(-4, 5) + i32(6)), {"numbers": [1, 2, 3, -4, 5, 6]}, "kind 40")
    t.refused(lambda: raw(b"\x2e"), "unknown", "kind 46")
    t.same(raw(b"\x3c" + i32(2) + uv(1) + uv(0) + uv(256) + uv(2) + b"mm"), {"blocks": [[1, ""], [257, "6d6d"]]}, "kind 60")
    t.same(raw(b"\x3d" + i32(1, 9) + b"\x09" + lane([9, 8, 7, 6, 5, 4, 3, 2, 1], 9) + bytes(5) + bytes(8)), {"first": 1, "numbers": [9, 8, 7, 6, 5, 4, 3, 2, 1]}, "kind 61")


# ------------------------------------------------------------------ global dictionaries: both ways
def dictionary(values, singles=(), tree=None, hashed=None):
    """records of the value page: blocks of 256 for the ids, a hash tree; tree(value) -> the deep form for its bucket"""
    out, nodes = [], {}
    new = lambda: len(out) + 100

    def add(kind, f):
        out.append((new(), kind, f))
        return out[-1][0]

    def put(tr, branches, leaf, start=0):
        nodes.setdefault((tr, start), {})
        n = nodes[tr, start]
        for b in branches[:-1]:
            n = n.setdefault(b, {})
        n[branches[-1]] = leaf

    def close(tr, start, n=None, d=0):
        n = nodes[tr, start] if n is None else n
        return add(41, {"tree": tr, "depth": start + d, "children": [[b, x if isinstance(x, int) else close(tr, start, x, d + 1)] for b, x in sorted(n.items())]})

    for b in range((len(values) + 255) // 256):
        ids = range(256 * b + 1, min(256 * b + 256, len(values)) + 1)
        one_by_one = [i for i in ids if i in singles]
        blocks, run = [], []
        for i in list(ids) + [None]:
            if i is None or i in singles:
                if run:
                    blocks.append([run[0], len(run), add(59, {"first": run[0], "values": [values[j - 1].hex() for j in run]})])
                run = []
            else:
                run.append(i)
        leaf = add(43, {"first": ids[0], "ids": len(ids), "blocks": blocks,
                        "single": [[i, add(37, {"bytes": values[i - 1].hex()})] for i in one_by_one]})
        put(1, [b >> 16, b >> 8 & 255, b & 255], leaf)
    buckets = {}
    for i, v in enumerate(values, 1):
        if hashed is not None and i not in hashed:
            continue
        buckets.setdefault(fnv1a(v) >> 40, []).append(((fnv1a(v)), i, v))
    for b, l in buckets.items():
        path = [b >> 16, b >> 8 & 255, b & 255]
        l.sort()
        bucket = lambda l, depth, prefix, nxt=0: add(42, {"bucket": b, "depth": depth, "prefix": prefix, "next": nxt,
                                                         "hashes": [x[0] - (1 << 64) if x[0] >> 63 else x[0] for x in l], "ids": [x[1] for x in l]})
        if tree is None:
            put(0, path, bucket(l, 0, 0))
        else:
            for x in l:
                g = xxh3(x[2])
                s = g - (1 << 64) if g >> 63 else g
                k = bucket([x], 8, s, bucket([(x[0] ^ 1, 1, b"")], 8, s) if tree == "next" else 0) if tree != "values" else add(45, {"id": x[1], "height": 1, "left": 0, "right": 0})
                put(0, [g >> 56 - 8 * d & 255 for d in range(8)], k, 3)
            put(0, path, close(0, 3))
            del nodes[0, 3]
    head = {"version": 0, "values": len(values), "hashRoot": close(0, 0), "idRoot": close(1, 0), "generation": 0}
    return [(7, 39, head), *out]


def check_dictionaries_from_id_to_value_and_back(t):
    def store(records):
        s = Store(LEAN, [])
        for r in records:
            s.learn(*r)
        return s, dict((k, f) for k, _, f in records)[7]

    vals = [b"value %d" % i for i in range(300)]
    s, head = store(dictionary(vals, singles=(2, 300)))
    t.same([s.value_of(head, i) for i in (1, 2, 3, 256, 257, 300)], [vals[i - 1] for i in (1, 2, 3, 256, 257, 300)], "ids to values over two buckets")
    t.same([s.id_of(head, v) for v in (vals[0], vals[299], b"other")], [1, 300, None], "values to ids")
    s.check_dictionaries()
    for i in (0, 301):
        t.refused(lambda: s.value_of(head, i), "id", f"id {i}")
    for form in ("bucket", "next", "values"):
        s, head = store(dictionary(vals[:3], tree=form))
        t.same([s.id_of(head, v) for v in vals[:4]], [1, 2, 3, None], f"hash tree below depth 3: {form}")
    # ordered prefix of 16,385 values in 2 + 2 records of the rank table: id i has the position i + 2, the last two ids the first two; 3 values behind it
    p, r = 16385, 2
    l = [b"%06d" % (3 * i) for i in range(p)] + [b"zz", b"b", b"c"]
    recs = dictionary(l, singles=(5,), hashed=range(p + 1, p + 4))
    table = [*range(3, p + 1), 1, 2], [p - 1, p, *range(1, p - 1)]
    halves = [(9000 + 2 * half + i, 61, {"first": 16384 * i + 1, "numbers": table[half][16384 * i:16384 * (i + 1)]}) for half in (0, 1) for i in range(r)]
    seps = [""] + [l[i][:6].hex() for i in range(256, p, 256)]
    f = dict(recs[0][2], orderedPrefix=p, blockIndex=8999, rankTable=9000)
    recs = [(7, 39, f), *recs[1:], *halves, (8999, 60, {"blocks": [[256 * i + 1, x] for i, x in enumerate(seps)]})]
    s, _ = store(recs)
    t.same([s.value_of(f, i) for i in (1, 2, p, p + 1, p + 3)], [l[2], l[3], l[1], b"zz", b"c"], "ids to values with a rank table")
    t.same([s.id_in_prefix(f, x) for x in (l[0], l[4], l[p - 1], b"zz", b"000001", b"")], [p - 1, 3, p - 2, None, None, None], "values to ids in the ordered prefix")
    t.same([s.id_of(f, x) for x in (b"zz", b"c", l[0])], [p + 1, p + 3, None], "values behind the prefix by the hash tree")
    s.check_dictionaries()
    s, _ = store(recs[:-3] + [(9002, 61, dict(halves[2][2], numbers=table[1][1:16384] + [1])), *recs[-2:]])
    t.refused(s.check_dictionaries, "id", "halves of a rank table that differ")
    s, _ = store([x for x in recs if x[0] != 9001])
    t.refused(lambda: s.value_of(f, p), "in no page", "rank table without its second record")
    g = dictionary([b"b", b"a"])
    s, _ = store([(7, 39, dict(g[0][2], orderedPrefix=2, blockIndex=0, rankTable=0)), *g[1:]])
    t.refused(s.check_dictionaries, "ordered prefix", "ordered prefix that does not ascend")
    s, head = store(dictionary(vals[:3]))
    s.learn(7, 36, {"symbols": ["61"]})
    t.same((s.tables[7], s.record(7, (39,))[1]), ([b"a"], head), "the same key in both sub-tries")
    t.refused(lambda: s.learn(7, 36, {"symbols": ["62"]}), "two contents", "two contents of a symbol table")
    s.learn(7, 39, dict(head, values=2))
    t.same(len(s.values[7]), 2, "two versions of a head")
    t.refused(lambda: s.learn(head["idRoot"], 41, {}), "two contents", "two contents of another record")
    t.refused(lambda: s.step(head["idRoot"], 1, 1, 0), "depth", "node of another depth")


# ------------------------------------------------------------------ FMT-203, FMT-216, FMT-253 to FMT-255
def check_codecs_extension_block_dewey_ids_and_columns(t):
    match = h("1f 2a 01 00 2c")
    for tail, what in (("", "without a last token"), ("00", "with the empty token"), ("07", "with a nibble to ignore")):
        t.same(lz77(h("fd 40") + match + h(tail)), b"\x2a" * 64, "LZ77 " + what)
    t.same([lz77(h("fd 00")), lz77(h("fd 00 00")), lz77(h("fd 02 23 61 62"))], [b"", b"", b"ab"], "LZ77 of 0 bytes and of literals")
    for tail in ("00 00", "10 2a", "10"):
        t.refused(lambda: lz77(h("fd 40") + match + h(tail)), "", "LZ77 with " + tail)
    t.refused(lambda: lz77(h("fd 02 20 61 62 00")), "left", "LZ77 with a token behind literals")
    for img, want in (("09 00 02 04 00 00 00 01 02 03 04", h("01020304")), ("09 00 03 40 00 00 00 03 00 00 00 00 ff 40 be", bytes(64)),
                      ("09 00 03 40 00 00 00 05 00 00 00 02 fe 40 fe 40 2a", b"\x2a" * 64), ("09 00 03 40 00 00 00 07 00 00 00 03 fd 40 1f 2a 01 00 2c", b"\x2a" * 64),
                      ("09 00 80 04 05 02 aa bb 01 00 00 00 07", b"\7")):
        t.same(overflow_payload(h(img))[2], want, "overflow page " + img)
    for n in ("03", "05", "7f", "ff ff ff ff ff ff ff ff ff 01"):
        t.refused(lambda: overflow_payload(h("09 00 80" + n + "05 02 aa bb 01 00 00 00 07")), "", "extension block of length " + n)
    for c in (0, 2, 3):
        t.same(codec(c, frame(c, bytes(range(200))), (0, 2, 3)), bytes(range(200)), f"codec {c}")
    t.refused(lambda: codec(5, b"", (0,)), "Zstandard", "codec 5")

    def bits(ds):
        s = ""
        for d in ds:
            s += (f"0{d + 1:07b}" if d < 127 else f"10{d - 127:014b}" if d < 16511 else f"110{d - 16511:021b}" if d < 2113663
                  else f"1110{d - 2113663:028b}" if d < 270549119 else f"1111{d - 270549119:031b}")
        s += "0" * (-len(s) % 8)
        return bytes(int(s[i:i + 8], 2) for i in range(0, len(s), 8))
    big = 270549119
    for ds in ([0, 126, 127, 16510], [16511, 2113662], [2113663, big - 1], [big], [big, 5], [big, 1, big + 2**31 - 1, big], [big] * 3, []):
        t.same(dewey(bits(ds)), ds, f"DeweyID {ds}")
    t.refused(lambda: dewey(h("0400")), "8 zero bits", "DeweyID with a zero byte")
    t.refused(lambda: dewey(h("80")), "inside", "DeweyID cut")

    col = lambda b: column(h(b), 4, [10, 11, 12, 13], Counter(), "column")
    for b, want in (("01 0004", [-1] * 4), ("02 0004 0000000000000007", [7] * 4), ("04 0004 0000000000000007", [7, 8, 9, 10]),
                    ("08 0004 04 06 02 03", [2, 3, 3, 1]),              # -1 + 3, + 1, the same, - 2
                    ("10 0004 02 d1 0d", [11, -1, 13, 6]),              # codes 1, 0, 1, 3
                    ("10 0004 02 a1 ", [11, -1, -1, -1]),               # codes 1, 0, 2, 2: the key before is none
                    ("28 0004 02 00 02 01 02 04 08", [1, 5, 5, 5]), ("30 0004 01 02 01 02 02 02", [9, 10, 10, 10])):
        t.same(col(b), want, "column " + b)
    for b, m in (("01 0003", "entries"), ("01 0004 00", "left"), ("03 0004", "form"), ("09 0004", "form"), ("28 0004 01 00 03 02 02 02", "cover"),
                 ("30 0004 01 01 04 04", "run"), ("28 0004 02 01 00 01 04", "run"), ("08 0004 14 02 02 02", "behind")):
        t.refused(lambda: col(b), m, "column " + b)

    bm = bitmap([1, 3, 4], 1024).hex()
    pc = lambda b: path_column(h(b), Counter())
    far, near = {1: 300, 3: 5, 4: 300}, {1: 21, 3: 5, 4: 21}
    for b, i, want in (("02 2c010000 05000000", "00 01 00", far), ("00 01 02 05000000 2701 0000", "00 01 00", far),
                       ("00 02 02 05000000 27010000 00000000", "00 01 00", far), ("00 00 02 05000000 00 10", "01 00 01", near),
                       ("00 04 02 05000000 00 10", "03 02 01 01 01 02 01", near), ("00 08 02 05000000 00 20", "01 00 01", near),
                       ("00 09 02 05000000 0000 4e02", "01 00 01", far), ("00 0a 02 05000000 00000000 4e020000", "01 00 01", far),
                       ("00 08 02 05000000 10 1f", "00 01 00", {1: 21, 3: 5, 4: 21})):
        t.same(pc(b + "0300" + bm + i), want, "path column " + b)
    for b, m in (("00 08 02 05000000 00 20 0300" + bm + "01 00 02", "index"), ("00 08 02 05000000 00 20 0400" + bm + "01 00 01 00", "slots"),
                 ("00 10 01 05000000 00", "flags"), ("00 03 01 05000000 00", "flags"), ("00 00 00 05000000 0000" + bytes(128).hex(), "without paths"),
                 ("02 05000000 05000000 0000" + bytes(128).hex(), "paths")):
        t.refused(lambda: pc(b), m, "path column " + b[:20])


# ------------------------------------------------------------------ FMT-258, FMT-259, FMT-292 and FMT-293
def check_regions_of_every_encoding(t):
    num = lambda b, r9=None: region_numbers(b, r9, Counter())
    v = [5, 9, -3, 2**40]
    w = (2**40 + 3).bit_length()
    fix = i32(4) + i64(-3, 2**40)
    tags = i32(2) + i32(7, 9) + i32(0, 2) + i32(2, 2) + i64(5, -3) + i64(9, 2**40)
    t.same(num(b"\2\1" + fix + i64(0) + b"\x40" + tags + i64(*v)).values, v, "encoding 2")
    t.same(num(b"\3\1" + fix + i64(-3) + bytes([w]) + tags + lane([x + 3 for x in v], w)).values, v, "encoding 3")
    t.same(num(b"\4\1" + fix + tags + b"\1" + bytes([w]) + uv(4) + i64(-3) + lane([x + 3 for x in v], w)).values, v, "encoding 4")
    st = [zig(-12 - 4), zig(2**40 + 3 + 12)]
    t.same(num(b"\5\1" + fix + tags + b"\1" + bytes([max(st).bit_length()]) + uv(4) + i64(5, 4) + lane(st, max(st).bit_length())).values, v, "encoding 5")
    one_tag = i32(1) + i64(6, 6)
    t.same(num(b"\5\1" + one_tag + i32(1, 7, 0, 1) + i64(6, 6) + b"\1\1" + uv(1) + i64(6, 0)).values, [6], "encoding 5 with one value")
    t.same(num(b"\3\1" + one_tag + i64(6) + b"\0" + i32(1, 7, 0, 1) + i64(6, 6)).values, [6], "encoding 3 of width 0")
    stl = uv(2) + sv(7) + uv(2) + sv(5) + uv(4) + sv(2) + uv(2) + sv(-3) + uv(2**40 + 3)
    bod = lane([0, 4], 3) + lane([0, 2**40 + 3], w)
    t.same(num(b"\6\1" + stl + bod).values, v, "encoding 6")
    t.same(num(b"\7\1" + bod, region_bounds(b"\2\1" + stl, Counter())).values, v, "encoding 7 with version 2")
    r91 = region_bounds(b"\1\1" + i64(-3, 2**40) + i32(2) + i32(7, 9) + i32(2, 2) + i64(5, -3) + i64(9, 2**40), Counter())
    t.same(num(b"\7\1" + bod, r91).values, v, "encoding 7 with version 1")
    t.same(num(b"\6\0" + uv(1) + sv(-1) + uv(2) + sv(1 - 2**63) + uv(M64 - 1) + i64(2**63 - 1, 1 - 2**63)).values, [2**63 - 1, 1 - 2**63], "whole range")
    t.refused(lambda: num(b"\6\0" + uv(1) + sv(-1) + uv(1) + sv(-2**63) + uv(0)), "-2^63", "the number -2^63")
    t.refused(lambda: num(b"\7\1" + bod), "without region 9", "encoding 7 alone")
    for e in (0, 1, 8):
        t.refused(lambda: num(bytes([e, 1]) + fix), "encoding", f"region 0 encoding {e}")

    tx = lambda b: region_texts(b, Counter())
    plain = lambda *x: [(0, y) for y in x]
    e1 = lambda width: b"\1\1" + i32(3) + bytes([width]) + i32(2 - 2**31) + i32(-2**31, 7) + i32(0, 1) + i32(1, 2) + i32(1, 2) + i32(1, 9) + i32(2) + b"xy" + i32(1, -3) + b"a\1bc" + lane([0, 1, 0], width)
    g = tx(e1(1))
    t.same((g.values, g.leftout, g.tags[0][0]), ([(0, b"xy"), (1, b"\1bc"), (0, b"a")], [9], -2**31), "encoding 1 with a left-out tag")
    t.refused(lambda: tx(e1(2)), "width", "encoding 1 with a lane too wide")
    t.refused(lambda: tx(b"\0\1" + i32(0) + b"\1" + i32(1, 4, 0, 0, -1)), "negative", "dictionary of size -1")
    g = tx(b"\2\1\0" + uv(2) + uv(2) + sv(4) + uv(2) + uv(1 | 1 << 1) + sv(3) + uv(3) + uv(2 << 1 | 2 << 3) + sv(20) + sv(-1) + u16(1, 2) + b"abb" + i32(1, 1) + b"pq" + lane([1, 0, 1], 1))
    t.same((g.values, g.leftout), (plain(b"a", b"bb", b"q", b"p", b"q"), [20, 19]), "encoding 2, 2 and 4 bytes, left-out tags")
    g = tx(b"\2\1\0" + uv(2) + uv(0) + sv(4) + uv(2) + uv(7) + uv(1 | 4) + sv(-1) + uv(1) + sv(1) + uv(3) + uv(7 | 2 << 3) + uv(2) + sv(-1) + uv(17) + lane([0, 1], 1) + lane([0, 86400 + 3601], 17) + lane([1, 1, 0], 1))
    t.same(g.values, plain(b"1969-12-31", b"1970-01-01", b"1970-01-02 01:00:00", b"1970-01-02 01:00:00", b"1969-12-31 23:59:59"), "days plain and seconds with a dictionary")
    t.same([civil(x) for x in (-719528, 0, 2932896, -141427, -141428, 11016)], ["0000-01-01", "1970-01-01", "9999-12-31", "1582-10-15", "1582-10-14", "2000-02-29"], "days")
    for d in (2932897, -719529):
        t.refused(lambda: civil(d), "year", f"day {d}")
    gd = lambda ids, lens: b"\2\1\0" + uv(1) + uv(0) + sv(4) + uv(3) + uv(3 << 1 | 2 << 3) + uv(1) + uv(4) + uv(0) + lane(ids, 3) + struct.pack("2b", *lens) + lane([0, 1, 0], 1)
    t.same([(x.key, x.number, x.length, x.entries) for _, x in tx(gd([4, 1], [2, 3])).values], [(1, 4, 2, 4), (1, 1, 3, 4), (1, 4, 2, 4)], "global dictionary")
    for ids, lens, m in (([0, 1], [2, 3], "outside"), ([5, 1], [2, 3], "outside"), ([4, 1], [-2, 3], "below 0")):
        t.refused(lambda: tx(gd(ids, lens)), m, f"global dictionary {ids} {lens}")

    def real(block, n, lo, hi, places=None):
        head = 2 + 8 + 12 + 16 + 8
        return region_reals(b"\1\1" + i32(n, 1, 7, 0, n) + struct.pack("<2d", lo, hi) + i32(head, head + len(block) if places else -1) + block + (u16(*places) if places else b""), Counter())[1][0][2:4]
    t.same(real(b"\1\1\0" + i64(10) + b"\2" + u16(1) + lane([0, 3, 0], 2) + u16(2) + struct.pack("<d", 1e300), 3, 1.0, 1e300), [[("f", 1.0), ("f", 1.3), ("f", 1e300)], None], "encoding 1 with an exception")
    b = [struct.unpack("<Q", struct.pack("<d", x))[0] for x in (1.5, 1.25)]
    t.same(real(b"\2\x30\1\0" + u16(1) + i64(b[0] >> 48) + lane([x & (1 << 48) - 1 for x in b], 48) + u16(1) + u16(b[1] >> 48), 2, 1.25, 1.5, [0, 4]), [[("f", 1.5), ("f", 1.25)], [0, 4]], "encoding 2 with an exception and places")
    t.refused(lambda: real(b"\3\1\1" + i64(10) + b"\0" + u16(0), 1, 1.0, 1.0), "with f", "encoding 3 with f")
    for k in (0, 1, 12, 200):
        t.refused(lambda: region_table(R(i32(1) + bytes([k, 1]) + i32(0) + i32(0), "table"), Counter()), "codec", f"region {k} with codec 1")


# ------------------------------------------------------------------ whole pages
SYM = {7: [b"he", b"llo"]}


def check_template_pages_chunks_types_and_widths(t):
    """slots 2, 3: "hello", compressed in the region; slot 4: true"""
    r = [named(50, 2, 9, 4, text(b"\1\0\1", 1)), named(50, 3, 9, 4, text(b"\1\0\1", 1)), named(48, 4, 9, 5, b"\1")]
    pool = b"".join(bytes([k, 8]) + bytes(o) for k, o, _ in r)
    paths = h("00 08 02 04000000 00 02 0300") + bitmap([2, 3, 4], 1024) + h("00 00 01")
    regs = [(1, b"\0\1" + i32(2) + b"\1" + i32(1, 4, 0, 2, 1) + i32(-3) + b"\1\0\1" + lane([0, 0], 1)),
            (4, b"\1" + i32(9) + u16(3) + bitmap([2, 3, 4], 1024) + bytes(3)), (5, b"\0\1" + i32(1, 1, 5, 0, 1) + b"\1")]
    heap = b"".join(bytes([k, i]) + b"".join(f[:3] + f[5:7]) for i, (k, o, f) in enumerate(r))
    lens = [2 + sum(map(len, f[:3] + f[5:7])) for _, _, f in r]
    front = directory(lens, [x[0] for x in r]) + pool + bytes([0, 1, 2]) + be32(len(paths)) + paths
    kw = dict(tpl=3, sf=0x3c, pool=len(pool), full=sum(9 + sum(map(len, f)) for _, _, f in r), table=7)
    slots = [2, 3, 4]
    types = sv(2) + sv(1) + b"\1" + sv(1) + b"\1"               # both texts are compressed: type 1 by exception

    def build(values=b"\3" + types, names=b"\0", regions=regs, **more):
        return page(slots, front + values + names, heap, regions=regions, **(kw | more))
    read = lambda **more: one(build(**more), tables=SYM)["records"]
    got = read()
    t.same([got[s]["fields"]["value"] for s in "234"], [{"form": 1, "bytes": "010001"}] * 2 + [True], "derived form")
    t.same([got["3"]["fields"][x] for x in ("parent", "right", "left", "name", "path", "previous", "revision")], [1, 4, -1, 9, 4, -1, 1], "fields of slot 3")
    t.same(read(rev=0), got, "page with the revision before that of its records")
    t.same(read(regions=regs + [(12, b"zz"), (12, b""), (255, b"q"), (2, b"1"), (3, b""), (6, b""), (7, b"")]), got, "unknown regions")
    t.same(read(flags=0x80, ext=h("04 05 02 aa bb")), got, "extension block of FMT-203")
    t.same(read(flags=0x80, ext=h("05 01 01 aa 44 00")), got, "extension block with two entries")
    t.refused(lambda: read(flags=0x80, ext=h("02 81 00")), "required", "required extension")
    t.refused(lambda: read(flags=0x80, ext=h("05 05 02 aa bb")), "", "extension block too long")
    t.same(read(flags=0x40, ext=b"\2" + bytes(16)), got, "checksums of older fragments")
    t.refused(lambda: read(flags=0x40, ext=b"\0"), "0 fragments", "empty checksum list")
    chunks = [(2, sum(lens[:2])), (1, lens[2])]
    for a in (0, 2, 3, 4):
        for b in (0, 2, 3, 4):
            t.same(read(chunks=chunks, codecs=(a, b)), got, f"chunks with a symbol table, codecs {a} and {b}")
    t.refused(lambda: read(chunks=chunks, wrong=1), "checksum", "checksum of the sections")
    t.refused(lambda: read(chunks=[(2, sum(lens[:2])), (0, 0), (1, lens[2])]), "chunk of 0", "chunk without records")
    t.refused(lambda: read(chunks=[(2, sum(lens[:2]) + 1), (1, lens[2] - 1)]), "whole records", "record in two chunks")
    for i in range(3):
        t.refused(lambda: read(regions=regs[:i] + regs[i + 1:]), "does not have", f"region {regs[i][0]} missing")
    t.refused(lambda: read(regions=regs + regs[:1]), "twice", "region twice")
    t.refused(lambda: read(table=0), "symbol table", "compressed texts without a table")
    t.refused(lambda: read(table=6), "in no page", "table that is nowhere")
    for i in (2, 3, 5, 6, 10, 16):
        t.refused(lambda: read(index=i), "index type", f"index type {i}")
    # types and widths repeat the region
    width = lambda w: b"\x0b" + types + sv(1) + sv(2) + sv(w)
    t.same(read(values=width(5)), got, "exception that names the right width")
    t.refused(lambda: read(values=width(7)), "width 7", "width of another field")
    t.refused(lambda: read(values=b"\1"), "type 0", "compressed text without its exception")
    t.refused(lambda: read(values=b"\3" + sv(3) + sv(1) + b"\1" + sv(1) + b"\1" + sv(1) + b"\1"), "type 1", "type 1 for true")
    t.refused(lambda: read(values=b"\x11" + types), "flags", "flag of the values that is not named")
    t.refused(lambda: read(names=b"\1" + sv(1) + sv(1) + b"\2"), "width", "name width against the template")
    t.refused(lambda: read(names=b"\2"), "flags", "flag of the names")
    entry = lambda d, ty, w, p: sv(d) + bytes([ty]) + sv(w) + sv(p)
    listed = lambda bool_type, w=5, p=1: dict(values=be32(3) + entry(3, 1, 5, 0) + entry(1, 1, w, p) + entry(1, bool_type, 1, 0), names=be32(3) + bytes([1, 1, 1]), sf=0x1c)
    t.same(read(**listed(0)), got, "listed form: type 0 for true")
    t.refused(lambda: read(**listed(1)), "type 1", "listed form: type 1 for true")
    t.refused(lambda: read(**listed(0, w=6)), "width 6", "listed form: another width")
    t.refused(lambda: read(**listed(0, p=2)), "place", "listed form: place behind the last value")
    # texts of a global dictionary
    g2 = b"\2\1\0" + uv(1) + uv(0) + sv(4) + uv(2) + uv(3 << 1 | 1 << 3) + uv(7) + uv(2) + uv(0) + lane([2], 2) + bytes([5]) + lane([0, 0], 1)
    full = kw["full"] + 2 * 2                                   # "hello" takes 2 bytes more than its compressed form
    img = build(values=b"\1", regions=[(1, g2), *regs[1:]], table=0, full=full)
    t.same([one(img, values=dictionary([b"other", b"hello"]))["records"][s]["fields"]["value"] for s in "23"], [{"form": 0, "bytes": b"hello".hex()}] * 2, "values of a global dictionary")
    t.refused(lambda: one(img, values=dictionary([b"other", b"hallo!"])), "bytes", "length of a value of the dictionary")
    t.refused(lambda: one(img, values=dictionary([b"other"])), "has 1 values", "dictionary with too few values")
    check_every_cut_and_extra_byte(t, build(), dict(tables=SYM), "page with templates")
    check_every_cut_and_extra_byte(t, build(chunks=chunks), dict(tables=SYM), "page in chunks")
    check_every_length_changed_by_one(t, build(), build(chunks=chunks))


def check_array_elements_in_the_text_region(t):
    """tag kind 0; the elements of an array of kind 53 and of one on the page before; none with an array of kind 25"""
    own = 1024
    arr = [nk(5, 1025), nk(-1, 1025), nk(-1, 1025), nk(1026, 1025), nk(1026, 1025), sv(77), nk(0, 1025), sv(-1), sv(1), bytes(8), sv(1), b""]
    el = lambda o, parent, v: [nk(parent, o), nk(-1, o), nk(-1, o), sv(-1), sv(1), text(v)]

    def table(kind, f): return bytes([kind]) + bytes(sum(map(len, f[:i])) for i in range(len(f))) + b"".join(f)

    def img(flag, *tags, kind=53):
        recs = [table(30, el(own, 3, b"a")), table(kind, arr if kind == 53 else arr[:5] + arr[6:]), table(30, el(1026, 1025, b"b"))]
        r1 = b"\2\0" + bytes([flag]) + uv(len(tags)) + uv(0) + b"".join(sv(x) + uv(1) + uv(1) for x in tags) + b"\1a\1b"[:2 * len(tags)]
        r4 = [(4, b"\1" + i32(77) + u16(1) + bitmap([1], 1024) + b"\0")] if kind == 53 else []
        return page([0, 1, 2], directory([len(x) for x in recs], [30, kind, 30]), b"".join(recs), key=1, regions=[(1, r1), *r4])
    both = -2**31, 2**31 + 77
    t.same(sorted(one(img(1, *both))["records"]), ["0", "1", "2"], "elements of arrays by the name of the array")
    t.refused(lambda: one(img(1, -2**31, 2**31 + 78)), "tag", "elements under another name")
    t.refused(lambda: one(img(1, *both, kind=25)), "kind 25", "elements of an array of kind 25")
    t.same(len(one(img(0, kind=25))["records"]), 3, "array of kind 25 without elements in the region")


def check_number_tags_by_the_type(t):
    """a Long that fits an i32 left to region 0"""
    vals = [5, -7, 2**40]
    r = [named(49, 2 + i, 9, 4, b"\3" + sv(v)) for i, v in enumerate(vals)]
    pool = b"".join(bytes([k, 8]) + bytes(o) for k, o, _ in r)
    heap = b"".join(bytes([k, i]) + b"".join(f[:7]) for i, (k, o, f) in enumerate(r))
    front = directory([2 + sum(map(len, f[:7])) for _, _, f in r], [49] * 3) + pool + bytes([0, 1, 2])
    w = (2**40 + 7).bit_length()
    r0 = b"\6\1" + uv(1) + sv(4) + uv(3) + sv(-7) + uv(2**40 + 7) + lane([x + 7 for x in vals], w)

    def tags(section, sf):
        img = page([2, 3, 4], front + section, heap, regions=[(0, r0)], tpl=3, sf=sf, pool=len(pool), full=sum(9 + sum(map(len, f)) for _, _, f in r))
        return [one(img)["records"][s]["fields"]["value"] for s in "234"]
    want = lambda *l: [{"tag": k, "value": str(v)} for k, v in zip(l, vals)]
    exc = lambda *l: b"\3" + sv(len(l)) + b"".join(sv(d) + bytes([k]) for d, k in l)
    t.same(tags(b"\1", 0x28), want(2, 2, 3), "no exception")
    t.same(tags(exc((2, 3)), 0x28), want(2, 3, 3), "exception with number tag 3 for an i32")
    t.same(tags(exc((1, 3), (1, 3)), 0x28), want(3, 3, 3), "two of them")
    listed = lambda *l: be32(3) + b"".join(sv(3 if not i else 1) + bytes([k]) + sv(1 + len(sv(v))) + sv(i) for i, (k, v) in enumerate(zip(l, vals)))
    t.same(tags(listed(3, 2, 3), 8), want(3, 2, 3), "listed form with number tag 3 for an i32")
    t.refused(lambda: tags(exc((3, 2)), 0x28), "type 2", "number tag 2 for a number above i32")
    t.refused(lambda: tags(exc((1, 0)), 0x28), "type 0", "number tag 0 for a number of region 0")


def check_bounds_and_values_of_real_numbers(t):
    """region 11 against the records: decimals 1.5 and 0.25, and a double"""
    down, up = 0.24999999999999997, 1.5000000000000002

    def build(e, lo, hi, base=25, second=b"\5\1\x0f" + sv(1)):
        recs = []
        for own, val in ((2, second), (3, b"\5\1\x19" + sv(2))):
            k, o, f = named(49, own, 9, 4, val)
            recs.append(bytes([k]) + bytes(o) + b"".join(f))
        head = 2 + 8 + 12 + 16 + 8
        r11 = b"\1\1" + i32(2, 1, 4, 0, 2) + struct.pack("<2d", lo, hi) + i32(head, -1) + b"\3" + bytes([e, 0]) + i64(base) + b"\7" + u16(0) + lane([125, 0], 7)
        return page([2, 3], directory([len(x) for x in recs], [49, 49]), b"".join(recs), regions=[(11, r11)])
    t.same(one(build(2, down, up))["records"]["2"]["fields"]["value"], {"tag": 5, "value": "1.5"}, "decimals in region 11")
    t.refused(lambda: one(build(2, 0.25, 1.5)), "bounds", "bounds that are the values themselves")
    t.refused(lambda: one(build(2, down, up, 26)), "where the record has", "other decimals")
    t.refused(lambda: one(build(2, down, up, 25, b"\0" + struct.pack("<d", 1.5))), "a decimal where", "a double in encoding 3")


def check_overflow_references_and_remains(t):
    k_of = lambda kind, own, val: bytes([kind]) + b"".join(named(kind, own, 9, 4, val)[2])

    def tab(kind, own, val, name=9, d=b""):
        k, o, f = named(kind, own, name, 4, val)
        return bytes([k]) + bytes(o) + b"".join(f) + d
    pay = {20: k_of(50, 3, text(b"x" * 2000)), 21: k_of(49, 5, b"\2" + sv(5)), 300: k_of(48, 9, b"\1")}
    more = [(f, b"\x09\0\0" + i32(len(b)) + b) for f, b in pay.items()]
    imgs = dict(more)
    rem = [(3, 50, tab(50, 3, b"\2\0")), (5, 49, tab(49, 5, b"\2" + sv(5))), (9, 48, tab(48, 9, b"\1"))]
    refs = {3: 20, 5: 21, 9: 300}
    for form in (0, 4):
        x = one(page([], b"", b"", refs=refs, kw=2, form=form, remains=rem, imgs=imgs), more=more)
        t.same((x["overflow"], [x["remains"][s]["fields"]["value"] for s in "359"]), ({"3": 20, "5": 21, "9": 300}, ["overflow", {"tag": 2, "value": "5"}, True]), "remains")
    # DeweyIDs: kind 0, and a record with its ID behind it
    d = h("0401")
    x = one(page([], b"", b"", hf=1, refs={3: 20, 5: 21}, form=0, remains=[(3, 0, d + u16(2)), (5, 49, tab(49, 5, b"\x7f", d=d + u16(2)))]), IDS, more)
    t.same((x["remains"]["3"], x["remains"]["5"]["dewey"], x["remains"]["5"]["fields"]["value"]), ({"kind": 0, "dewey": "0401"}, "0401", "overflow"), "remains with DeweyIDs")
    few = lambda **kw: one(page([], b"", b"", **(dict(refs={3: 20}, form=0, remains=rem[:1]) | kw)), more=more)
    t.refused(lambda: few(kw=2), "minimal", "key width too large")
    for form in (1, 2, 3):
        t.refused(lambda: few(form=form), "form", f"hash form {form}")
    t.refused(lambda: few(remains=[(3, 0, d + u16(2))]), "without", "kind 0 in a page without DeweyIDs")
    t.refused(lambda: few(remains=[(3, 50, tab(50, 3, b"\2\0", name=10))]), "overflow page", "remains that disagree")
    t.refused(lambda: few(remains=[(3, 49, tab(50, 3, b"\2\0"))]), "kind 49", "kind in front of another record")
    t.refused(lambda: few(remains=[(4, 50, tab(50, 4, b"\2\0"))]), "without reference", "remains without reference")
    t.refused(lambda: few(regions=[(12, b"")]), "regions", "remains and regions")
    t.refused(lambda: few(refs={3: 22}, remains=()), "not there", "overflow page that is nowhere")
    rec = tab(50, 3, b"\2\0")
    in_page = lambda r: one(page([3], directory([len(rec)], [50]), rec, refs=r, form=0), more=more)
    t.same(in_page({3: 20})["records"]["3"]["fields"]["value"], "overflow", "value on an overflow page")
    t.refused(lambda: in_page({}), "without a reference", "02 00 without a reference")
    typed = [(20, b"\x09\0\2" + i32(len(pay[20])) + pay[20])]
    t.refused(lambda: one(page([], b"", b"", refs={3: 20}, form=0), more=typed), "projection", "record on a typed overflow page")
    check_every_cut_and_extra_byte(t, page([], b"", b"", refs=refs, kw=2, remains=rem, imgs=imgs), dict(more=more), "page with remains")
    recs = {1: b"\5", 5: k_of(49, 5, b"\2" + sv(5))}
    check_every_cut_and_extra_byte(t, raw_page(recs, {1: b"", 5: d}), dict(st=IDS), "raw records with DeweyIDs")


def check_pages_without_records(t):
    img = page([], b"", b"")
    want = one(img)
    t.same(want["records"], {}, "page without records")
    at = img.index(h("02 00 00 00 00 ff 00"))
    t.same(one(img[:at] + h("02 00 00 00 02 fe 00") + img[at + 7:]), want, "its body in the form of the text")
    chunked = page([], b"", b"", chunks=[])
    t.same(one(chunked), want, "in chunks")
    t.refused(lambda: one(page([], b"", b"", chunks=[], codecs=(3, 4))), "decoded of nothing", "sections of 0 bytes with codec 3")
    t.refused(lambda: one(page([], b"", b"", chunks=[], wrong=1)), "checksum", "sections of 0 bytes with a checksum")
    check_every_cut_and_extra_byte(t, img, {}, "empty page")
    check_every_cut_and_extra_byte(t, chunked, {}, "empty page in chunks")


def check_every_cut_and_extra_byte(t, img, kw, what):
    """every cut and a byte more"""
    one(img, **kw)
    for cut in range(len(img)):
        t.refused(lambda: one(img[:cut], **kw), "", f"{what} cut at {cut}")
    for b in (b"\0", b"\xff"):
        t.refused(lambda: one(img + b, **kw), "left", f"byte behind {what}")


def check_every_length_changed_by_one(t, whole, chunked):
    """every length of a frame changed by one (FMT-252)"""
    def change(img, at, what):
        for d in (-1, 1):
            v = int.from_bytes(img[at:at + 4], "little", signed=True) + d
            t.refused(lambda: one(img[:at] + i32(v) + img[at + 4:], tables=SYM), "", f"{what} {d:+d}")
    at = 3 + 1 + 4 + 1 + 32 + 128                   # behind the slot bitmap
    for img, what in ((whole, "in one piece"), (chunked, "in chunks")):
        change(img, at, "records " + what)
        change(img, at + 4, "heap bytes " + what)
        change(img, at + 10, "template bytes " + what)
        change(img, 3 + 6 + 14, "heap end " + what)
    change(whole, at + 14, "stored length")
    body = at + 14 + 1                              # behind the number of the symbol table
    change(chunked, body, "length of the chunked body")
    change(chunked, body + 4, "decoded length of the sections")
    change(chunked, body + 8, "stored length of the sections")
    for i in range(2):
        change(chunked, body + 22 + 21 * i + 4, f"decoded length of chunk {i}")
        change(chunked, body + 22 + 21 * i + 8, f"stored length of chunk {i}")


def run():
    t = Checks()
    for check in (
            check_raw_document_records_of_every_kind,
            check_engine_records_no_store_has,
            check_dictionaries_from_id_to_value_and_back,
            check_codecs_extension_block_dewey_ids_and_columns,
            check_regions_of_every_encoding,
            check_template_pages_chunks_types_and_widths,
            check_array_elements_in_the_text_region,
            check_number_tags_by_the_type,
            check_bounds_and_values_of_real_numbers,
            check_overflow_references_and_remains,
            check_pages_without_records,
    ):
        check(t)
    return t.n


if __name__ == "__main__":
    print(run(), "checks hold")
