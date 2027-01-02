#!/usr/bin/env python3
"""Decoder of record pages by FMT-250 to FMT-259 and FMT-292 to FMT-297 of spec/FMT-disk-format.md.

python3 decoder.py <settings.json> <pages file> <output file>
"""
import json
import os
import struct
import sys
from bisect import bisect_right
from collections import Counter
from decimal import Decimal
from fractions import Fraction
from math import inf, nextafter

from base import Bad, M64, R, codec, crc32c, envelope, fnv1a, need, overflow_payload, s64, svlen, unzig, xxh3
from records import TABLE, dewey, nk_len, one_field, raw_record, table_record, unzlib, utf8
from regions import (ARRAY_BEFORE, Global, bloom_bits, region_booleans, region_bounds, region_filter, region_names,
                     region_numbers, region_objects, region_reals, region_table, region_texts)

INDEX = {1: "document", 4: "path summary", 7: "names", 8: "nodes by DeweyID", 9: "vector index", 15: "value page"}


def column(b, n, own, cov, what):
    """FMT-254; own: list of the keys of the entries."""
    r = R(b, what)
    f, c = r.u8(), r.u16be()
    need(c == n, f"{what}: {c} entries, the page has {n}")
    need(f in (1, 2, 4, 8, 0x10, 0x28, 0x30), f"{what}: form {f:#x}")
    cov[f"key column form {f:#04x}"] += 1

    def runs(limit):
        out = []
        for _ in range(r.uv()):
            v, l = r.u8(), r.uv()
            need(v < limit and 0 < l <= n - len(out), f"{what}: run of {v} x {l}")
            out += [v] * l
        need(len(out) == n, f"{what}: runs cover {len(out)} of {n}")
        return out
    if f == 1:
        out = [-1] * n
    elif f in (2, 4):
        v = r.i64be()
        out = [v + i * (f == 4) for i in range(n)]
    elif f & 8:
        if f == 8:
            bits = set(r.bitmap(n))
            same = [i in bits for i in range(n)]
        else:
            same = runs(2)
        k, out = -1, []
        for s in same:
            if not s:
                k = s64(k + r.sv())
            out.append(k)
    else:
        dist = r.sv()
        codes = r.lane(n, 2) if f == 0x10 else runs(4)
        k, out = -1, []
        for i, c in enumerate(codes):
            if c == 0:
                k = -1
            elif c == 1:
                k = s64(own[i] + dist)
            elif c == 3:
                k = s64(own[i] + r.sv())
            out.append(k)
    r.done()
    return out


def path_column(b, cov):
    """FMT-255: slot -> path."""
    r = R(b, "path column")
    n = r.u8()
    if n:
        cov["path column long form"] += 1
        paths, fl = r.many("i", n), 0
    else:
        fl, n = r.u8(), r.u8()
        need(fl < 16 and fl & 3 < 3, f"path column: flags {fl:#x}")
        need(n, "path column without paths")
        cov[f"path column short form flags {fl:#x}"] += 1
        m = r.i32()
        nums = r.many("BHI"[fl & 3], n)
        paths = []
        for u in nums:
            paths.append(paths[-1] + unzig(u) if fl & 8 and paths else m + u)
        need(min(paths) == m, "path column: smallest path is not m")
    need(len(set(paths)) == n and min(paths) > 0, f"path column: paths {paths}")
    s = r.u16()
    slots = r.bitmap(1024)
    need(len(slots) == s, f"path column: {s} slots, bitmap of {len(slots)}")
    if fl & 4:
        idx, k = [], 0
        for _ in range(r.uv()):
            st, l = r.sv(), r.uv()
            need(0 < l <= s - len(idx), "path column: run")
            for _ in range(l):
                k += st
                idx.append(k)
        need(len(idx) == s, "path column: runs do not cover the slots")
    else:
        idx = r.take(s)
    r.done()
    need(not s or 0 <= min(idx) and max(idx) < n, "path column: index")
    return {a: paths[i] for a, i in zip(slots, idx)}


def exceptions(r, read, n, what):
    c = r.sv()
    need(1 <= c <= n, f"{what}: {c} exceptions of {n}")
    k, out = -1, {}
    for _ in range(c):
        d = r.sv()
        need(d >= 1, f"{what}: distance {d}")
        k += d
        need(k < n, f"{what}: exception for {k} of {n}")
        out[k] = read()
    return out


VALUE_REGION = {48: 5, 49: 0, 50: 1}


class Store:
    """The pages of one store: a list of (frame number, image)."""
    def __init__(self, settings, pages):
        self.st = settings
        self.xml = settings["document"] == "XML"
        self.order = [f for f, _ in pages]
        self.images = dict(pages)
        need(len(self.images) == len(pages), "a frame stands twice in the pages file")
        self.cov = Counter()
        self.tables = {}      # number -> symbols
        self.values = {}      # record key in index 15 -> [(kind, raw fields)], the different ones
        self.payload = {}
        self.plain = {}
        self.dicts = {}
        self.errors = []

    @classmethod
    def load(cls, settings, path):
        with open(path) as f:
            pages = [json.loads(l) for l in f]
        return cls(settings, [(p["frame"], bytes.fromhex(p["image"])) for p in pages])

    # ---- pages of the dictionaries first: tables and values are needed for the texts
    def run(self):
        cov = self.cov
        kinds = Counter(i[0] for i in self.images.values())
        out = {}
        order = []
        for f in self.order:
            b = self.images[f]
            if b[0] == 1:
                try:
                    i = head(b)[5]
                except Bad:
                    i = 0
                order.append((i != 15, f))
            elif b[0] != 9:
                self.errors.append(f"frame {f}: page kind {b[0]}")
        for _, f in sorted(order, key=lambda x: x[0]):
            try:
                out[f] = self.page(f, self.images[f])
            except (Bad, struct.error) as e:
                self.errors.append(f"frame {f}: {e}")
                out[f] = {"frame": f, "error": str(e)}
        used = set(self.payload)
        for f, b in self.images.items():
            if b[0] == 9 and f not in used:
                try:
                    fl, c, _ = overflow_payload(b)
                    cov[f"overflow page no record page refers to, flags {fl:#x} codec {c}"] += 1
                except Bad as e:
                    self.errors.append(f"frame {f}: {e}")
        cov["pages of kind 1"] = kinds[1]
        cov["pages of kind 9"] = kinds[9]
        self.cov = +cov
        return [out[f] for f in self.order if f in out]

    def plaintext(self, f, b, xml, number):
        if f == 0:
            utf8(b, "text")
            return b
        key = b, xml or number
        if key not in self.plain:
            if xml:
                t = unzlib(b)
            else:
                need(number, "compressed text in a page without a symbol table")
                need(number in self.tables, f"symbol table {number} is in no page")
                sy = self.tables[number]
                need(b[:1] == b"\1", f"compressed text does not start with byte 1: {b[:8].hex()}")
                t, i = bytearray(), 1
                while i < len(b):
                    c = b[i]
                    i += 1
                    if c == 255:
                        need(i < len(b), "compressed text ends behind 255")
                        t.append(b[i])
                        i += 1
                        self.cov["text code 255"] += 1
                    else:
                        need(c < len(sy), f"text code {c}, the table has {len(sy)} symbols")
                        t += sy[c]
                t = bytes(t)
            utf8(t, "text")
            self.plain[key] = t
        return self.plain[key]

    # ---- global dictionaries (FMT-297, FMT-307)
    def learn(self, key, kind, f):
        """Records of the value page. Only the head of a dictionary has more than one content (FMT-307, 6);
        the revision of a page does not choose among them (FMT-251)."""
        if kind == 36:                  # sub-trie 0, which has keys of its own
            sy = [bytes.fromhex(x) for x in f["symbols"]]
            need(self.tables.setdefault(key, sy) == sy, f"symbol table {key} has two contents")
            return
        l = self.values.setdefault(key, [])
        if (kind, f) not in l:
            need(not l or kind == l[0][0] == 39, f"record {key} of the value page has two contents")
            l.append((kind, f))

    def record(self, key, kinds):
        need(key, "key 0 where a record of the value page is needed")
        l = self.values.get(key)
        need(l, f"record {key} of the value page is in no page")
        need(l[0][0] in kinds, f"record {key} of the value page has kind {l[0][0]}, not one of {kinds}")
        return l[-1]

    def step(self, key, tree, depth, branch):
        f = self.record(key, (41,))[1]
        need((f["tree"], f["depth"]) == (tree, depth), f"record {key}: node of tree {f['tree']} at depth {f['depth']}, not {tree} at {depth}")
        for b, k in f["children"]:
            if b == branch:
                return k
        return 0

    def ranked(self, head, half, i):
        """an entry of the rank table: half 0 id -> position, half 1 position -> id; the number itself outside of it"""
        p, k = head.get("orderedPrefix", 0), head.get("rankTable", 0)
        need(1 <= i <= head["values"], f"id {i} in a dictionary of {head['values']} values")
        if not k or i > p:
            return i
        n = i - 1 >> 14
        f = self.record(k + half * (p + 16383 >> 14) + n, (61,))[1]
        need(f["first"] == 16384 * n + 1 and len(f["numbers"]) == min(16384, p - 16384 * n), f"rank table {k}: record {n} of half {half}")
        x = f["numbers"][i - f["first"]]
        need(1 <= x <= p, f"rank table {k}: {x} for {i} in a prefix of {p}")
        return x

    def value_of(self, head, i):
        """id -> value"""
        return self.value_at(head, self.ranked(head, 0, i))

    def value_at(self, head, i):
        """position -> value; the records of the tree say id for it"""
        b = i - 1 >> 8
        k = head["idRoot"]
        for d in range(3):
            k = self.step(k, 1, d, b >> 16 - 8 * d & 255)
        f = self.record(k, (43,))[1]
        need(f["first"] == 256 * b + 1 and i < f["first"] + f["ids"] <= 256 * b + 257, f"id bucket {k} does not have the id {i}")
        for first, n, c in f["blocks"]:
            if first <= i < first + n:
                x = self.record(c, (59,))[1]
                need(x["first"] == first and len(x["values"]) == n, f"block {c} is not that of its bucket")
                return bytes.fromhex(x["values"][i - first])
        for a, c in f["single"]:
            if a == i:
                return bytes.fromhex(self.record(c, (37,))[1]["bytes"])
        raise Bad(f"id bucket {k} does not name the id {i}")

    def id_in_prefix(self, head, v):
        """value -> id by a search over the positions of the ordered prefix, None when it is not there"""
        lo, hi = 1, head.get("orderedPrefix", 0)
        if head.get("blockIndex", 0) and hi:
            blocks = self.record(head["blockIndex"], (60,))[1]["blocks"]
            need([x[0] for x in blocks] == list(range(1, hi + 1, 256)) and blocks[0][1] == "", "block index: first positions or first separator")
            seps = [bytes.fromhex(x[1]) for x in blocks]
            need(all(a < b for a, b in zip(seps, seps[1:])), "block index: separators do not ascend")
            lo = blocks[bisect_right(seps, v) - 1][0]
            hi = min(hi, lo + 255)
        while lo <= hi:
            m = lo + hi >> 1
            w = self.value_at(head, m)
            if w == v:
                return self.ranked(head, 1, m)
            lo, hi = (m + 1, hi) if w < v else (lo, m - 1)
        return None

    def id_of(self, head, v):
        """value -> id by the hash tree, None when that does not have it"""
        h, g = fnv1a(v), xxh3(v)
        k = head["hashRoot"]
        for d in range(3):
            k = self.step(k, 0, d, h >> 56 - 8 * d & 255) if k else 0
        if not k:
            return None
        kind, f = self.record(k, (41, 42))
        want = h >> 40, 0, None
        if kind == 41:
            for d in range(8):
                k = self.step(k, 0, 3 + d, g >> 56 - 8 * d & 255) if k else 0
            if not k:
                return None
            kind, f = self.record(k, (42, 45))
            want = None, 8, s64(g)
            self.cov["hash tree below depth 3"] += 1
        while kind == 45:
            w = self.value_of(head, f["id"])
            if w == v:
                return f["id"]
            k = f["left" if v < w else "right"]
            if not k:
                return None
            kind, f = self.record(k, (45,))
        while True:
            need(f["depth"] == want[1] and want[0] in (None, f["bucket"]) and want[2] in (None, f["prefix"]),
                 f"hash bucket {k}: bucket {f['bucket']:#x}, depth {f['depth']}, prefix {f['prefix']}")
            hs = [x & M64 for x in f["hashes"]]
            need(hs == sorted(hs), f"hash bucket {k}: hashes do not ascend")
            for x, i in zip(hs, f["ids"]):
                if x == h and self.value_of(head, i) == v:
                    return i
            k = f["next"]
            if not k:
                return None
            f = self.record(k, (42,))[1]

    def dictionary_value(self, g):
        """the value a page names by the key of a dictionary and an id; an id never changes, so every version of
        the head with enough values will do"""
        if (g.key, g.number) not in self.dicts:
            self.record(g.key, (39,))
            head = max((f for _, f in self.values[g.key]), key=lambda f: f["values"])
            need(head["values"] >= g.entries, f"dictionary {g.key} has {head['values']} values, the page says {g.entries}")
            self.dicts[g.key, g.number] = self.value_of(head, g.number)
        b = self.dicts[g.key, g.number]
        need(len(b) == g.length, f"value {g.number} of dictionary {g.key} has {len(b)} bytes, the page says {g.length}")
        return b

    def check_dictionaries(self):
        """every dictionary of the store in both directions"""
        for k, l in self.values.items():
            for kind, f in l:
                if kind != 39:
                    continue
                self.cov["dictionary heads walked"] += 1
                seen, p, n = set(), f.get("orderedPrefix", 0), f["values"]
                need(0 <= p <= n, f"dictionary {k}: ordered prefix {p} of {n} values")
                for i in range(1, n + 1):
                    v = self.value_of(f, i)
                    seen.add(v)
                    self.cov["dictionary id to value"] += 1
                    if i <= p:
                        need(self.id_in_prefix(f, v) == i, f"dictionary {k}: value of id {i} is not found in the ordered prefix")
                        self.cov["dictionary value to id by the ordered prefix"] += 1
                        if f["rankTable"]:
                            need(self.ranked(f, 1, self.ranked(f, 0, i)) == i, f"dictionary {k}: the halves of the rank table differ for id {i}")
                            self.cov["rank table: id to position and back"] += 1
                    if f["hashRoot"]:
                        j = self.id_of(f, v)
                        need(j == i or j is None and i <= p, f"dictionary {k}: value of id {i} leads to {j}")
                        self.cov["dictionary value to id by the hash tree" + (": not there, in the ordered prefix" if j is None else "")] += 1
                need(len(seen) == n, f"dictionary {k} names a value twice")
                l = [self.value_at(f, i) for i in range(1, p + 1)]
                need(all(a < b for a, b in zip(l, l[1:])), f"dictionary {k}: the ordered prefix does not ascend")
                self.cov["ordered prefixes that ascend"] += p > 0

    def overflow(self, frame):
        need(frame in self.images, f"overflow page {frame} is not there")
        if frame not in self.payload:
            fl, c, b = overflow_payload(self.images[frame])
            need(not fl & 2, f"overflow page {frame} of a record is marked as projection payload")
            self.cov[f"overflow page of a record codec {c}"] += 1
            self.payload[frame] = b
        return self.payload[frame]

    # ------------------------------------------------------------------ one page
    def page(self, frame, img):
        cov, st = self.cov, self.st
        r, fl, older, key, rev, index = head(img)
        cov[f"page flags {fl:#04x}"] += 1
        cov[f"index type {index}"] += 1
        if older:
            cov["page with checksums of older fragments"] += 1
        need(index in INDEX, f"record page with index type {index}")
        h = R(r.take(32), "header")
        hk, hr, hn, hend, hused, hi, hf, salt = h.i64(), h.i32(), h.u16(), h.i32(), h.i32(), h.u8(), h.u8(), h.u64()
        need((hk, hr, hi) == (key, rev, index), f"header names key {hk}, revision {hr}, index {hi}; in front of it {key}, {rev}, {index}")
        need(hf < 8, f"header flags {hf:#x}")
        need(hend == hused, "heap end and heap used differ")
        cov["salt 0" if not salt else "salt"] += 1
        slots = r.bitmap(1024)
        n = len(slots)
        need(r.i32() == n == hn, "numbers of records differ")
        heap_len = r.i32()
        need(heap_len >= 0, "heap bytes negative")
        ntpl = r.u8()
        sf = r.u8() if ntpl else 0
        xf = r.u8() if sf & 0x80 else 0
        need(not sf & 0x40, "structural flag 0x40")
        need(not sf & 0x80 or xf in (1, 2, 3), f"extended flags {xf:#x}")
        need(not sf & 0x20 or sf & 0x18, "flag 0x20 without values and names")
        tplbytes = r.i32()
        need(tplbytes >= 0 and (ntpl or tplbytes == 0), "template bytes")
        need(n or not ntpl, "templates in a page without records")
        for b in range(8):
            if sf >> b & 1:
                cov[f"structural flag {1 << b:#04x}"] += 1
        for b in range(2):
            if xf >> b & 1:
                cov[f"extended flag {1 << b:#04x}"] += 1
        cov["page without templates" if not ntpl else "page with templates"] += 1
        if not n:
            cov["page without records"] += 1

        # body
        if fl & 1:
            table = r.uv()
            sections, heap = chunked(r, n, heap_len, cov)
        else:
            sl, c = r.i32(), r.u8()
            need(sl > 0, f"body: stored length {sl}")
            need(c != 1 or ntpl, "codec 1 in a page without templates")
            cov[f"body codec {c}"] += 1
            body = codec(c, r.take(sl), (0, 1, 2, 3))
            need(len(body) >= heap_len, "body shorter than the heap")
            sections, heap = body[:len(body) - heap_len], body[len(body) - heap_len:]

        regs = region_table(r, cov)

        # overflow references
        oslots = r.short_bitmap()
        need(r.i32() == len(oslots), "number of overflow references")
        refs = {}
        if oslots:
            hform, kw = r.u8(), r.u8()
            need(hform in (0, 4), f"hash form {hform} of the overflow references")
            need(1 <= kw <= 8, f"key width {kw}")
            cov[f"overflow references form {hform} width {kw}"] += 1
            for s in oslots:
                refs[s] = int.from_bytes(r.take(kw), "little")
                need(0 < refs[s] <= ((1 << 63) - 1) // 8, "frame number")
                if hform == 4:
                    c = r.u32be()
                    if refs[s] in self.images:
                        cov["CRC32C of an overflow page " + ("fits its image" if crc32c(self.images[refs[s]]) == c else "differs from its image")] += 1
            need((max(refs.values()).bit_length() + 7) // 8 == kw, "key width is not minimal")
        need(not (hf & 4 and refs), "header flag 4 in a page with overflow references")
        cov[f"header flag 4 {'set' if hf & 4 else 'clear'}, {'with' if refs else 'without'} references"] += 1

        # remains
        remains = {}
        if fl & 2:
            rs = r.short_bitmap()
            need(rs, "remains without slots")
            need(r.i32() == len(rs), "number of remains")
            q = R(r.take(r.i32()), "remains")
            for s in rs:
                k, l = q.u8(), q.i32()
                need(1 <= l <= 1023, f"remains: length {l}")
                need(k == 0 or 48 <= k <= 53, f"remains: kind {k}")
                remains[s] = k, q.take(l)
            q.done()
            need(not regs, "regions in a page with remains")
            need(set(rs) <= set(refs) and not set(rs) & set(slots), "remains: slot without reference or with a record")
        if not fl & 1:
            table = r.i32()
            need(table in (0, -1), f"symbol table field {table}")
            if table:
                table = r.uv()
                need(table, "symbol table 0 behind -1")
        cov["page with a symbol table" if table else "page without a symbol table"] += 1
        r.done()

        def pagetext(f, b, xml):
            self.plaintext(f, b, xml, table)

        ids = bool(hf & 1)
        need(st["DeweyIDs"] or not ids, "header flag 1 in a resource without DeweyIDs")
        if st["DeweyIDs"] and not ids:
            cov["page without DeweyIDs in a resource with them"] += 1

        def tail(b, where):
            """split a DeweyID off"""
            if not ids:
                return b, None
            need(len(b) >= 2, f"{where}: no room for a DeweyID")
            l = int.from_bytes(b[-2:], "little")
            need(l + 2 <= len(b), f"{where}: DeweyID of {l} bytes")
            d = b[len(b) - 2 - l:len(b) - 2]
            cov["DeweyID of 0 bytes" if not l else "DeweyID"] += 1
            for x in dewey(d):
                cov["DeweyID division of " + ("8" if x < 127 else "16" if x < 16511 else "24" if x < 2113663 else "32" if x < 270549119 else "35") + " bits"] += 1
            return b[:len(b) - 2 - l], d.hex()

        # directory
        q = R(sections, "sections")
        directory = []
        pos = 0
        for _ in range(n):
            w = q.u16be()
            directory.append((w & 63, pos, w >> 6))
            pos += w >> 6
        need(pos == heap_len, f"directory adds up to {pos}, heap has {heap_len}")
        own = [key * 1024 + s for s in slots]
        recs = {}
        parsed = {}
        if not ntpl:
            q.done()
            need(hend == heap_len, f"heap end {hend}, heap of {heap_len}")
            for s, o, (dk, p, l) in zip(slots, own, directory):
                where = f"slot {s}"
                b, d = tail(heap[p:p + l], where)
                if dk:
                    need(dk in TABLE, f"{where}: directory kind {dk}")
                    k, f = table_record(b, o, st, cov, pagetext, where)
                    need(k == dk, f"{where}: kind {k}, directory {dk}")
                    cov[f"table kind {k} without templates"] += 1
                    recs[s] = {"kind": k, "dewey": d, "fields": f}
                else:
                    k, name, f = raw_record(b, o, st, cov, pagetext, where)
                    recs[s] = {"kind": k, "dewey": d, name: f}
        else:
            self.templated(q, sf, xf, ntpl, tplbytes, slots, own, directory, heap, regs, recs, tail, pagetext, hend, table)

        # tables and values for later pages
        if index == 15:
            for s, x in recs.items():
                if "raw" in x:
                    self.learn(key * 1024 + s, x["kind"], x["raw"])

        # overflow pages
        oout, over = {}, {}
        for s, f in refs.items():
            o = key * 1024 + s
            k, name, x = raw_record(self.overflow(f), o, st, cov, None, f"overflow page {f} (slot {s})")
            over[s] = k, x
            oout[s] = f
            if index == 15 and name == "raw":
                self.learn(o, k, x)
            if s in recs:
                y = recs[s]
                need(y["kind"] in (49, 50) and y["fields"]["value"] == "overflow", f"slot {s} has a reference and a whole record")
                cov[f"value on an overflow page kind {k}"] += 1
                compare(s, y, k, x)
            elif s not in remains:
                cov["record only on an overflow page"] += 1
        for s, x in recs.items():
            need(x.get("fields", {}).get("value") != "overflow" or s in refs, f"slot {s}: value on an overflow page without a reference")

        # remains
        rout = {}
        for s, (k, b) in remains.items():
            where = f"remains slot {s}"
            if not k:
                need(ids, f"{where}: DeweyID in a page without")
                b, d = tail(b, where)
                need(not b, f"{where}: more than a DeweyID")
                rout[s] = {"kind": 0, "dewey": d}
                cov["remains: DeweyID"] += 1
            else:
                b, d = tail(b, where)
                kk, f = table_record(b, key * 1024 + s, st, cov, pagetext, where)
                need(kk == k, f"{where}: kind {k} and {kk}")
                rout[s] = {"kind": k, "dewey": d, "fields": f}
                cov[f"remains: kind {k} {'value on overflow page' if f.get('value') == 'overflow' else 'whole'}"] += 1
                compare(s, rout[s], *over[s])
        self.check_regions(regs, slots, recs, key, table)
        out = {"frame": frame, "key": key, "revision": rev, "index": index,
               "records": {str(s): recs[s] for s in slots}, "overflow": {str(s): f for s, f in oout.items()},
               "remains": {str(s): x for s, x in rout.items()}}
        return out

    def templated(self, q, sf, xf, ntpl, tplbytes, slots, own, directory, heap, regs, recs, tail, pagetext, hend, table):
        cov, st = self.cov, self.st
        n = len(slots)
        p = R(q.take(tplbytes), "template pool")
        tpl = []
        for _ in range(ntpl):
            k, c = p.u8(), p.u8()
            need(k in TABLE, f"template of kind {k}")
            need(c == len(TABLE[k]), f"template of kind {k} with {c} fields")
            off = list(p.take(c))
            need(off[0] == 0 and all(a <= b for a, b in zip(off, off[1:])), f"template offsets {off}")
            tpl.append((k, off))
        p.done()
        num = q.take(n)
        need(max(num) < ntpl, "template number")
        kinds = []
        for i in range(n):
            need(directory[i][0] == tpl[num[i]][0], f"slot {slots[i]}: directory kind {directory[i][0]}, template {tpl[num[i]][0]}")
            kinds.append(directory[i][0])
        zero = set(q.bitmap(n)) if sf & 1 else set()

        def sized(what):
            return q.take(q.i32be())
        cols = {}
        for name, on in (("parent", sf & 2), ("right", xf & 1), ("left", xf & 2)):
            if on:
                cols[name] = column(sized(name), n, own, cov, f"column {name}")
        paths = path_column(sized("path"), cov) if sf & 4 else {}
        need(set(paths) <= set(slots), "path column names a slot without a record")

        r9 = region_bounds(regs[9], cov) if regs.get(9) is not None else None
        rg = {}
        if 0 in regs:
            rg[0] = region_numbers(regs[0], r9, cov)
        if 1 in regs:
            rg[1] = region_texts(regs[1], cov)
        if 5 in regs:
            rg[5] = region_booleans(regs[5], cov)
        nm = region_names(regs[4]) if 4 in regs else None

        # values section (FMT-256)
        vals = {}       # entry -> (region, place, type or None, width or None)
        listed = not sf & 0x20
        if sf & 8 and listed:
            cov["values listed form"] += 1
            c, s = q.i32be(), -1
            need(0 < c <= n, f"values: number {c}")
            at = {x: i for i, x in enumerate(slots)}
            for _ in range(c):
                d = q.sv()
                need(d > 0, "values: distance")
                s += d
                ty, w, pl = q.u8(), q.sv(), q.sv()
                need(s in at and kinds[at[s]] in VALUE_REGION, f"values: slot {s}")
                vals[at[s]] = (pl, ty, w)
        elif sf & 8:
            cov["values derived form"] += 1
            fl = q.u8()
            need(fl < 16, f"values: flags {fl:#x}")
            for b in range(4):
                if fl >> b & 1:
                    cov[f"values flag {1 << b}"] += 1
            chosen = [i for i in range(n) if kinds[i] in VALUE_REGION] if fl & 1 else q.bitmap(n)
            if not fl & 1:
                cov["values with a bitmap"] += 1
            need(chosen, "values section that names no entry")
            need(all(kinds[i] in VALUE_REGION for i in chosen), "values: entry of another kind")
            m = len(chosen)
            ty = exceptions(q, q.u8, m, "types") if fl & 2 else {}
            pl = exceptions(q, q.sv, m, "places") if fl & 4 else {}
            wi = exceptions(q, q.sv, m, "widths") if fl & 8 else {}
            for j, i in enumerate(chosen):
                vals[i] = (pl.get(j), ty.get(j), wi.get(j))
        for i in vals:
            need(VALUE_REGION[kinds[i]] in rg, f"value of slot {slots[i]} left to region {VALUE_REGION[kinds[i]]}, which the page does not have")

        # names section
        named = {}      # entry -> width
        if sf & 0x10:
            need(nm is not None, "names left to region 4, which the page does not have")
            fused = [i for i in range(n) if 48 <= kinds[i] <= 51]
            for i in fused:
                need(slots[i] in nm, f"slot {slots[i]} has no name in region 4")
            if listed:
                cov["names listed form"] += 1
                need(q.i32be() == len(fused), "names: number")
                named = dict(zip(fused, q.take(len(fused))))
            else:
                cov["names derived form"] += 1
                fl = q.u8()
                need(fl < 2, f"names: flags {fl:#x}")
                ex = exceptions(q, q.u8, len(fused), "name widths") if fl else {}
                if fl:
                    cov["names with exceptions"] += 1
                for j, i in enumerate(fused):
                    named[i] = ex.get(j, svlen(nm[slots[i]]))
        q.done()

        full = 0
        used = Counter()
        for i, s in enumerate(slots):
            k, pos, l = directory[i]
            where = f"slot {s} kind {k}"
            b, d = tail(heap[pos:pos + l], where)
            r = R(b, where)
            need(r.u8() == k, f"{where}: other kind in the heap")
            need(r.u8() == num[i], f"{where}: template number in the heap is not {num[i]}")
            _, off = tpl[num[i]]
            fields = TABLE[k]
            f = {}
            cov[f"table kind {k} with templates"] += 1
            last = len(fields) - 1
            o = own[i]
            vlen = None
            for j, name in enumerate(fields):
                w = off[j + 1] - off[j] if j < last else None
                if name in cols and w:
                    f[name] = cols[name][i]
                    if nk_len(f[name], o) != w:
                        raise Bad(f"{where}: {name} {f[name]} of the column does not have the width {w}")
                elif name == "path" and s in paths:
                    f[name] = paths[s]
                    need(nk_len(paths[s], o) == w, f"{where}: path {paths[s]} of the column does not have the width {w}")
                elif name == "hash" and i in zero:
                    f[name] = 0
                    need(w in (8, None), f"{where}: hash of width {w}")
                    vlen = 8
                elif name == "name" and i in named:
                    f[name] = nm[s]
                    need(named[i] == w == svlen(nm[s]), f"{where}: name {nm[s]} of width {named[i]}, template {w}")
                elif name == "value" and i in vals:
                    f[name] = None      # below: needs name and path
                    rk = VALUE_REGION[k]
                    g = rg[rk]
                    pl, ty, wi = vals[i]
                    if pl is None or not listed:
                        tag = f["path"] if g.tagkind else f["name"]
                        if tag in g.first:
                            dp = g.first[tag][0] + used[k, tag]
                            used[k, tag] += 1
                        else:
                            dp = None
                    if pl is None:
                        need(dp is not None, f"{where}: tag {tag} is not in region {rk}")
                        need(dp < g.first[tag][0] + g.first[tag][1], f"{where}: place {dp} behind the values of tag {tag}")
                        pl = dp
                    elif not listed:
                        cov["place by exception"] += 1
                    need(0 <= pl < len(g.values), f"{where}: place {pl} of {len(g.values)}")
                    f[name], vlen = self.region_value(k, g.values[pl], ty, wi, where, table)
                else:
                    rest = r.left() if w is None else w
                    f[name] = one_field(name, R(r.take(rest), f"{where} field {name}"), k, o, st, cov, pagetext)
                    vlen = rest
                if name == "hash" and k in (1, 9, 13, 24, 25, 31, 52, 53):
                    cov["hash 0 left out" if i in zero else "hash in the heap"] += 1
            r.done()
            need(i not in zero or "hash" in f, f"{where}: zero-hash bit of a kind without a hash")
            full += 1 + len(fields) + off[last] + vlen + (0 if d is None else 2 + len(d) // 2)
            recs[s] = {"kind": k, "dewey": d, "fields": f}
        need(full == hend, f"heap in memory of {hend} bytes, the records make {full}")

    def region_value(self, k, v, ty, wi, where, table):
        """value and width of the field in the heap in memory; only the number tag is not in the region"""
        cov = self.cov
        cov[f"value of kind {k} from its region"] += 1
        expected = 0
        if k == 48:
            t, w, out = 0, 1, v
        elif k == 49:
            expected = 2 if -1 << 31 <= v < 1 << 31 else 3
            t = 3 if ty == 3 else expected
            if t != expected:
                cov["number tag 3 for an i32 by its type"] += 1
            w = 1 + svlen(v)
            out = {"tag": t, "value": str(v)}
        else:
            t, b = v
            if isinstance(b, Global):
                cov["text from a global dictionary"] += 1
                b = self.dictionary_value(b)
            w = 1 + svlen(len(b)) + len(b)
            self.plaintext(t, b, False, table)
            out = {"form": t, "bytes": b.hex()}
        need((expected if ty is None else ty) == t, f"{where}: type {expected if ty is None else ty} where the region gives {t}")
        need(wi in (None, w), f"{where}: width {wi} where the region gives {w}")
        return out, w

    # ------------------------------------------------------------------ regions against records
    def check_regions(self, regs, slots, recs, key, table):
        """what the regions say against the records; a region whose partner is missing is only read"""
        cov = self.cov
        if not regs:
            return
        doc = {s: x for s, x in recs.items() if "fields" in x}
        quiet = Counter()
        r9 = region_bounds(regs[9], quiet) if regs.get(9) is not None else None
        g0 = region_numbers(regs[0], r9, quiet) if 0 in regs else None
        g1 = region_texts(regs[1], quiet) if 1 in regs else None
        g5 = region_booleans(regs[5], quiet) if 5 in regs else None
        nm = region_names(regs[4]) if 4 in regs else None

        def tag(x, g):
            return x["fields"].get("path" if g.tagkind else "name")

        if nm is not None:
            want = {s: x["fields"]["name"] for s, x in doc.items() if 48 <= x["kind"] <= 53}
            need(nm == want, f"region 4 differs from the records in slots {sorted(set(nm.items()) ^ set(want.items()))[:5]}")

        def groups(kind, g, get):
            by = {}
            for s in slots:
                x = recs[s]
                if x["kind"] == kind:
                    v = get(x["fields"]["value"])
                    if v is not None:
                        by.setdefault(tag(x, g), []).append(v)
            return by
        if g0:
            self.same(groups(49, g0, lambda v: int(v["value"]) if v != "overflow" and v["tag"] in (2, 3) and v["value"] != str(-1 << 63) else None), g0, "region 0")
        if g5:
            self.same(groups(48, g5, lambda v: v), g5, "region 5")
        if g1:
            for l in (g1.values, g1.stored):
                l[:] = [(0, self.dictionary_value(b)) if isinstance(b, Global) else (t, b) for t, b in l]
            for t, b in g1.stored:
                self.plaintext(t, b, False, table)
            by = groups(50, g1, lambda v: "overflow" if v == "overflow" else (v["form"], bytes.fromhex(v["bytes"])))
            if g1.arrays:
                for s in slots:
                    x = recs[s]
                    if x["kind"] == 30:
                        p = x["fields"]["parent"] - key * 1024
                        need(p < 0 or p in doc, f"slot {s}: its array is not on the page")
                        need(p < 0 or doc[p]["kind"] == 53, f"region 1 has elements of arrays, slot {s} is one of an array of kind 25")
                        t = ARRAY_BEFORE if p < 0 else tag(doc[p], g1)
                        v = x["fields"]["value"]
                        by.setdefault(t, []).append((v["form"], bytes.fromhex(v["bytes"])))
            self.same(by, g1, "region 1")
        if regs.get(8) is not None:
            x = region_filter(regs[8])
            if x and g1:
                k, n, m, bits = x
                cov[f"region 8 with {k} probes"] += 1
                need(n == len(g1.stored), f"region 8: {n} texts, region 1 has {len(g1.stored)}")
                for _, b in g1.stored:
                    need(bits.issuperset(bloom_bits(b, k, m)), "region 8: a text of region 1 is not in the filter")
        if regs.get(10) is not None:
            x = region_objects(regs[10])
            if x and nm is not None:
                n, sk, c, l = x
                pa = [doc[s]["fields"]["parent"] for s in sorted(nm)]
                need(n == len(pa), "region 10: number of slots")
                need([p < key * 1024 for p in pa] == [True] * sk + [False] * (n - sk), "region 10: skipped slots are not those with a parent before the page")
                seen = {}
                want = [seen.setdefault(p, len(seen)) for p in pa[sk:]]
                need(want == l and len(seen) == c, f"region 10 differs from the parents: {l[:20]} {want[:20]}")
                cov["region 10 compared with the parents"] += 1
        if regs.get(11) is not None:
            x = region_reals(regs[11], cov)
            if x:
                for t, e, v, pl, lo, hi in x[1]:
                    nums = [recs[s]["fields"]["value"] for s in slots if recs[s]["kind"] == 49 and
                            recs[s]["fields"]["path" if x[0] else "name"] == t]
                    real_tag(cov, t, e, v, range(len(v)) if pl is None else pl, lo, hi, nums)

    def same(self, by, g, what):
        """the tags of a region against those of the records; g.leftout only in region 1"""
        got = {t: g.values[a:a + c] for t, a, c in g.tags}
        for t, v in got.items():
            need(by.get(t) == v, f"{what}: values of tag {t} are not those of the records: {str(v)[:120]} / {str(by.get(t))[:120]}")
        if what == "region 1":
            miss = {t for t in by if t not in got}
            need(miss == set(g.leftout), f"{what}: tags {sorted(miss)} are not there, left out are {g.leftout}")
            need(all("overflow" in by[t] for t in miss), f"{what}: left-out tag without a text on an overflow page")
        elif by.keys() - got.keys():
            self.cov[f"{what}: tag of records that it does not have"] += 1
        self.cov[f"{what} compared with the records"] += 1


def real_tag(cov, t, e, v, pl, lo, hi, nums):
    """one tag of region 11 against the numbers of its records"""
    fl, scales = [], []
    for i, y in zip(pl, v):
        need(i < len(nums), f"region 11: place {i} of {len(nums)}")
        z = nums[i]
        need(z != "overflow" and z["tag"] in (0, 1, 5), f"region 11: place {i} is {z}")
        a = float(z["value"])
        need(a == a, "region 11 has a not-a-number")
        if z["tag"] == 5:
            d = Decimal(z["value"]).as_tuple()
            u = int("".join(map(str, d.digits))) * (-1 if d.sign else 1)
            need(0 <= -d.exponent <= 14 and -1 << 63 <= u < 1 << 63, f"region 11 has the decimal {z['value']}")
            scales.append(-d.exponent)
        if y[0] == "f":
            need(struct.pack("<d", a) == struct.pack("<d", y[1]), f"region 11: {y[1]!r} where the record has {z}")
        else:
            need(Fraction(z["value"]) == Fraction(y[1], 10 ** y[2]), f"region 11: {y} where the record has {z}")
            need(z["tag"] == 5, f"region 11: a decimal where the record has {z}")
        cov[f"region 11: number tag {z['tag']} in encoding {e}"] += 1
        fl.append(a)
    if e == 3:
        need(max(scales) == v[0][2], f"region 11: scale {v[0][2]} of tag {t}, the largest of its records is {max(scales)}")
    want = min(fl), max(fl)
    if scales:      # the neighbours of the f64 nearest to the smallest and the largest value
        want = nextafter(want[0], -inf), nextafter(want[1], inf)
    need((lo, hi) == want, f"region 11: bounds {lo} {hi} of tag {t}, by the values {want}")


def head(img):
    """envelope, checksum list, parts 1 to 3"""
    r = R(img, "page")
    fl = envelope(r, 1, 0xC3)
    older = []
    if fl & 0x40:
        c = r.u8()
        need(c, "checksum list of 0 fragments")
        older = [r.take(8) for _ in range(c)]
    key, rev, index = r.uv(), r.i32(), r.u8()
    return r, fl, older, key, rev, index


def chunked(r, n, heap_len, cov):
    q = R(r.take(r.i32()), "chunked body")
    sd, ss, sc, sx = q.i32(), q.i32(), q.u8(), q.u64()
    c = q.u8()
    need(c <= 128, f"{c} chunks")
    rows, at = [], 0
    for _ in range(c):
        a, m = q.u16(), q.u16()
        need(a == at and m > 0, f"chunk of {m} entries from {a}, expected {at}")
        at += m
        rows.append((q.i32(), q.i32(), q.u8(), q.u64(), a, m))
    need(at == n, f"chunks cover {at} of {n} entries")

    def frame(d, s, c, x, what):
        need(d >= 0 and s >= 0, f"{what}: length")
        b = q.take(s)
        need(x == (xxh3(b) if s else 0), f"{what}: checksum {x:#x}, bytes give {xxh3(b):#x}")
        cov[f"{what} codec {c}"] += 1
        if not s:
            cov[f"{what} of 0 stored bytes"] += 1
            need(d == 0 and c == 4, f"{what}: {d} bytes decoded of nothing, codec {c}")
            return b""
        o = codec(c, b, (0, 2, 3, 4))
        need(len(o) == d, f"{what}: decoded length {len(o)}, not {d}")
        return o
    sections = frame(sd, ss, sc, sx, "chunked sections")
    parts = [frame(*x[:4], "chunk") for x in rows]
    q.done()
    heap = b"".join(parts)
    need(len(heap) == heap_len, f"chunks have {len(heap)} bytes, heap {heap_len}")
    # a chunk holds whole records
    need(len(sections) >= 2 * n, "sections shorter than the directory")
    ls = [int.from_bytes(sections[2 * i:2 * i + 2], "big") >> 6 for i in range(n)]
    for x, p in zip(rows, parts):
        need(sum(ls[x[4]:x[4] + x[5]]) == len(p), "chunk does not hold whole records")
    cov[f"chunked body of {'several' if c > 1 else c} chunks"] += 1
    return sections, heap


def compare(s, x, k, y):
    need(x["kind"] == k, f"slot {s}: kind {x['kind']} in the page, {k} on the overflow page")
    for n, v in x["fields"].items():
        if n in y and v != "overflow":
            need(v == y[n], f"slot {s}: {n} is {v} in the page and {y[n]} on the overflow page")


def main():
    if len(sys.argv) != 4:
        sys.exit(__doc__)
    settings = json.load(open(sys.argv[1]))
    name = os.path.basename(sys.argv[2]).removesuffix(".jsonl")
    if name not in settings:
        sys.exit(f"{name} is not in the settings")
    s = Store.load(settings[name], sys.argv[2])
    out = s.run()
    with open(sys.argv[3], "w") as f:
        for x in out:
            f.write(json.dumps(x, separators=(",", ":")) + "\n")
    if s.errors:
        sys.exit("\n".join(s.errors))


if __name__ == "__main__":
    main()
