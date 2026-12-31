"""Records: FMT-219, FMT-253 (DeweyID), FMT-263, FMT-264, FMT-265."""
import sys
import zlib
from base import Bad, need, R, s64, uvlen, codec

sys.set_int_max_str_digits(0)
HEAD = ["parent", "right", "left"]
KIDS = ["first", "last"]
TABLE = {
    1: HEAD + KIDS + ["path", "prefix", "local", "uri", "previous", "revision", "hash", "children", "descendants", "lists"],
    2: ["parent", "path", "prefix", "local", "uri", "previous", "revision", "value"],
    3: HEAD + ["previous", "revision", "value"],
    7: HEAD + KIDS + ["path", "prefix", "local", "uri", "previous", "revision", "children", "descendants", "value"],
    9: ["first", "last", "children", "descendants", "previous", "revision", "hash"],
    13: ["parent", "path", "prefix", "local", "uri", "previous", "revision", "hash"],
    24: HEAD + KIDS + ["previous", "revision", "hash", "children", "descendants"],
    25: HEAD + KIDS + ["path", "previous", "revision", "hash", "children", "descendants"],
    29: HEAD + ["previous", "revision"],
    48: HEAD + ["name", "path", "previous", "revision", "value"],
    51: HEAD + ["name", "path", "previous", "revision"],
    52: HEAD + KIDS + ["name", "path", "previous", "revision", "hash", "children", "descendants"],
}
for _k in (8, 27, 28, 30):
    TABLE[_k] = TABLE[3]
TABLE[31] = TABLE[9]
TABLE[49] = TABLE[50] = TABLE[48]
TABLE[53] = TABLE[52]

RAW = {
    1: HEAD + KIDS + ["path", "prefix", "local", "uri", "previous", "revision", "children?", "hash?", "descendants?", "lists"],
    2: TABLE[2],
    5: [],
    7: HEAD + KIDS + ["path", "prefix", "local", "uri", "previous", "revision", "children?", "value"],
    9: ["first", "hash?", "descendants?"],
    13: ["parent", "path", "prefix", "local", "uri", "previous", "revision"],
    24: HEAD + KIDS + ["previous", "revision", "children?", "hash?", "descendants?"],
    25: HEAD + KIDS + ["path", "previous", "revision", "children?", "hash?", "descendants?"],
    29: TABLE[29],
    31: ["first", "descendants?"],
    51: TABLE[51],
    52: HEAD + KIDS + ["name", "path", "previous", "revision", "hash?", "children", "descendants?"],
}
for _k in (3, 8, 30, 27, 28):
    RAW[_k] = TABLE[3]
for _k in (48, 49, 50):
    RAW[_k] = TABLE[48]
RAW[53] = RAW[52]

TEXT_KINDS = (2, 3, 7, 8, 30, 50)
XML_TEXT = (2, 3, 7, 8)
NODEKEYS = {"parent", "right", "left", "first", "last", "path"}
ENGINE = {16, 32, 33, 34, 35, 36, 37, 38, 39, 40, 41, 42, 43, 44, 45, 56, 58, 59, 60, 61, 62}


def nodekey(r, own):
    u = r.uv()
    if not u:
        return -1
    u -= 1
    v = s64(own + ((u >> 1) ^ -(u & 1)))
    need(v != -1, f"{r.what}: node key -1 written as a difference")
    return v


def nk_len(v, own):
    if v == -1:
        return 1
    d = v - own
    return uvlen((d << 1 if d >= 0 else (-d << 1) - 1) + 1)


def dec_text(unscaled, scale):
    """Java BigDecimal.toString / Python Decimal.__str__."""
    if scale == 0:
        return str(unscaled)
    sign, d = ("-" if unscaled < 0 else ""), str(abs(unscaled))
    adj = -scale + len(d) - 1
    if scale > 0 and adj >= -6:
        d = d.rjust(scale + 1, "0")
        return f"{sign}{d[:-scale]}.{d[-scale:]}"
    return f"{sign}{d[0]}{'.' + d[1:] if len(d) > 1 else ''}E{adj:+d}"


def big(r):
    n = r.uv()
    need(n > 0, "BigInteger of 0 bytes")
    b = r.take(n)
    v = int.from_bytes(b, "big", signed=True)
    need(n == 1 or not (b[0] == 0 and b[1] < 128 or b[0] == 255 and b[1] > 127), "BigInteger is not minimal")
    return v


def i32sv(r):
    v = r.sv()
    need(-1 << 31 <= v < 1 << 31, f"{r.what}: {v} is no i32")
    return v


def number(r, cov):
    t = r.u8()
    cov[f"number tag {t}"] += 1
    if t == 0:
        return {"tag": 0, "value": repr(r.f64())}
    if t == 1:
        return {"tag": 1, "value": repr(r.f32())}
    if t == 2:
        return {"tag": 2, "value": str(i32sv(r))}
    if t == 3:
        return {"tag": 3, "value": str(r.sv())}
    if t == 4:
        return {"tag": 4, "value": str(big(r))}
    if t == 5:
        u = big(r)
        return {"tag": 5, "value": dec_text(u, i32sv(r))}
    raise Bad(f"{r.what}: number tag {t}")


def value(r, kind, cov, pagetext):
    if kind in (27, 48):
        v = r.u8()
        need(v < 2, f"{r.what}: boolean {v}")
        return v == 1
    if kind in (28, 49):
        if kind == 49 and pagetext is not None and r.left() == 1 and r.d[r.p] == 0x7f:
            r.u8()
            return "overflow"
        return number(r, cov)
    f = r.u8()
    n = r.sv()
    if kind == 50 and f == 2 and pagetext is not None:
        need(n == 0, f"{r.what}: overflow form with length {n}")
        return "overflow"
    need(f < 2, f"{r.what}: text form {f}")
    need(n >= 0, f"{r.what}: text length {n}")
    b = r.take(n)
    cov[f"text form {f} of {'XML' if kind in XML_TEXT else 'JSON'} record"] += 1
    if pagetext is None:
        need(f == 0, f"{r.what}: compressed text on an overflow page")
        utf8(b, r.what)
    else:
        pagetext(f, b, kind in XML_TEXT)
    return {"form": f, "bytes": b.hex()}


def utf8(b, what):
    try:
        b.decode("utf-8")
    except UnicodeDecodeError as e:
        raise Bad(f"{what}: text is no UTF-8: {e}")


def unzlib(b):
    d = zlib.decompressobj()
    try:
        out = d.decompress(b)
    except zlib.error as e:
        raise Bad(f"zlib: {e}")
    need(d.eof and not d.unused_data, "zlib stream does not end with the text")
    return out


def field(name, r, kind, own, cov, pagetext):
    if name in NODEKEYS:
        return nodekey(r, own)
    if name == "value":
        return value(r, kind, cov, pagetext)
    if name == "hash":
        return r.u64()
    if name == "descendants":
        v = r.uv()
        need(v < 1 << 63, "descendants above 2^63 - 1")
        return v
    if name == "children":
        return r.sv()
    if name == "lists":
        out = []
        for _ in range(2):
            n = r.sv()
            need(0 <= n <= r.left(), f"{r.what}: {n} keys in a list")
            out.append([nodekey(r, own) for _ in range(n)])
        return out
    return i32sv(r)


def raw_document(r, kind, own, st, cov, pagetext):
    f = {}
    for n in RAW[kind]:
        if n[-1] == "?":
            n = n[:-1]
            if not st[{"children": "children counts", "hash": "hashes", "descendants": "descendant counts"}[n]]:
                if n == "descendants":
                    f[n] = None
                continue
        f[n] = field(n, r, kind, own, cov, pagetext)
    return f


def dewey(b):
    """FMT-253: check the divisions, return them."""
    n = len(b) * 8
    v = int.from_bytes(b, "big")
    p, out = 0, []

    def bits(k):
        nonlocal p
        need(p + k <= n, "DeweyID ends inside of a division")
        x = v >> (n - p - k) & ((1 << k) - 1)
        p += k
        return x
    while n - p > 7:
        if not bits(1):
            x = bits(7)
            need(x, "DeweyID: 8 zero bits are neither a division nor filling")
            out.append(x - 1)
        elif not bits(1):
            out.append(bits(14) + 127)
        elif not bits(1):
            out.append(bits(21) + 16511)
        elif not bits(1):
            out.append(bits(28) + 2113663)
        else:
            out.append(bits(31) + 270549119)
    need(n == p or bits(n - p) == 0, "DeweyID: filling is not 0")
    return out


# ------------------------------------------------------------------ FMT-265
def blob(r, none=False):
    n = r.i32()
    if none and n == -1:
        return None
    need(n >= 0, f"{r.what}: length {n}")
    return r.take(n)


def roaring(b):
    r = R(b, "RoaringBitmap")
    c = r.u32()
    if c & 0xffff == 12347:
        n = (c >> 16) + 1
        isrun = set(r.bitmap(n))
        offs = n >= 4
    else:
        need(c == 12346, f"RoaringBitmap cookie {c}")
        n, isrun, offs = r.u32(), set(), True
    need(n <= 65536, "RoaringBitmap containers")
    heads = [(r.u16(), r.u16() + 1) for _ in range(n)]
    where = [r.u32() for _ in range(n)] if offs else None
    out = []
    for i, (k, card) in enumerate(heads):
        if where:
            need(where[i] == r.p, "RoaringBitmap offset")
        if i in isrun:
            got = []
            for _ in range(r.u16()):
                a, l = r.u16(), r.u16()
                got += range(a, a + l + 1)
        elif card > 4096:
            got = r.bitmap(65536)
        else:
            got = [r.u16() for _ in range(card)]
        need(len(got) == card, "RoaringBitmap cardinality")
        out += [k << 16 | x for x in got]
    r.done()
    need(all(a < b for a, b in zip(out, out[1:])), "RoaringBitmap order")
    return out


def statistics(r, cov):
    s = {"count": r.i64(), "nulls": r.i64(), "sumLow": r.i64(), "sumHigh": r.i64(), "smallest": r.i64(), "largest": r.i64()}
    for n in ("smallestText", "largestText"):
        b = blob(r, True)
        cov[f"statistics {n} {'none' if b is None else 'there'}"] += 1
        if b is not None:
            utf8(b, n)
        s[n] = None if b is None else b.hex()
    b = blob(r, True)
    need(b is None or len(b) == 2048 and max(b) <= 54, "statistics: estimator")
    cov[f"statistics estimator {'none' if b is None else 'there'}"] += 1
    s["estimator"] = None if b is None else b.hex()
    for n in ("smallestStale", "largestStale"):
        s[n] = flag(r)
    s["fraction"] = repr(r.f64())
    for n in ("sumStale", "hasReal", "countStale"):
        s[n] = flag(r)
    b = blob(r, True)
    cov[f"statistics pages {'none' if b is None else 'there'}"] += 1
    s["pages"] = None if b is None else roaring(b)
    return s


def flag(r):
    v = r.u8()
    need(v < 2, f"{r.what}: flag {v}")
    return v


def packed_history(b):
    r = R(b, "packed history")
    n = r.uv()
    need(n >= 1, "packed history of nothing")
    out = [r.uv()]
    todo, first = n - 1, True
    while todo:
        h = r.u8()
        need(h < 128, "packed history: bit 7 of a head")
        w = h & 31
        if h & 64:
            a, groups = r.u8(), r.u8()
            p, lone = a & 63, a >> 6 & 1
            need(a < 128 and 1 <= p <= 32 and (first or not lone), "packed history: period")
            need(1 <= groups <= 64 and (groups - 1) * 32 < todo, "packed history: groups")
            cover, g = min(todo, 32 * groups), p + lone
            need(g <= 32 and g < cover, "packed history: gaps held")
        else:
            cover = g = min(todo, 32)
            p = None
        if h & 32:
            e, x = r.u8(), r.u8()
            need(1 <= e <= 31 - w and 1 <= x <= g, "packed history: outliers")
        gaps = r.lane(g, w)
        if h & 32:
            last = -1
            for o in r.lane(x, 5 + e):
                need(last < (o & 31) < g and o >> 5, "packed history: outlier")
                last = o & 31
                gaps[last] |= o >> 5 << w
        while len(gaps) < cover:
            gaps.append(gaps[-p])
        for x in gaps:
            out.append(out[-1] + x + 1)
        todo -= cover
        first = False
    r.done()
    need(out[-1] < 1 << 31, "packed history: revision above 2^31 - 1")
    return out


def engine(r, kind, own, st, cov):
    f = {}
    if kind == 16:
        f["parent"] = s64(own - r.varlong())
        f["previous"], f["revision"] = r.i32(), r.i32()
        for n in ("right", "left", "first", "last"):
            f[n] = r.i64()
        need(f["last"] == (-2 if st["document"] == "XML" else -1), f"path node: last {f['last']}, which is not used")
        if st["children counts"]:
            f["children"] = r.i64()
        f["descendants"] = r.uv() if st["descendant counts"] else None
        for n in ("uri", "prefix", "local"):
            f[n] = r.i32()
        need(r.varlong() == 0, "path node: the varlong that is not used is not 0")
        f["pathKind"], f["nodes"], f["level"] = r.u8(), r.uv(), r.i32()
        if st["path statistics"]:
            f["statistics"] = statistics(r, cov)
    elif kind == 32:
        f["key"] = r.i32()
        b = blob(r, True)
        if b is not None:
            utf8(b, "name")
        f["text"] = None if b is None else b.hex()
    elif kind == 33:
        f["count"] = r.uv()
        need(f["count"] < 1 << 63, "count of a name above 2^63 - 1")
    elif kind == 34:
        pass
    elif kind == 35:
        fo, n = r.u8(), r.i32()
        need(fo < 2 and n > 0, f"history: form {fo}, length {n}")
        cov[f"history form {fo}"] += 1
        f["revisions"] = packed_history(r.take(n)) if fo else r.many("i", n)
        need(all(a < b for a, b in zip([-1] + f["revisions"], f["revisions"])), "history not ascending")
    elif kind == 36:
        q = R(blob(r), "symbol table")
        n = q.u8()
        need(n, "symbol table without symbols")
        ls = [q.u8() for _ in range(n)]
        need(all(1 <= x <= 8 for x in ls), "symbol table: length of a symbol")
        f["symbols"] = [q.take(x).hex() for x in ls]
        q.done()
    elif kind in (37, 44):
        f["bytes"] = blob(r).hex()
    elif kind == 38:
        n = r.i32()
        f["hashes"], f["ids"] = r.many("q", n), r.many("i", n)
    elif kind == 39:
        f["version"], f["values"] = r.i32(), r.i32()
        need(f["version"] == 0, f"dictionary head version {f['version']}")
        f["hashRoot"], f["idRoot"], f["generation"] = r.i64(), r.i64(), r.i32()
        cov[f"dictionary head with {r.left()} more bytes"] += 1
        if r.left():
            f["orderedPrefix"], f["blockIndex"], f["rankTable"] = r.i32(), r.i64(), r.i64()
    elif kind == 40:
        f["numbers"] = [r.i64(), r.i32(), r.i32(), r.i64(), r.i64(), r.i32()]
    elif kind == 41:
        f["tree"], f["depth"] = flag(r), r.u8()
        f["children"] = [[r.u8(), r.i64()] for _ in range(r.u16())]
        need(all(a[0] < b[0] for a, b in zip(f["children"], f["children"][1:])), "inner node not ascending")
    elif kind == 42:
        f["bucket"], f["depth"], f["prefix"], f["next"] = r.i32(), r.u8(), r.i64(), r.i64()
        n = r.i32()
        need(1 <= n <= 128, f"hash bucket of {n}")
        f["hashes"], f["ids"] = r.many("q", n), r.many("i", n)
    elif kind == 43:
        f["first"], f["ids"] = r.i32(), r.i32()
        b, v = r.i32(), r.i32()
        need(b >= 0 and v >= 0, "id bucket: counts")
        f["blocks"] = [[r.i32(), r.i32(), r.i64()] for _ in range(b)]
        f["single"] = [[r.i32(), r.i64()] for _ in range(v)]
    elif kind == 45:
        f["id"], f["height"], f["left"], f["right"] = r.i32(), r.i32(), r.i64(), r.i64()
    elif kind == 56:
        need(r.u8() == 1, "vector node version")
        f["node"] = s64(own + r.varlong())
        f["vector"] = [repr(x) for x in r.many("f", r.varlong())]
        m = r.u8()
        need(m <= 30, f"vector node: layer {m}")
        f["layers"] = []
        for _ in range(m + 1):
            n, k, l = r.varlong(), 0, []
            need(0 <= n <= r.left(), "vector node: neighbours")
            for i in range(n):
                d = r.varlong()
                k += d
                need(not i or d > 0, "vector node: neighbours not ascending")
                l.append(k)
            f["layers"].append(l)
        f["previous"], f["removed"] = r.varlong(), flag(r)
    elif kind == 58:
        need(r.u8() == 1, "vector head version")
        f["entry"], f["level"], f["dimension"] = r.i64(), r.varlong(), r.varlong()
        b = r.take(r.varlong())
        utf8(b, "distance")
        f["distance"], f["nodes"], f["previous"] = b.decode(), r.i64(), r.varlong()
    elif kind == 59:
        f["first"] = r.i32()
        n, l = r.i32(), r.i32()
        if n < 0:
            cov["value block coded"] += 1
            n = -n
            dl = r.i32()
            b = codec(3, r.take(l), (3,))
            need(len(b) == dl, "value block: decoded length")
            q, rest = R(b, "value block"), None
        elif l < 0:
            cov["value block shared prefixes"] += 1
            q, rest = r, -l
        else:
            cov["value block plain"] += 1
            q = None
            ends = r.many("i", n)
            b = r.take(l)
            need(all(0 <= x <= y for x, y in zip([0] + ends, ends)) and (ends or [0])[-1] == l, "value block: ends")
            vals = [b[x:y] for x, y in zip([0] + ends, ends)]
        need(1 <= n <= 256, f"value block of {n}")
        if q:
            sh = [q.uv() for _ in range(n)]
            ln = [q.uv() for _ in range(n)]
            need(rest is None or sum(ln) == rest, "value block: length of the rests")
            vals, prev = [], b""
            for a, b in zip(sh, ln):
                need(a <= len(prev), "value block: shared prefix longer than the value before")
                prev = prev[:a] + q.take(b)
                vals.append(prev)
            q.done()
        f["values"] = [v.hex() for v in vals]
    elif kind == 60:
        n = r.i32()
        need(n >= 0, "block index: count")
        k, p = 0, []
        for _ in range(n):
            k += r.uv()
            p.append((k, r.uv()))
        f["blocks"] = [[k, r.take(l).hex()] for k, l in p]
    elif kind == 61:
        f["first"], n, w = r.i32(), r.i32(), r.u8()
        need(n >= 0 and 1 <= w <= 32, "rank table: count or width")
        words = (n * w + 63) // 64 + 1
        b = r.take(8 * words)
        q = R(b, "rank table")
        f["numbers"] = q.lane(n, w)
        need(not any(q.take(q.left())), "rank table: bytes behind the lane are not 0")
    elif kind == 62:
        n = r.i32()
        f["firstRowGroups"] = r.many("q", n)
        f["segments"] = []
        for _ in range(n):
            s = r.i32()
            need(s >= 0, "directory: slots")
            f["segments"].append([[r.many("i", r.i32()), r.i64(), r.i32()] for _ in range(s)])
    else:
        raise Bad(f"record kind {kind} unknown")
    return f


def raw_record(b, own, st, cov, pagetext, where):
    """kind + fields (FMT-264 or FMT-265), to the last byte. Returns (kind, field-set name, fields)."""
    r = R(b, where)
    kind = r.u8()
    r.what = f"{where} kind {kind}"
    cov[f"raw kind {kind} {'overflow' if pagetext is None else 'page'}"] += 1
    if kind in RAW:
        out = "fields", raw_document(r, kind, own, st, cov, pagetext)
    else:
        need(kind in ENGINE, f"{where}: record kind {kind} unknown")
        out = "raw", engine(r, kind, own, st, cov)
    r.done()
    return kind, *out


def table_record(b, own, st, cov, pagetext, where):
    """kind, offsets, fields (page without templates, remains)."""
    r = R(b, where)
    kind = r.u8()
    need(kind in TABLE, f"{where}: kind {kind} has no field table")
    names = TABLE[kind]
    off = [r.u8() for _ in names]
    need(off[0] == 0 and all(x <= y for x, y in zip(off, off[1:])), f"{where}: offsets {off}")
    base = r.p
    f = {}
    for i, n in enumerate(names):
        e = base + off[i + 1] if i + 1 < len(names) else len(b)
        need(base + off[i] <= e <= len(b), f"{where}: field {n} behind the end of the record")
        f[n] = one_field(n, R(b, f"{where} kind {kind} field {n}", base + off[i], e), kind, own, st, cov, pagetext)
    return kind, f


def one_field(n, r, kind, own, st, cov, pagetext):
    if n == "descendants":
        if kind == 7 or not st["descendant counts"]:
            r.done()
            return None
    v = field(n, r, kind, own, cov, pagetext)
    r.done()
    return v
