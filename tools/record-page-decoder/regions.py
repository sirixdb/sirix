"""Regions of a record page: FMT-257 to FMT-259, FMT-292 and FMT-293."""
from base import need, R, s32, s64, xxh3, codec, M64

ARRAY_BEFORE = -(1 << 31)


class Region:
    """tags: list of (tag, first place, count); values in place order."""
    def __init__(self, tagkind, tags, values):
        self.tagkind, self.tags, self.values = tagkind, tags, values
        self.first = {t: (a, n) for t, a, n in tags}
        need(len(self.first) == len(tags), "a tag stands twice in a region")
        need(sum(n for _, _, n in tags) == len(values), "counts of the tags differ from the number of values")


def places(tags, counts):
    out, a = [], 0
    for t, n in zip(tags, counts):
        need(n >= 0, f"tag {t} with count {n}")
        out.append((t, a, n))
        a += n
    return out


def i32tag(t):
    need(-1 << 31 <= t < 1 << 31, f"tag {t} is no i32")
    return t


def tagkind(r, cov, what):
    k = r.u8()
    need(k < 2, f"{what}: tag kind {k}")
    cov[f"{what} tag kind {k}"] += 1
    return k


def short_tags(r):
    n, t, out = r.uv(), 0, []
    need(n <= r.left(), "short list of tags: number")
    for _ in range(n):
        t = i32tag(t + r.sv())
        c, lo, sp = r.uv(), r.sv(), r.uv()
        need(lo + sp < 1 << 63, "short list of tags: largest value above i64")
        need(c <= 1024 * 1024, "short list: count")
        out.append((t, c, lo, lo + sp))
    return out


def fixed_tags(r, t, more="i32"):
    need(0 <= t <= r.left() // 12, f"{r.what}: {t} tags")
    tags, first, cnt = r.many("i", t), r.many("i", t), r.many("i", t)
    p = places(tags, cnt)
    need([x[1] for x in p] == first, f"{r.what}: first places {first} are not the sums of the counts {cnt}")
    return p


def region_bounds(b, cov):
    r = R(b, "region 9")
    v = r.u8()
    need(v in (1, 2), f"region 9: version {v}")
    cov[f"region 9 version {v}"] += 1
    k = tagkind(r, cov, "region 9")
    if v == 2:
        l = short_tags(r)
    else:
        lo, hi, t = r.i64(), r.i64(), r.i32()
        need(0 <= t <= r.left() // 24, "region 9: number of tags")
        tags, c, a, z = r.many("i", t), r.many("i", t), r.many("q", t), r.many("q", t)
        l = list(zip(tags, c, a, z))
        need(not l or lo == min(a) and hi == max(z), "region 9: bounds of the page are not those of the tags")
    r.done()
    return k, l


def region_numbers(b, r9, cov):
    r = R(b, "region 0")
    e = r.u8()
    need(2 <= e <= 7, f"region 0: encoding {e}")
    cov[f"region 0 encoding {e}"] += 1
    k = tagkind(r, cov, "region 0")
    if e >= 6:
        if e == 6:
            l = short_tags(r)
        else:
            need(r9 is not None, "region 0 with encoding 7 without region 9")
            need(r9[0] == k, "regions 0 and 9 with different tag kinds")
            l = r9[1]
        vals = []
        for t, c, lo, hi in l:
            w = (hi - lo).bit_length()
            if w > 56:
                cov["region 0 values themselves (w > 56)"] += 1
                v = r.many("q", c)
            else:
                cov["region 0 lane of width 0" if not w else "region 0 lane of a tag"] += 1
                v = [lo + x for x in r.lane(c, w)]
            vals += v
        p = places([x[0] for x in l], [x[1] for x in l])
    else:
        n, lo, hi = r.i32(), r.i64(), r.i64()
        base, w = (r.i64(), r.u8()) if e < 4 else (None, None)
        t = r.i32()
        p = fixed_tags(r, t)
        a, z = r.many("q", t), r.many("q", t)
        l = [(x[0], x[2], y, q) for x, y, q in zip(p, a, z)]
        if e == 2:
            need(base == 0 and w == 64, f"region 0 encoding 2: base {base}, width {w}")
            vals = r.many("q", n)
        elif e == 3:
            cov[f"region 0 encoding {e} width {w}"] += 1
            vals = [s64(base + x) for x in r.lane(n, w)]
        else:
            need(r.u8() == 1, "region 0: version of the block")
            w = r.u8()
            need(r.uv() == n, "region 0: count of the block")
            cov[f"region 0 encoding {e} width {w}"] += 1
            if e == 4:
                base = r.i64()
                vals = [s64(base + x) for x in r.lane(n, w)]
            else:
                v, d = r.i64(), r.i64()
                need(n > 1 or d == 0, "region 0 encoding 5: first step of one value")
                vals = [v, s64(v + d)][:n]
                for u in r.lane(max(0, n - 2), w):
                    d = s64(d + ((u >> 1) ^ -(u & 1)))
                    vals.append(s64(vals[-1] + d))
        need(len(vals) == n, "region 0: count")
        need(not n or (min(vals), max(vals)) == (lo, hi), "region 0: bounds of the region")
    r.done()
    need(-1 << 63 not in vals, "region 0 has the number -2^63")
    g = Region(k, p, vals)
    for (t, a, c), (_, _, lo, hi) in zip(p, l):
        if c:
            need((min(vals[a:a + c]), max(vals[a:a + c])) == (lo, hi), f"region 0: bounds of tag {t}")
    if r9 is not None and e != 7:
        cov["region 9 beside a region 0 with its own list"] += 1
        need(r9[0] == k and r9[1] == l, "region 9 differs from region 0")
    return g


def civil(days):
    """days since 1970-01-01, proleptic Gregorian."""
    z = days + 719468
    era = z // 146097
    doe = z - era * 146097
    yoe = (doe - doe // 1460 + doe // 36524 - doe // 146096) // 365
    doy = doe - (365 * yoe + yoe // 4 - yoe // 100)
    mp = (5 * doy + 2) // 153
    d = doy - (153 * mp + 2) // 5 + 1
    m = mp + 3 if mp < 10 else mp - 9
    y = yoe + era * 400 + (m <= 2)
    need(0 <= y <= 9999, f"time text of year {y}")
    return f"{y:04d}-{m:02d}-{d:02d}"


def time_text(form, v):
    if form == 1:
        return civil(v).encode()
    d, s = divmod(v, 86400)
    return f"{civil(d)} {s // 3600:02d}:{s // 60 % 60:02d}:{s % 60:02d}".encode()


def stored(r, lens):
    out = []
    for n in lens:
        b = r.take(abs(n))
        need(n >= 0 or b[0] == 1, "region 1: compressed text does not start with byte 1")
        out.append((1 if n < 0 else 0, b))
    return out


class Global:
    """a value of a global dictionary: key of its head, id, number of bytes, entries the page names"""
    def __init__(self, key, number, length, entries):
        self.key, self.number, self.length, self.entries = key, number, length, entries

    def __eq__(self, o):
        return self.__dict__ == o.__dict__


def region_texts(b, cov):
    r = R(b, "region 1")
    e = r.u8()
    need(e <= 2, f"region 1: encoding {e}")
    cov[f"region 1 encoding {e}"] += 1
    k = tagkind(r, cov, "region 1")
    if e < 2:
        n, w, t = r.i32(), r.u8(), r.i32()
        has = t < 0
        if has:
            t += 1 << 31
        need(0 <= t <= r.left() // 16, "region 1: number of tags")
        p = fixed_tags(r, t)
        size = r.many("i", t)
        out = []
        if has:
            c = r.i32()
            need(c > 0, "region 1: empty list of left-out tags")
            out = r.many("i", c)
        dicts = [stored(r, r.many("i", s)) for s in size]
        need(sum(x[2] for x in p) == n, "region 1: number of values")
        nums = r.lane(n, w)
        r.done()
        need(w == max(1, (max(size, default=1) - 1).bit_length()), f"region 1: width {w} for dictionaries of {size}")
        vals = []
        for (t, a, c), d in zip(p, dicts):
            for x in nums[a:a + c]:
                need(x < len(d), f"region 1: entry {x} of a dictionary of {len(d)}")
                vals.append(d[x])
        allstored = [x for d in dicts for x in d]
    else:
        fl = r.u8()
        need(fl < 2, f"region 1: flags {fl}")
        cov[f"region 1 encoding 2 flag {fl}"] += 1
        t, o = r.uv(), r.uv()
        need(t + o <= r.left(), "region 1: number of tags")
        tag, l = 0, []
        for _ in range(t):
            tag = i32tag(tag + r.sv())
            c, f = r.uv(), r.uv()
            code, plain, d = f >> 1 & 3, f & 1, f >> 3
            x = None
            if code < 3:
                cov[f"region 1 length code {code} {'plain' if plain else 'dictionary'}"] += 1
            elif plain:
                tf, base, w = r.uv(), r.sv(), r.uv()
                need(tf & 3 in (1, 2) and tf < 8, f"region 1: time form {tf}")
                need(w <= 64, "region 1: width of times")
                plain = tf >> 2 & 1
                cov[f"region 1 {'days' if tf & 3 == 1 else 'seconds'} {'plain' if plain else 'dictionary'}"] += 1
                x = tf & 3, base, w
            else:
                key, ent, lc = r.uv(), r.uv(), r.uv()
                need(key > 0 and 0 < ent < 1 << 31 and lc < 3, "region 1: global dictionary")
                cov[f"region 1 global dictionary length code {lc}"] += 1
                x = key, ent, lc
            l.append((tag, c, code, plain, d, x, f & 1))
        tag, out = 0, []
        for _ in range(o):
            tag = i32tag(tag + r.sv())
            out.append(tag)
        dicts = []
        for tag, c, code, plain, d, x, tm in l:
            n = c if plain else d
            need(n <= r.left() * 8 + 1024, "region 1: number of texts")
            if code < 3:
                dicts.append(stored(r, r.many("bhi"[code], n)))
            elif tm:
                dicts.append([(0, time_text(x[0], x[1] + v)) for v in r.lane(n, x[2])])
            else:
                nums = r.lane(n, x[1].bit_length())
                need(not n or 1 <= min(nums) and max(nums) <= x[1], f"region 1: number outside of 1 to {x[1]}")
                lens = r.many("bhi"[x[2]], n)
                need(not n or min(lens) >= 0, "region 1: length below 0 of a value of a global dictionary")
                dicts.append([(0, Global(x[0], m, a, x[1])) for m, a in zip(nums, lens)])
        big = [x[4] for x in l if not x[3]]
        total = sum(x[1] for x in l if not x[3])
        nums = r.lane(total, max(1, (max(big) - 1).bit_length())) if big else []
        r.done()
        vals, a = [], 0
        for (tag, c, code, plain, d, x, _), dd in zip(l, dicts):
            if plain:
                vals += dd
            else:
                for m in nums[a:a + c]:
                    need(m < d, f"region 1: entry {m} of a dictionary of {d}")
                    vals.append(dd[m])
                a += c
        p = places([x[0] for x in l], [x[1] for x in l])
        allstored = [x for d in dicts for x in d]
    if out:
        cov[f"region 1 encoding {e} with left-out tags"] += 1
    need(not set(out) & {x[0] for x in p} and len(set(out)) == len(out), "region 1: tag left out and there, or twice")
    g = Region(k, p, vals)
    g.leftout, g.stored, g.arrays = out, allstored, e == 1 or e == 2 and fl == 1
    return g


def region_names(b):
    r = R(b, "region 4")
    n = r.u8()
    need(n, "region 4 without keys")
    keys = r.many("i", n)
    need(len(set(keys)) == n, "region 4: key twice")
    s = r.u16()
    slots = r.bitmap(1024)
    need(len(slots) == s, "region 4: number of slots")
    idx = r.take(s)
    r.done()
    need(not s or max(idx) < n, "region 4: index of a key")
    return {a: keys[i] for a, i in zip(slots, idx)}


def region_booleans(b, cov):
    r = R(b, "region 5")
    e = r.u8()
    need(e == 0, f"region 5: encoding {e}")
    k = tagkind(r, cov, "region 5")
    n, t = r.i32(), r.i32()
    need(n >= 0, "region 5: number of values")
    p = fixed_tags(r, t)
    v = set(r.bitmap(n))
    r.done()
    return Region(k, p, [i in v for i in range(n)])


def region_filter(b):
    r = R(b, "region 8")
    v, k, n, m = r.u8(), r.u8(), r.i32(), r.i32()
    if v != 1:
        return None
    need(m >= 0 and m % 8 == 0 and n >= 0, f"region 8: {n} texts, {m} bits")
    bits = set(r.bitmap(m))
    r.done()
    return k, n, m, bits


def bloom_bits(b, k, m):
    h = xxh3(b)
    a, c = s32(h), s32(h >> 32 | 1)
    return [s32(a + i * c) % m for i in range(k)]


def region_objects(b):
    r = R(b, "region 10")
    if r.u8() != 1:
        return None
    n, q, c, w = r.u16(), r.u16(), r.u16(), r.u8()
    need(q <= n and w == (0 if c <= 1 else (c - 1).bit_length()), f"region 10: n {n}, skipped {q}, objects {c}, width {w}")
    l = r.lane(n - q, w)
    r.done()
    need(not l or max(l) < c, "region 10: number of an object")
    return n, q, c, l


def region_reals(b, cov):
    """Returns tag kind and [(tag, encoding, [(kind, value)], places or None, lower, upper bound)]."""
    r = R(b, "region 11")
    if r.u8() != 1:
        return None
    k = tagkind(r, cov, "region 11")
    n, t = r.i32(), r.i32()
    p = fixed_tags(r, t)
    lo, hi = r.many("d", t), r.many("d", t)
    bl, pl = r.many("i", t), r.many("i", t)
    need(sum(x[2] for x in p) == n, "region 11: number of values")
    out = []
    for i, (tag, _, c) in enumerate(p):
        need(bl[i] == r.p, f"region 11: block of tag {tag} at {r.p}, not {bl[i]}")
        e = r.u8()
        cov[f"region 11 encoding {e}"] += 1
        if e == 0:
            v = [("f", x) for x in r.many("d", c)]
        elif e in (1, 3):
            ee, f, base, w, x = r.u8(), r.u8(), r.i64(), r.u8(), r.u16()
            need(e == 1 or f == 0 and x == 0, "region 11 encoding 3 with f or exceptions")
            num = [s64(base + y) for y in r.lane(c, w)]
            if e == 3:
                v = [("d", y, ee) for y in num]
            else:
                pos = r.many("H", x)
                exc = r.many("d", x)
                v = [("f", float(y) * float(10 ** f) / float(10 ** ee)) for y in num]
                if x:
                    cov["region 11 encoding 1 exceptions"] += 1
                for a, y in zip(pos, exc):
                    need(a < c, "region 11: position of an exception")
                    v[a] = ("f", y)
        elif e == 2:
            s, d, w, x = r.u8(), r.u8(), r.u8(), r.u16()
            ent = r.many("q", d)
            codes, right = r.lane(c, w), r.lane(c, s)
            pos, le = r.many("H", x), r.many("H", x)
            if x:
                cov["region 11 encoding 2 exceptions"] += 1
            ex = dict(zip(pos, le))
            need(len(ex) == x and all(a < c for a in ex), "region 11: positions of exceptions")
            v = []
            for a in range(c):
                need(a in ex or codes[a] < d, "region 11: code")
                l = ex[a] if a in ex else ent[codes[a]]
                bits = (l << s | right[a]) & M64
                v.append(("f", R(bits.to_bytes(8, "little"), "").f64()))
        else:
            need(False, f"region 11: encoding {e}")
        out.append([tag, e, v, None, lo[i], hi[i]])
    for i, (tag, _, c) in enumerate(p):
        if pl[i] != -1:
            need(pl[i] == r.p, f"region 11: places of tag {tag} at {r.p}, not {pl[i]}")
            out[i][3] = r.many("H", c)
        cov[f"region 11 {'without' if pl[i] == -1 else 'with'} places"] += 1
    r.done()
    return k, out


KNOWN = {0, 1, 4, 5, 8, 9, 10, 11, 2, 3, 6, 7}


def region_table(r, cov):
    n = r.i32()
    need(0 <= n <= 1000, f"region table: {n} regions")
    out = {}
    cov["region table empty" if not n else "region table"] += 1
    for _ in range(n):
        k, c, l = r.u8(), r.u8(), r.i32()
        need(c in (0, 3), "codec 5 is reserved for Zstandard, not supported" if c == 5 else f"region {k}: codec {c}")
        need(l >= 0, f"region {k}: length {l}")
        need(k not in out or k not in KNOWN, f"region {k} stands there twice")
        st = r.take(l if c == 0 else r.i32())
        cov[f"region kind {k}"] += 1
        cov[f"region codec {c}"] += 1
        if k > 11 or k in (2, 3, 6, 7):
            out[k] = None
            continue
        b = codec(c, st, (3,)) if c else st
        need(len(b) == l, f"region {k}: decoded length {len(b)}, not {l}")
        out[k] = b
    return out
