"""Primitives: byte reader, codecs of FMT-216/252, XXH3-64 (public algorithm, seed 0), CRC32C."""
import struct
from functools import lru_cache

M64 = (1 << 64) - 1
M32 = (1 << 32) - 1


class Bad(Exception):
    pass


def need(cond, msg):
    if not cond:
        raise Bad(msg)


def s64(v):
    v &= M64
    return v - (1 << 64) if v >> 63 else v


def s32(v):
    v &= M32
    return v - (1 << 32) if v >> 31 else v


def unzig(u):
    return (u >> 1) ^ -(u & 1)


def zig(v):
    return ((v << 1) ^ (v >> 63)) & M64


def uvlen(u):
    return max(1, (u.bit_length() + 6) // 7)


def svlen(v):
    return uvlen(zig(v))


class R:
    __slots__ = ("d", "p", "e", "what")

    def __init__(self, d, what, p=0, e=None):
        self.d, self.p, self.e, self.what = d, p, len(d) if e is None else e, what

    def left(self):
        return self.e - self.p

    def take(self, n):
        need(n >= 0, f"{self.what}: negative length {n}")
        need(self.p + n <= self.e, f"{self.what}: {n} bytes wanted at {self.p}, {self.left()} left")
        b = self.d[self.p:self.p + n]
        self.p += n
        return b

    def u8(self):
        return self.take(1)[0]

    def u16(self): return int.from_bytes(self.take(2), "little")
    def u16be(self): return int.from_bytes(self.take(2), "big")
    def i16(self): return int.from_bytes(self.take(2), "little", signed=True)
    def i32(self): return int.from_bytes(self.take(4), "little", signed=True)
    def u32(self): return int.from_bytes(self.take(4), "little")
    def i32be(self): return int.from_bytes(self.take(4), "big", signed=True)
    def u32be(self): return int.from_bytes(self.take(4), "big")
    def i64(self): return int.from_bytes(self.take(8), "little", signed=True)
    def u64(self): return int.from_bytes(self.take(8), "little")
    def i64be(self): return int.from_bytes(self.take(8), "big", signed=True)
    def f32(self): return struct.unpack("<f", self.take(4))[0]
    def f64(self): return struct.unpack("<d", self.take(8))[0]

    def many(self, fmt, n):
        need(n >= 0, f"{self.what}: negative count {n}")
        return list(struct.unpack(f"<{n}{fmt}", self.take(n * struct.calcsize("<" + fmt))))

    def uv(self):
        v = s = 0
        while True:
            b = self.u8()
            v |= (b & 127) << s
            s += 7
            if b < 128:
                need(b or s == 7, f"{self.what}: uvarint not minimal at {self.p}")
                need(v <= M64, f"{self.what}: uvarint above 64 bits")
                return v
            need(s < 70, f"{self.what}: uvarint longer than ten bytes")

    def sv(self):
        return unzig(self.uv())

    def varlong(self):
        return s64(self.uv())

    def bitmap(self, n):
        """n bits; returns the list of set bits."""
        b = self.take((n + 7) // 8)
        v = int.from_bytes(b, "little")
        need(v >> n == 0, f"{self.what}: bits behind the end of a bitmap of {n}")
        return [i for i in range(n) if b[i >> 3] >> (i & 7) & 1]

    def short_bitmap(self):
        n = self.i16()
        need(0 <= n <= 128, f"{self.what}: length {n} of a short bitmap")
        if not n:
            return []
        b = self.take(n)
        need(b[-1], f"{self.what}: last byte of a short bitmap is 0")
        return [i for i in range(8 * n) if b[i >> 3] >> (i & 7) & 1]

    def lane(self, n, w):
        need(0 <= w <= 64, f"{self.what}: lane width {w}")
        b = self.take((n * w + 7) // 8)
        if not w:
            return [0] * n
        if n * w & 7:
            need(b[-1] >> (n * w & 7) == 0, f"{self.what}: unused bits of a lane are not 0")
        m = (1 << w) - 1
        out = []
        for i in range(n):
            a = i * w
            out.append(int.from_bytes(b[a >> 3:(a + w + 7) >> 3], "little") >> (a & 7) & m)
        return out

    def done(self):
        need(self.p == self.e, f"{self.what}: {self.left()} bytes left at {self.p}: {self.d[self.p:self.e][:24].hex()}")


# ------------------------------------------------------------------ codecs
def runs(b, marker, byte_run):
    r = R(b, "run frame")
    need(r.u8() == marker, "run frame: wrong marker")
    size = r.uv()
    out = bytearray()
    while r.left():
        op = r.u8()
        if op < 0x80:
            out += r.take(op + 1)
        elif not byte_run:
            n = op - 0x80 + 2 if op < 0xff else r.uv()
            need(n >= 2, "zero-run below 2")
            need(len(out) + n <= size, "run past the decoded length")
            out += bytes(n)
        elif op < 0xc0:
            out += bytes(op - 0x80 + 2)
        elif op == 0xff:
            raise Bad("byte-run opcode ff")
        elif op == 0xfd:
            n = r.uv()
            need(n >= 2 and len(out) + n <= size, "byte-run count")
            out += bytes(n)
        else:
            n = r.uv() if op == 0xfe else op - 0xc0 + 2
            need(n >= 2 and len(out) + n <= size, "byte-run count")
            v = r.take(1)
            need(v != b"\0", "byte-run repeats 0")
            out += v * n
        need(len(out) <= size, "run frame: more than the decoded length")
    need(len(out) == size, f"run frame: {len(out)} of {size} bytes")
    return bytes(out)


def ext(r, n):
    if n == 15:
        while True:
            b = r.u8()
            n += b
            if b < 255:
                break
    return n


def copy_match(out, dist, n):
    need(0 < dist <= len(out), f"LZ distance {dist} at {len(out)}")
    a = len(out) - dist
    if dist >= n:
        out += out[a:a + n]
    else:
        seg = bytes(out[a:])
        out += (seg * (n // dist + 1))[:n]


def lz77(b):
    """FMT-216: ends with a token without a match; behind a match that ends the output it is empty and may be missing."""
    r = R(b, "LZ77 frame")
    need(r.u8() == 0xfd, "LZ77 frame: wrong marker")
    size = r.uv()
    out = bytearray()
    while True:
        if len(out) == size and not r.left():
            break
        t = r.u8()
        out += r.take(ext(r, t >> 4))
        if len(out) >= size:
            need(len(out) == size, "LZ77: literals past the decoded length")
            break
        dist = r.u16()
        n = ext(r, t & 15) + 4
        need(len(out) + n <= size, "LZ77: match past the decoded length")
        copy_match(out, dist, n)
    r.done()
    return bytes(out)


def lz4(b):
    """Public LZ4 block format, decoded to the end of its input."""
    r = R(b, "LZ4 block")
    out = bytearray()
    while True:
        t = r.u8()
        out += r.take(ext(r, t >> 4))
        if not r.left():
            need(t & 15 == 0, "LZ4: last token has a match length")
            return bytes(out)
        dist = r.u16()
        copy_match(out, dist, ext(r, t & 15) + 4)


def codec(c, b, allowed):
    need(c != 5, "codec 5 is reserved for Zstandard, not supported")
    need(c in allowed, f"codec {c} not allowed here")
    if c == 0:
        return runs(b, 0xff, False)
    if c == 1:
        return lz4(b)
    if c == 2:
        return runs(b, 0xfe, True)
    if c == 3:
        return lz77(b)
    return b


# ------------------------------------------------------------------ XXH3-64
SEC = bytes.fromhex(
    "b8fe6c3923a44bbe7c01812cf721ad1cded46de9839097db7240a4a4b7b3671fcb79e64eccc0e578825ad07dccff7221b8084674f743248ee03590e6813a264c"
    "3c2852bb91c300cb88d0658b1b532ea371644897a20df94e3819ef46a9deacd8a8fa763fe39c343ff9dcbbc7c70b4f1d8a51e04bcdb45931c89f7ec9d9787364ea"
    "c5ac8334d3ebc3c581a0fffa1363eb170ddd51b7f0da49d316552629d4689e2b16be587d47a1fc8ff8b8d17ad031ce45cb3a8f95160428afd7fbcabb4b407e")
P1, P2, P3, P4, P5 = 0x9E3779B185EBCA87, 0xC2B2AE3D27D4EB4F, 0x165667B19E3779F9, 0x85EBCA77C2B2AE63, 0x27D4EB2F165667C5
Q1, Q2, Q3 = 0x9E3779B1, 0x85EBCA77, 0xC2B2AE3D


def _r64(b, o): return int.from_bytes(b[o:o + 8], "little")
def _r32(b, o): return int.from_bytes(b[o:o + 4], "little")


S64 = [_r64(SEC, i) for i in range(185)]


def _fold(a, b):
    v = a * b
    return (v & M64) ^ (v >> 64)


def _av64(h):
    h = (h ^ h >> 33) * P2 & M64
    h = (h ^ h >> 29) * P3 & M64
    return h ^ h >> 32


def _av3(h):
    h &= M64
    h = (h ^ h >> 37) * 0x165667919E3779F9 & M64
    return h ^ h >> 32


def _rotl(v, n): return (v << n | v >> 64 - n) & M64


def _mix(b, o, s): return _fold(_r64(b, o) ^ S64[s], _r64(b, o + 8) ^ S64[s + 8])


@lru_cache(1 << 16)
def xxh3(b):
    n = len(b)
    if n == 0:
        return _av64(S64[56] ^ S64[64])
    if n <= 3:
        v = b[0] << 16 | b[n >> 1] << 24 | b[-1] | n << 8
        return _av64(v ^ _r32(SEC, 0) ^ _r32(SEC, 4))
    if n <= 8:
        h = (_r32(b, n - 4) + (_r32(b, 0) << 32)) ^ S64[8] ^ S64[16]
        h ^= _rotl(h, 49) ^ _rotl(h, 24)
        h = h * 0x9FB21C651E98DF25 & M64
        h ^= (h >> 35) + n
        h = h * 0x9FB21C651E98DF25 & M64
        return h ^ h >> 28
    if n <= 16:
        lo = _r64(b, 0) ^ S64[24] ^ S64[32]
        hi = _r64(b, n - 8) ^ S64[40] ^ S64[48]
        return _av3(n + int.from_bytes(lo.to_bytes(8, "little"), "big") + hi + _fold(lo, hi))
    if n <= 128:
        a = n * P1
        for i in range((n - 1) // 32, -1, -1):
            a += _mix(b, 16 * i, 32 * i) + _mix(b, n - 16 * (i + 1), 32 * i + 16)
        return _av3(a)
    if n <= 240:
        a = n * P1
        for i in range(8):
            a += _mix(b, 16 * i, 16 * i)
        a = _av3(a)
        for i in range(8, n // 16):
            a += _mix(b, 16 * i, 16 * (i - 8) + 3)
        a += _mix(b, n - 16, 119)
        return _av3(a)
    acc = [Q3, P1, P2, P3, P4, Q2, P5, Q1]

    def stripe(o, s):
        vs = struct.unpack_from("<8Q", b, o)
        for i in range(8):
            v = vs[i]
            k = v ^ S64[s + 8 * i]
            acc[i ^ 1] = acc[i ^ 1] + v & M64
            acc[i] = acc[i] + (k & M32) * (k >> 32) & M64
    blocks = (n - 1) // 1024
    for bl in range(blocks):
        for j in range(16):
            stripe(1024 * bl + 64 * j, 8 * j)
        for i in range(8):
            v = acc[i]
            acc[i] = (v ^ v >> 47 ^ S64[128 + 8 * i]) * Q1 & M64
    for j in range((n - 1 - 1024 * blocks) // 64):
        stripe(1024 * blocks + 64 * j, 8 * j)
    stripe(n - 64, 121)
    h = n * P1
    for i in range(4):
        h += _fold(acc[2 * i] ^ S64[11 + 16 * i], acc[2 * i + 1] ^ S64[19 + 16 * i])
    return _av3(h)


def fnv1a(b):
    h = 0xcbf29ce484222325
    for x in b:
        h = (h ^ x) * 0x100000001b3 & M64
    return h


CRC = []
for _i in range(256):
    _c = _i
    for _ in range(8):
        _c = _c >> 1 ^ (0x82F63B78 if _c & 1 else 0)
    CRC.append(_c)


def crc32c(b):
    c = M32
    for x in b:
        c = c >> 8 ^ CRC[(c ^ x) & 255]
    return c ^ M32


# ------------------------------------------------------------------ envelope (FMT-201, FMT-203)
def envelope(r, kind, mask):
    k = r.u8()
    need(k == kind, f"page kind {k}, expected {kind}")
    v = r.u8()
    need(v == 0, f"binary version {v}")
    fl = r.u8()
    need(fl & ~mask == 0, f"unsupported page flags {fl:#x}")
    if fl & 0x80:
        x = R(r.take(r.uv()), "extension block")
        last = -1
        while x.left():
            t = x.u8()
            need(t > last, "extension tags not ascending")
            last = t
            need(not t & 0x80, f"required extension {t:#x} unknown")
            x.take(x.uv())
    return fl


def overflow_payload(img):
    r = R(img, "overflow page")
    fl = envelope(r, 9, 0x83)
    n = r.i32()
    need(n >= 0, "overflow page: negative decoded length")
    if fl & 1:
        st = r.i32()
        need(st > 0, "overflow page: stored length not positive")
        c = r.u8()
        body = codec(c, r.take(st), (0, 2, 3))
        need(len(body) == n, "overflow page: decoded length differs from the frame")
    else:
        c = None
        body = r.take(n)
    r.done()
    return fl, c, body
