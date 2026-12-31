"""XXH3-64 (seed 0, default secret) and CRC32C, written from their public definitions.

The storage format uses XXH3-64 for superblocks, beacons, revision records and page references
(FMT-102 to FMT-107, FMT-202, FMT-249) and CRC32C for overflow pages (FMT-249).
"""

from __future__ import annotations

import struct

_M64 = (1 << 64) - 1
_P32_1, _P32_2, _P32_3 = 0x9E3779B1, 0x85EBCA77, 0xC2B2AE3D
_P64_1, _P64_2, _P64_3 = 0x9E3779B185EBCA87, 0xC2B2AE3D27D4EB4F, 0x165667B19E3779F9
_P64_4, _P64_5 = 0x85EBCA77C2B2AE63, 0x27D4EB2F165667C5
_PMX1, _PMX2 = 0x165667919E3779F9, 0x9FB21C651E98DF25

_SECRET = bytes.fromhex(
    "b8fe6c3923a44bbe7c01812cf721ad1cded46de9839097db7240a4a4b7b3671f"
    "cb79e64eccc0e578825ad07dccff7221b8084674f743248ee03590e6813a264c"
    "3c2852bb91c300cb88d0658b1b532ea371644897a20df94e3819ef46a9deacd8"
    "a8fa763fe39c343ff9dcbbc7c70b4f1d8a51e04bcdb45931c89f7ec9d9787364"
    "eac5ac8334d3ebc3c581a0fffa1363eb170ddd51b7f0da49d316552629d4689e"
    "2b16be587d47a1fc8ff8b8d17ad031ce45cb3a8f95160428afd7fbcabb4b407e"
)


def _u32(b: bytes, i: int) -> int:
    return int.from_bytes(b[i:i + 4], "little")


def _u64(b: bytes, i: int) -> int:
    return int.from_bytes(b[i:i + 8], "little")


def _swap64(v: int) -> int:
    return int.from_bytes(v.to_bytes(8, "little"), "big")


def _fold(a: int, b: int) -> int:
    p = a * b
    return (p & _M64) ^ (p >> 64)


def _avalanche(h: int) -> int:
    h ^= h >> 37
    h = h * _PMX1 & _M64
    return h ^ (h >> 32)


def _avalanche64(h: int) -> int:
    h ^= h >> 33
    h = h * _P64_2 & _M64
    h ^= h >> 29
    h = h * _P64_3 & _M64
    return h ^ (h >> 32)


def _mix16(b: bytes, i: int, s: int) -> int:
    return _fold(_u64(b, i) ^ _u64(_SECRET, s), _u64(b, i + 8) ^ _u64(_SECRET, s + 8))


_LANES = struct.Struct("<8Q")
_STRIPES_PER_BLOCK = (192 - 64) // 8
_KEYS = [_LANES.unpack_from(_SECRET, 8 * i) for i in range(_STRIPES_PER_BLOCK)]
_SCRAMBLE = _LANES.unpack_from(_SECRET, 192 - 64)
_LAST = _LANES.unpack_from(_SECRET, 192 - 64 - 7)


def _accumulate(acc: list, lanes: tuple, key: tuple) -> None:
    for i in range(8):
        v = lanes[i]
        k = v ^ key[i]
        acc[i ^ 1] += v
        acc[i] += (k & 0xFFFFFFFF) * (k >> 32)


def _long(b: bytes) -> int:
    n = len(b)
    acc = [_P32_3, _P64_1, _P64_2, _P64_3, _P64_4, _P32_2, _P64_5, _P32_1]
    block = 64 * _STRIPES_PER_BLOCK
    blocks = (n - 1) // block
    unpack = _LANES.unpack_from
    for start in range(0, blocks * block, block):
        for s in range(_STRIPES_PER_BLOCK):
            _accumulate(acc, unpack(b, start + 64 * s), _KEYS[s])
        for i in range(8):
            a = acc[i] & _M64
            acc[i] = ((a ^ (a >> 47) ^ _SCRAMBLE[i]) * _P32_1) & _M64
    start = blocks * block
    for s in range((n - 1 - start) // 64):
        _accumulate(acc, unpack(b, start + 64 * s), _KEYS[s])
    _accumulate(acc, unpack(b, n - 64), _LAST)
    h = n * _P64_1 & _M64
    for i in range(4):
        h += _fold((acc[2 * i] & _M64) ^ _u64(_SECRET, 11 + 16 * i),
                   (acc[2 * i + 1] & _M64) ^ _u64(_SECRET, 19 + 16 * i))
    return _avalanche(h & _M64)


def xxh3_64(data) -> int:
    """The unseeded XXH3-64 of the bytes."""
    b = bytes(data)
    n = len(b)
    if n > 240:
        return _long(b)
    if n > 128:
        h = n * _P64_1
        for i in range(8):
            h += _mix16(b, 16 * i, 16 * i)
        h = _avalanche(h & _M64)
        for i in range(8, n // 16):
            h += _mix16(b, 16 * i, 16 * (i - 8) + 3)
        h += _mix16(b, n - 16, 136 - 17)
        return _avalanche(h & _M64)
    if n > 16:
        h = n * _P64_1
        for i in range((n - 1) // 32, -1, -1):
            h += _mix16(b, 16 * i, 32 * i) + _mix16(b, n - 16 * (i + 1), 32 * i + 16)
        return _avalanche(h & _M64)
    if n > 8:
        lo = _u64(b, 0) ^ _u64(_SECRET, 24) ^ _u64(_SECRET, 32)
        hi = _u64(b, n - 8) ^ _u64(_SECRET, 40) ^ _u64(_SECRET, 48)
        return _avalanche((n + _swap64(lo) + hi + _fold(lo, hi)) & _M64)
    if n >= 4:
        h = (_u32(b, n - 4) + (_u32(b, 0) << 32)) ^ _u64(_SECRET, 8) ^ _u64(_SECRET, 16)
        h ^= ((h << 49 | h >> 15) & _M64) ^ ((h << 24 | h >> 40) & _M64)
        h = h * _PMX2 & _M64
        h ^= (h >> 35) + n
        h = h * _PMX2 & _M64
        return h ^ (h >> 28)
    if n:
        v = b[0] << 16 | b[n >> 1] << 24 | b[n - 1] | n << 8
        return _avalanche64(v ^ _u32(_SECRET, 0) ^ _u32(_SECRET, 4))
    return _avalanche64(_u64(_SECRET, 56) ^ _u64(_SECRET, 64))


def _crc_table() -> list:
    table = []
    for i in range(256):
        c = i
        for _ in range(8):
            c = c >> 1 ^ 0x82F63B78 if c & 1 else c >> 1
        table.append(c)
    return table


_CRC = _crc_table()


def crc32c(data) -> int:
    """CRC32C (Castagnoli, reflected, initial and final value inverted)."""
    c = 0xFFFFFFFF
    table = _CRC
    for x in bytes(data):
        c = table[(c ^ x) & 0xFF] ^ c >> 8
    return c ^ 0xFFFFFFFF
