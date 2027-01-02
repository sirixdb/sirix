"""The byte handlers of a resource, undone: deflate, LZ4 and the encrypted stream.

FMT-298 to FMT-300. The stream is Tink's streaming AES-CTR-HMAC; its key set lies in the clear in
``encryption/encryptionKey.json``.
"""

from __future__ import annotations

import base64
import hashlib
import hmac
import json
import os
import zlib

from codecs_page import lz4_block
from wire import Cursor, require


def deflate(raw: bytes) -> bytes:
    d = zlib.decompressobj()
    out = d.decompress(raw) + d.flush()
    require(d.eof and not d.unused_data, "bytes behind a deflate stream")
    return out


def lz4(raw: bytes) -> bytes:
    """[length:i32]: positive, the length of the bytes in front of the codec; negative, the bytes as they are."""
    c = Cursor(raw)
    n = c.i32()
    require(n != 0, "an LZ4 frame of nothing")
    if n > 0:
        return lz4_block(c.take(c.left()), n)
    out = c.take(-n)
    c.finish("an LZ4 frame")
    return out


def _double(x: int) -> int:
    return (x << 1 ^ (0x1B if x & 0x80 else 0)) & 0xFF


def _sbox() -> list:
    box, p, q = [0] * 256, 1, 1
    while True:
        p ^= _double(p)
        q ^= q << 1
        q ^= q << 2
        q ^= q << 4
        q &= 0xFF
        if q & 0x80:
            q ^= 0x09
        x = q ^ (q << 1 | q >> 7) ^ (q << 2 | q >> 6) ^ (q << 3 | q >> 5) ^ (q << 4 | q >> 4)
        box[p] = (x ^ 0x63) & 0xFF
        if p == 1:
            break
    box[0] = 0x63
    return box


_S = _sbox()
_S2 = [_double(x) for x in _S]


def _schedule(key: bytes) -> list:
    n = len(key) // 4
    words = [key[4 * i:4 * i + 4] for i in range(n)]
    round_constant = 1
    for i in range(n, 4 * (n + 7)):
        w = words[-1]
        if i % n == 0:
            w = bytes(_S[x] for x in w[1:] + w[:1])
            w = bytes((w[0] ^ round_constant,)) + w[1:]
            round_constant = _double(round_constant)
        elif n > 6 and i % n == 4:
            w = bytes(_S[x] for x in w)
        words.append(bytes(a ^ b for a, b in zip(words[i - n], w)))
    return [b"".join(words[i:i + 4]) for i in range(0, len(words), 4)]


def _block(keys: list, block: bytes) -> bytes:
    s = [a ^ b for a, b in zip(block, keys[0])]
    for key in keys[1:-1]:
        t = []
        for col in range(0, 16, 4):
            a, b, c, d = s[col], s[(col + 5) % 16], s[(col + 10) % 16], s[(col + 15) % 16]
            sa, sb, sc, sd = _S[a], _S[b], _S[c], _S[d]
            t += [_S2[a] ^ _S2[b] ^ sb ^ sc ^ sd, sa ^ _S2[b] ^ _S2[c] ^ sc ^ sd,
                  sa ^ sb ^ _S2[c] ^ _S2[d] ^ sd, _S2[a] ^ sa ^ sb ^ sc ^ _S2[d]]
        s = [x ^ k for x, k in zip(t, key)]
    return bytes(_S[s[(i + 4 * (i % 4)) % 16]] ^ keys[-1][i] for i in range(16))


def _proto(raw: bytes) -> dict:
    c, out = Cursor(raw), {}
    while c.left():
        tag = c.uvarint()
        require(tag & 7 in (0, 2), "a field of the key that is not expected")
        out[tag >> 3] = c.uvarint() if tag & 7 == 0 else c.take(c.uvarint())
    return out


class Decryptor:
    def __init__(self, directory: str):
        with open(os.path.join(directory, "encryption", "encryptionKey.json"), encoding="utf-8") as f:
            keys = json.load(f)["key"]
        require(len(keys) == 1, "more than one key")
        data = keys[0]["keyData"]
        require(data["typeUrl"].endswith("AesCtrHmacStreamingKey"), f"a key of type {data['typeUrl']}")
        key = _proto(base64.b64decode(data["value"]))
        self.key = key[3]
        parameters = _proto(key[2])
        self.segment, self.size = parameters[1], parameters[2]
        mac = _proto(parameters[4])
        require(parameters[3] == mac[1] == 3, "a hash that is not SHA-256")
        self.tag = mac[2]

    def __call__(self, raw: bytes) -> bytes:
        c = Cursor(raw)
        header = c.u8()
        require(header == 1 + self.size + 7, "an encrypted stream with another head")
        salt, prefix = c.take(self.size), c.take(7)
        extracted = hmac.digest(salt, self.key, "sha256")
        derived, last, i = b"", b"", 1
        while len(derived) < self.size + 32:
            last = hmac.digest(extracted, last + bytes((i,)), "sha256")
            derived += last
            i += 1
        aes, mac = _schedule(derived[:self.size]), derived[self.size:self.size + 32]
        out, number = [], 0
        room = self.segment - header
        while True:
            part = c.take(min(room, c.left()))
            require(len(part) >= self.tag, "a segment shorter than its tag")
            body, tag = part[:-self.tag], part[-self.tag:]
            nonce = prefix + number.to_bytes(4, "big") + bytes((c.left() == 0,)) + bytes(4)
            require(hmac.digest(mac, nonce + body, hashlib.sha256)[:self.tag] == tag, "a segment that was changed")
            start = int.from_bytes(nonce, "big")
            stream = b"".join(_block(aes, (start + i).to_bytes(16, "big")) for i in range((len(body) + 15) // 16))
            out.append(bytes(a ^ b for a, b in zip(body, stream)))
            if not c.left():
                return b"".join(out)
            number += 1
            room = self.segment


def pipeline(names: list, directory: str) -> list:
    """The functions that undo the handlers, in the order in which they are applied (FMT-298).

    The first name of a list of streams is the outermost on disk. A list of LZ4 frames is the other way round, which
    changes nothing, because every one of them is an LZ4 frame.
    """
    require("lz4" not in names or set(names) == {"lz4"}, "LZ4 frames together with a stream")
    out = []
    for name in names:
        require(name in ("deflate", "lz4", "encryptor"), f"unknown byte handler {name}")
        out.append({"deflate": deflate, "lz4": lz4}.get(name) or Decryptor(directory))
    return out
