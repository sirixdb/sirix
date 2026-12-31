"""Byte handlers (FMT-266, FMT-267) on frames written here, with the writer's side of the public formats."""
import base64
import hashlib
import hmac
import json
import os
import sys
import tempfile
import unittest
import zlib

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))

from pipeline import _block, _schedule, pipeline  # noqa: E402
from wire import FormatError  # noqa: E402

KEY = bytes(range(32))
SALT = bytes(range(100, 132))
PREFIX = b"prefix7"


def key_file(directory: str) -> None:
    message = b"\x12\x0d" + b"\x08\x80\x20\x10\x20\x18\x03\x22\x04\x08\x03\x10\x20" + b"\x1a\x20" + KEY
    key = {"typeUrl": "type.googleapis.com/google.crypto.tink.AesCtrHmacStreamingKey",
           "value": base64.b64encode(message).decode("ascii"), "keyMaterialType": "SYMMETRIC"}
    os.mkdir(os.path.join(directory, "encryption"))
    with open(os.path.join(directory, "encryption", "encryptionKey.json"), "w", encoding="utf-8") as f:
        json.dump({"primaryKeyId": 1, "key": [{"keyData": key, "status": "ENABLED", "keyId": 1,
                                               "outputPrefixType": "RAW"}]}, f)


def encrypted(page: bytes) -> bytes:
    """RFC 5869 with one salt, then a segment after the other."""
    extracted = hmac.digest(SALT, KEY, "sha256")
    first = hmac.digest(extracted, b"\1", "sha256")
    aes, mac = _schedule(first), hmac.digest(extracted, first + b"\2", "sha256")
    parts = [page[:4024]] + [page[i:i + 4064] for i in range(4024, len(page), 4064)]
    out = [bytes((40,)) + SALT + PREFIX]
    for number, part in enumerate(parts):
        nonce = PREFIX + number.to_bytes(4, "big") + bytes((number == len(parts) - 1,)) + bytes(4)
        start = int.from_bytes(nonce, "big")
        stream = b"".join(_block(aes, (start + i).to_bytes(16, "big")) for i in range((len(part) + 15) // 16))
        body = bytes(a ^ b for a, b in zip(part, stream))
        out.append(body + hmac.digest(mac, nonce + body, hashlib.sha256))
    return b"".join(out)


def undo(names: list, frame: bytes, directory: str) -> bytes:
    for step in pipeline(names, directory):
        frame = step(frame)
    return frame


class PipelineTest(unittest.TestCase):
    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory()
        self.addCleanup(self.temporary.cleanup)
        self.directory = self.temporary.name
        key_file(self.directory)

    def test_first_name_is_outermost(self):
        page = b"a page " * 40
        self.assertEqual(page, undo(["encryptor", "deflate"], encrypted(zlib.compress(page)), self.directory))
        self.assertEqual(page, undo(["deflate", "encryptor"], zlib.compress(encrypted(page)), self.directory))

    def test_segments_of_an_encrypted_page(self):
        for size in (0, 1, 4024, 4025, 8088, 8089):
            page = bytes(i * 7 & 255 for i in range(size))
            frame = encrypted(page)
            self.assertEqual(page, undo(["encryptor"], frame, self.directory), size)
            for at in (1, 33, 40, len(frame) - 1):
                changed = bytearray(frame)
                changed[at] ^= 1
                with self.assertRaises(FormatError):
                    undo(["encryptor"], bytes(changed), self.directory)
        with self.assertRaises(FormatError):
            undo(["encryptor"], encrypted(bytes(4025))[:4096], self.directory)

    def test_lz4_stands_alone(self):
        with self.assertRaises(FormatError):
            pipeline(["lz4", "deflate"], self.directory)
        self.assertEqual(b"page", undo(["lz4"], (-4).to_bytes(4, "little", signed=True) + b"page", self.directory))
        self.assertEqual(b"aaaaaaaaaaaaaaaaaa",
                         undo(["lz4"], (18).to_bytes(4, "little") + bytes.fromhex("1861010050") + b"aaaaa", self.directory))


if __name__ == "__main__":
    unittest.main()
