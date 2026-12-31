"""The two files of a resource: superblocks, root copies, revision records and page frames."""

from __future__ import annotations

import json
import mmap
import os
import struct

from pipeline import pipeline
from wire import Cursor, FormatError, require
from xxh3 import crc32c, xxh3_64

SLOT = 4096
DATA_START = 12288
RING = SLOT - 768
PRUNED_OFFSET = -(1 << 63)
PRUNED_TAG = 0x5052554E45440001


def superblock(raw: bytes, role: int, uuid: str | None) -> None:
    require(len(raw) >= 64, "a file that is shorter than its superblock")
    c = Cursor(raw, 0, 64)
    require(c.take(8) == b"SIRIXDB!", "no superblock")
    version = c.i32()
    require(version == 0, f"unsupported format version {version}")
    require(c.u8() == role, "a file in the role of the other one")
    require(c.take(3) == bytes(3), "spare bytes of the superblock that are not zero")
    require(c.u32() == 0x01020304, "a superblock of the other byte order")
    require(c.u32() == (32 if role else 4096), "another slot size")
    require(c.u64() == (0 if role else 4096), "another first slot")
    require(c.u64() == (4096 if role else DATA_START), "another start of the data")
    msb, lsb = c.u64(), c.u64()
    if uuid is not None:
        require(f"{msb:016x}{lsb:016x}" == uuid.replace("-", ""), "a file of another resource")
    require(c.u64() == xxh3_64(raw[:56]), "a damaged superblock")


def uber(payload: bytes) -> tuple:
    """The revision count and the three feature words."""
    c = Cursor(payload)
    require(c.u8() == 3, "a root copy that is not an uber page")
    require(c.u8() == 0, "unsupported format version")
    flags = c.u8()
    require(flags in (0, 0x80), f"unknown uber flags {flags:#x}")
    words = (0, 0, 0)
    if flags:
        block = Cursor(payload, c.i + 1, c.i + 1 + c.uvarint()) if payload[c.i] < 0x80 else None
        require(block is not None, "a feature block that is too long")
        last = -1
        while block.left():
            tag, size = block.u8(), block.uvarint()
            require(tag > last, "extension tags that do not ascend")
            last = tag
            body = block.take(size)
            if tag == 0xC1:
                require(size == 12, "a feature entry that is not three words")
                words = struct.unpack("<3I", body)
            else:
                require(tag < 0x80, f"unknown required extension tag {tag:#x}")
        c.i = block.end
        require(words[0] == 0, f"unknown incompat features {words[0]:#x}")
    count = c.i32()
    c.finish("the uber page")
    require(count > 0, "a revision count that is not positive")
    return count, words


def beacon(slot: bytes, undo) -> tuple:
    """(revision count, feature words, length of the payload) of one root copy."""
    require(len(slot) == SLOT, "a root copy outside of the file")
    size = struct.unpack_from("<i", slot)[0]
    require(0 < size <= RING - 12, "a root copy whose length does not fit its slot")
    payload = slot[4:4 + size]
    require(int.from_bytes(slot[4 + size:12 + size], "big") == xxh3_64(payload), "a damaged root copy")
    return *uber(undo(payload)), size


def revision_record(raw: bytes) -> tuple:
    offset, micros, check, tag = struct.unpack("<qqQQ", raw)
    require(check == xxh3_64(raw[:16] + raw[24:]), "a damaged revision record")
    if offset == PRUNED_OFFSET:
        require(tag == PRUNED_TAG, "a pruned revision without its tag")
        return None, micros, None
    require(offset >= DATA_START and offset % 8 == 0, "a revision root outside of the pages")
    return offset, micros, tag


class Store:
    """Everything the two files say before a page is decoded."""

    def __init__(self, directory: str):
        self.directory = directory
        with open(os.path.join(directory, "ressetting.obj"), encoding="utf-8") as f:
            self.settings = json.load(f)
        with open(os.path.join(directory, "data", "sirix.data"), "rb") as f:
            # Mapped: the file may be larger than the memory. An empty file cannot be mapped.
            self.data = mmap.mmap(f.fileno(), 0, access=mmap.ACCESS_READ) if os.fstat(f.fileno()).st_size else b""
        with open(os.path.join(directory, "data", "sirix.revisions"), "rb") as f:
            self.revisions = f.read()
        self.pipeline = pipeline(self.settings["byteHandlers"], directory)
        uuid = self.settings["resourceUuid"]
        superblock(self.data, 0, uuid)
        superblock(self.revisions, 1, uuid)
        self.notes = []
        self.count = 0
        self.beacons = []
        for at in (4096, 8192):
            try:
                self.beacons.append(beacon(self.data[at:at + SLOT], self.unwrap))
            except FormatError as e:
                self.beacons.append(None)
                self.notes.append(f"root copy at {at}: {e}")
        good = [b for b in self.beacons if b]
        require(good, "both root copies are damaged")
        self.count = good[0][0]
        self.features = good[0][1]
        self.ring = self._ring()
        self.records = [self._record(r) for r in range(self.count)]
        self.verified = set()

    def _ring(self) -> dict:
        ring = {}
        for at in (8192, 4096):
            for i in range(16):
                entry = self.data[at + RING + 48 * i:at + RING + 48 * i + 48]
                revision, zero = struct.unpack_from("<II", entry)
                if zero == 0 and int.from_bytes(entry[40:], "little") == xxh3_64(entry[:40]) and revision % 16 == i:
                    ring[revision] = entry[8:40]
        return ring

    def _record(self, revision: int) -> tuple:
        at = 4096 + 32 * revision
        try:
            return revision_record(self.revisions[at:at + 32].ljust(32, b"\0"))
        except FormatError as e:
            require(revision in self.ring, f"revision {revision}: {e}, and no copy beside the root")
            self.notes.append(f"revision {revision}: record taken from the copy beside the root")
            return revision_record(self.ring[revision])

    def frame(self, offset: int) -> bytes:
        """The payload of the page frame at an offset, as it is stored."""
        require(offset >= DATA_START and offset % 8 == 0, f"no page starts at {offset}")
        require(offset + 4 <= len(self.data), f"a page behind the end of the file at {offset}")
        size = struct.unpack_from("<i", self.data, offset)[0]
        require(0 < size <= len(self.data) - offset - 4, f"the page at {offset} says {size} bytes")
        return self.data[offset + 4:offset + 4 + size]

    def image(self, offset: int, checksum: int | None = None, crc: int | None = None) -> bytes:
        """The image of the page at an offset, compared with the checksum of the page that names it."""
        raw = self.frame(offset)
        if checksum is not None and (offset, checksum) not in self.verified:
            require((xxh3_64(raw) or 0) == checksum, f"the page at {offset} is not the one that was written")
            self.verified.add((offset, checksum))
        if crc is not None and (offset, crc) not in self.verified:
            require(crc32c(raw) == crc, f"the overflow page at {offset} is not the one that was written")
            self.verified.add((offset, crc))
        return self.unwrap(raw)

    def unwrap(self, raw: bytes) -> bytes:
        for undo in self.pipeline:
            raw = undo(raw)
        return raw

    def frames(self):
        """(offset, size) of every frame from the first one on, up to the first zero length."""
        at = DATA_START
        while at + 4 <= len(self.data):
            size = struct.unpack_from("<i", self.data, at)[0]
            if size == 0:
                return
            require(0 < size <= len(self.data) - at - 4, f"the frame at {at} says {size} bytes")
            yield at, size
            at = at + 4 + size + 7 & -8
