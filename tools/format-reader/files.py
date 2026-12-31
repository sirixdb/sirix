"""The text files beside the pages: settings, index catalogues, the log of a commit's changes, the key."""

from __future__ import annotations

import json
import os
import re
import xml.etree.ElementTree as ET

from wire import FormatError, require
from xxh3 import xxh3_64

DATABASE = ("ID", "databaseId", "databaseType", "maxSegmentAllocationSize", "checksum")
RESOURCE = ("binaryEncoding", "revisioning", "byteHandlers", "storageKind", "hashKind", "hashFunction", "compression",
            "pathSummary", "resourceID", "deweyIDsStored", "persistenter", "storeDiffs", "customCommitTimestamps",
            "storeNodeHistory", "storeChildCount")
TAIL = ("stringCompressionType", "deweyIdSiblingDistance", "verifyChecksumsOnRead", "hashAlgorithm", "validTimeConfig",
        "pathStatistics", "repairBulkInsertHashes", "resourceUuid", "regionCompression", "aggregateKernel",
        "saltRecordPages", "incarnationId", "descendantCounts", "requirePreconditions", "extensions", "checksum")
# Of each type of index: the attributes it must and may have, and its elements with how often they may stand.
MANY = 1 << 30
INDEX = {
    "PATH": ((), (), {"path": MANY}),
    "CAS": (("keyType",), ("unique", "numericValuesOnly", "completeNumericCoverage"), {"path": MANY}),
    "NAME": ((), (), {"excluding": 1, "including": 1}),
    "VALIDTIME": (("keyType",), ("validTimeFormat",), {"path": MANY}),
    "VECTOR": (("dimension", "distanceType", "hnswM", "hnswEfConstruction", "hnswEfSearch"), (), {"path": MANY}),
    "PROJECTION": ((), (), {"path": 1, "projectionFields": 1, "projectionSort": 1}),
    "TEMPORAL_AGGREGATE": ((), (), {"path": 1, "temporalAggregate": 1}),
}


def protected(raw: bytes, head: bytes, end: bytes) -> bytes:
    """The bytes in front of the checksum that ends a text file (CONF-114)."""
    n = len(head) + 16 + len(end)
    tail = raw[-n:]
    require(len(raw) > n and tail.startswith(head) and tail.endswith(end), "a text file without its checksum")
    digits = tail[len(head):-len(end)]
    require(digits == b"%016x" % xxh3_64(raw[:-n]), "a text file with another checksum")
    return raw[:-n]


def _once(pairs: list) -> dict:
    out = dict(pairs)
    require(len(out) == len(pairs), "a member that stands twice")
    return out


def settings(raw: bytes, order: tuple, optional: tuple = ()) -> dict:
    protected(raw, b',"checksum":"', b'"}')
    value = json.loads(raw.decode("utf-8"), object_pairs_hook=_once)
    names = [n for n in order if n in value or n not in optional]
    require(list(value) == names, "members of a settings file that are missing, unknown or out of order")
    return value


def catalogue(raw: bytes) -> list:
    """The definitions of an index catalogue, each as an element (CONF-115)."""
    root = ET.fromstring(protected(raw, b"<?checksum ", b"?>").decode("utf-8"))
    require(root.tag == "indexes" and root.attrib == {"version": "1"}, "a catalogue of another version")
    for index in root:
        require(index.tag == "index" and index.get("type") in INDEX, "an unknown type of index")
        needed, may, elements = INDEX[index.get("type")]
        names = set(index.attrib) - {"type"}
        require({"id", "dbType", *needed} <= names <= {"id", "dbType", *needed, *may}, "attributes of an index")
        for tag in {child.tag for child in index}:
            require(len(index.findall(tag)) <= elements.get(tag, 0), f"element {tag} of an index")
    return list(root)


def changes(raw: bytes, old: int, new: int, incarnation: str) -> dict:
    """The log of what a commit changed. How its digest is formed no document says, so it stays unread."""
    log = json.loads(raw.decode("utf-8"), object_pairs_hook=_once)
    require((log["old-revision"], log["new-revision"]) == (old, new), "a log of other revisions")
    require(log["incarnation-id"] == incarnation, "a log of another resource")
    require(log["sirix-diff-format"] == 1 and log["operation-count"] == len(log["diffs"]), "a damaged log")
    require(re.fullmatch("[0-9a-f]{64}", log["operations-sha256"]), "a log without its digest")
    return log


def resource_files(directory: str) -> dict:
    """Checks every file of a resource but the two with pages, and counts them by kind. Any other file is refused."""
    kinds, value = {}, None
    names = sorted(os.path.relpath(os.path.join(at, name), directory).replace(os.sep, "/")
                   for at, _, files in os.walk(directory) for name in files)
    require("ressetting.obj" in names, "no settings")
    names.remove("ressetting.obj")
    for name in ["ressetting.obj", *names]:
        with open(os.path.join(directory, name), "rb") as f:
            raw = f.read()
        kind = re.sub("[0-9]+", "N", name)
        if name == "ressetting.obj":
            value = settings(raw, RESOURCE + TAIL, ("validTimeConfig", "requirePreconditions", "extensions"))
        elif match := re.fullmatch(r"update-operations/diffFromRev(\d+)toRev(\d+)\.json", name):
            changes(raw, int(match[1]), int(match[2]), value["incarnationId"])
        elif re.fullmatch(r"indexes/\d+\.xml", name):
            catalogue(raw)
        elif name == "encryption/encryptionKey.json":
            require("key" in json.loads(raw), "no key")
        elif re.fullmatch(r"update-operations/[^/]+\.json\.tmp\d+", name):
            pass  # a crash between the write and the rename leaves it, and nothing removes it
        elif name not in ("data/sirix.data", "data/sirix.revisions", "log/.commit"):
            raise FormatError(f"a file that no rule names: {name}")
        kinds[kind] = kinds.get(kind, 0) + 1
    return kinds


def database_settings(directory: str) -> dict:
    with open(os.path.join(directory, "dbsetting.obj"), "rb") as f:
        return settings(f.read(), DATABASE)
