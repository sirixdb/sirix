#!/usr/bin/env python3
"""Compares the records this decoder gets from generated corpus members with those of tools/format-reader.

  compare.py <directory of members> [member ...]

The two share no code. They meet only here: format-reader unwraps the pages of a store and says what the resource
keeps, decoder.py runs as a process of its own over these pages, and its lines are compared with format-reader's records.
"""

from __future__ import annotations

import json
import os
import subprocess
import sys
import tempfile
from collections import Counter
from concurrent.futures import ProcessPoolExecutor

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "format-reader"))

from document import number_text  # noqa: E402  (the path above comes first)
from leaf import FIELDS, NAMED_BOOLEAN, NAMED_NUMBER, NAMED_STRING, Leaf  # noqa: E402
from pages import Page  # noqa: E402
from tree import Resource  # noqa: E402
from wire import Cursor  # noqa: E402

RECORD_PAGE, OVERFLOW_PAGE = 1, 9
KEYS = {"parent", "right", "left", "first", "last", "path"}
TEXTS = {2, 3, 7, 8, 30, NAMED_STRING}
BOOLEANS, NUMBERS = {27, NAMED_BOOLEAN}, {28, NAMED_NUMBER}
OUTSIDE = {NAMED_STRING: b"\2\0", NAMED_NUMBER: b"\x7f"}


def kept(directory: str, member: str) -> dict:
    """What decoder.py has to know of the resource."""
    with open(os.path.join(directory, "ressetting.obj"), "rb") as f:
        s = json.loads(f.read())
    return {"document": "JSON" if member.startswith("json") else "XML", "hashes": s["hashKind"] != "NONE",
            "children counts": s["storeChildCount"], "descendant counts": s["descendantCounts"],
            "path summary": s["pathSummary"], "path statistics": s["pathStatistics"], "DeweyIDs": s["deweyIDsStored"]}


def _lists(raw: bytes, key: int) -> list:
    c = Cursor(raw)
    out = []
    for _ in range(2):
        keys = []
        for _ in range(c.svarint()):
            v = c.uvarint()
            keys.append(key + ((v - 1) >> 1 ^ -((v - 1) & 1)))
        out.append(keys)
    c.finish("the lists of an element")
    return out


def _value(record) -> tuple:
    """A value in a form both sides can give: what it is, and its text or bytes."""
    kind = record.kind
    if record.elided is not None:
        value = record.elided[1]
        if kind == NAMED_STRING:
            return "text", int(bool(value[1])), value[0].hex()
        return ("boolean", bool(value)) if kind == NAMED_BOOLEAN else ("number", str(value))
    raw = record.fields["value"]
    if OUTSIDE.get(kind) == raw:
        return ("outside",)
    if kind in BOOLEANS:
        return "boolean", raw == b"\1"
    if kind in NUMBERS:
        return "number", number_text(raw)
    c = Cursor(raw)
    form = c.u8()
    text = c.take(c.svarint())
    c.finish("a text")
    return "text", form, text.hex()


def ours(record) -> dict:
    """A record of format-reader with the names and the values of decoder.py."""
    out = {}
    for name in FIELDS[record.kind]:
        v = record.fields[name]
        if name == "value":
            v = _value(record)
        elif name == "lists":
            v = _lists(v, record.key)
        elif name in KEYS and v is None:
            v = -1
        out[name] = v
    return out


def theirs(fields: dict) -> dict:
    out = dict(fields)
    value = out.get("value")
    if value == "overflow":
        out["value"] = ("outside",)
    elif isinstance(value, bool):
        out["value"] = ("boolean", value)
    elif isinstance(value, dict):
        out["value"] = ("text", value["form"], value["bytes"]) if "form" in value else ("number", value["value"])
    return out


def _same_number(a: tuple, b: tuple) -> bool:
    return a[0] == b[0] == "number" and float(a[1]) == float(b[1])


def compare(directory: str, member: str) -> Counter:
    """Counts of what was equal. Raises when something was not."""
    resource = Resource(os.path.join(directory, member, "store/resources/resource"))
    counts, leaves = Counter(), []
    with tempfile.TemporaryDirectory() as work:
        pages, said, settings = (os.path.join(work, x) for x in (member + ".jsonl", "out.jsonl", "settings.json"))
        with open(pages, "w", encoding="ascii") as f:
            for at, _ in resource.store.frames():
                image = resource.store.unwrap(resource.store.frame(at))
                if image[0] in (RECORD_PAGE, OVERFLOW_PAGE):
                    f.write(json.dumps({"frame": at // 8, "image": image.hex()}) + "\n")
                if image[0] == RECORD_PAGE:
                    leaves.append((at // 8, Leaf(Page(image))))
        with open(settings, "w", encoding="utf-8") as f:
            json.dump({member: kept(resource.store.directory, member)}, f)
        subprocess.run([sys.executable, "-B", os.path.join(HERE, "decoder.py"), settings, pages, said], check=True)
        with open(said, encoding="ascii") as f:
            lines = [json.loads(line) for line in f]
    if len(lines) != len(leaves):
        raise ValueError(f"{member}: {len(lines)} pages, format-reader has {len(leaves)}")
    for (frame, leaf), line in zip(leaves, lines):
        where = f"{member}, frame {frame}"
        if (line["frame"], line["key"], line["revision"], line["index"]) != (frame, leaf.key, leaf.revision, leaf.index):
            raise ValueError(f"{where}: another page")
        if set(line["records"]) != {str(slot) for slot in leaf.records}:
            raise ValueError(f"{where}: other slots")
        for slot, record in leaf.records.items():
            other = line["records"][str(slot)]
            dewey = None if record.dewey is None else record.dewey.hex()
            if (other["kind"], other["dewey"]) != (record.kind, dewey):
                raise ValueError(f"{where}, slot {slot}: kind and DeweyID {other} and {record.kind}, {dewey}")
            if record.raw is not None:
                counts["raw records"] += 1
                continue
            a, b = ours(record), theirs(other["fields"])
            for name in a.keys() | b.keys():
                if a.get(name) != b.get(name) and not (name == "value" and _same_number(a[name], b[name])):
                    raise ValueError(f"{where}, slot {slot}: {name} is {b.get(name)} and by format-reader {a.get(name)}")
            counts["records"] += 1
            counts["fields"] += len(a)
        counts["pages"] += 1
    return counts


def main(argv: list) -> int:
    members, sums, wrong = argv[1:] or sorted(os.listdir(argv[0])), Counter(), 0
    with ProcessPoolExecutor(os.cpu_count()) as pool:
        for member, result in [(m, pool.submit(compare, argv[0], m)) for m in members]:
            try:
                counts = result.result()
            except (ValueError, KeyError, subprocess.CalledProcessError) as e:
                wrong += 1
                print(f"{member}: {e}", flush=True)
                continue
            sums += counts
    print(f"{len(members) - wrong} of {len(members)} members equal: "
          + ", ".join(f"{sums[k]:,} {k}" for k in ("pages", "records", "fields", "raw records")))
    return 1 if wrong else 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
