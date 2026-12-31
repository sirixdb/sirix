#!/usr/bin/env python3
"""Compares every revision of generated corpus members with the text the engine recorded.

  corpus.py <directory of members> [member ...]
"""

from __future__ import annotations

import os
import sys

from account import Account
from files import resource_files
from tree import Resource


def recorded(path: str, json_member: bool) -> list:
    """The documents of ``expected.txt``: a table of pieces, then the numbers of the pieces of each revision."""
    with open(path, encoding="utf-8", newline="") as f:
        n, _, rest = f.read().partition("\n")
    lines = rest.split("\n")
    pieces, out = lines[:int(n)], []
    for line in lines[int(n):]:
        parts = []
        for word in line.split():
            if "*" in word:
                piece, times = word.split("*")
                parts += [pieces[int(piece)]] * int(times)
            elif "-" in word:
                first, last = map(int, word.split("-"))
                parts += pieces[first:last + 1]
            else:
                parts.append(pieces[int(word)])
        if parts:
            out.append(parts[0] + ",".join(parts[1:]) + "]" if json_member else "".join(parts) + "</corpus>")
        else:
            out.append(None)
    return out


def compare(directory: str, member: str) -> tuple:
    """(revisions that are equal, revisions, pages no revision names) of a member."""
    resource = Resource(os.path.join(directory, member, "store/resources/resource"))
    documents = recorded(os.path.join(directory, member, "expected.txt"), member.startswith("json"))
    resource_files(resource.store.directory)
    last = resource.store.count - 1
    equal = sum(v <= len(documents) and resource.document(v) == documents[v - 1] for v in range(1, last + 1))
    return equal, last, Account(resource).unread


def main(argv: list) -> int:
    members, wrong = argv[1:] or sorted(os.listdir(argv[0])), 0
    for member in members:
        equal, revisions, unread = compare(argv[0], member)
        wrong += equal != revisions or bool(unread)
        print(f"{member}: {equal} of {revisions} revisions equal, {len(unread)} pages that nothing names", flush=True)
    return 1 if wrong else 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
