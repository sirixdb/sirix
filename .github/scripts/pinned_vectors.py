#!/usr/bin/env python3
"""Keep pinned vector species behind the one decision about the processor's vectors (CONV-310).

A species such as `ByteVector.SPECIES_256` has the same lane count on every machine. A guard that
compares that count with a number is therefore a constant: it never sends a processor with narrower
vectors to the scalar form, and the kernel runs there in the Vector API's allocating Java code. The
compiler accepts such a guard and every result stays right, so the sources are checked.

The requirements below carry stable IDs; the tests in `tests/test_pinned_vectors.py` are derived
from them, one test class per ID, and one test runs the check over this repository.

VEC-101 - the sources that are checked
    Every `*.java` file below a `src/main` directory of `bundles/`. Tests and benchmarks may pin any
    species. Comments, strings, text blocks and character literals are not code.

VEC-102 - a pinned species takes the shared decision
    A source that names `SPECIES_64`, `SPECIES_128`, `SPECIES_256` or `SPECIES_512`, whether through
    its vector class or through a static import, also names `NativeVectors`, the class that compares
    the pinned width with the width the processor has.

VEC-103 - no guard on the size of a pinned species
    A comparison (`<`, `<=`, `>`, `>=`, `==`, `!=`) of `length()`, `laneCount()`, `vectorBitSize()`
    or `vectorByteSize()` of a pinned species with a constant is refused, on either side of the
    operator. A species is pinned when it is one of VEC-102's names or a name that the source
    assigns one of them. A constant is an integer literal or a name in upper case. A comparison with
    a computed value, such as the bytes a node spans, stays allowed.

VEC-104 - what the result says
    Each finding is printed as `path:line: reason`. The summary names how many sources were read and
    how many pin a species. The exit status is 0 without a finding and 1 with one.

VEC-105 - fail closed
    A root without a main source, or a source that is not UTF-8, ends the check with exit status 2
    and the cause.
"""

from __future__ import annotations

import argparse
import re
import sys
from pathlib import Path

DECISION = 'NativeVectors'

# Everything that is not code, longest opener first: text block, string, character, comments.
NOT_CODE = re.compile(r'"""(?:\\.|[^\\])*?"""|"(?:\\.|[^"\\\n])*"|\'(?:\\.|[^\'\\\n])+\'|//[^\n]*|/\*.*?\*/', re.S)
SPECIES = r'(?:\w+\s*\.\s*)*SPECIES_(?:64|128|256|512)\b'
PINNED = re.compile(r'\bSPECIES_(?:64|128|256|512)\b')
ASSIGNED = re.compile(r'\b(\w+)\s*=\s*' + SPECIES)
SIZE = r'\s*\.\s*(?:length|laneCount|vectorBitSize|vectorByteSize)\s*\(\s*\)'
CONSTANT = r'(?:\d\w*|(?:\w+\s*\.\s*)*[A-Z][A-Z0-9_]*)\b(?!\s*[.(])'
COMPARED = r'\s*(?:[<>]=?|[=!]=)\s*'


def code_of(text: str) -> str:
    """The source with everything that is not code blanked out, line for line."""
    return NOT_CODE.sub(lambda match: re.sub(r'[^\n]', ' ', match.group()), text)


def findings(text: str) -> list[tuple[int, str]]:
    """The findings of one source as (line, reason); empty for a source that pins no species."""
    code = code_of(text)
    first = PINNED.search(code)
    if first is None:
        return []
    found = []
    if not re.search(rf'\b{DECISION}\b', code):
        found.append((first.start(), f'pins a vector species without {DECISION}, which knows the processor\'s width'))
    names = '|'.join([SPECIES, *(rf'(?:this\s*\.\s*)?{re.escape(name)}' for name in set(ASSIGNED.findall(code)))])
    size = rf'(?<![\w.])(?:{names}){SIZE}'
    guard = re.compile(rf'{size}{COMPARED}{CONSTANT}|(?<![\w.)]){CONSTANT}{COMPARED}{size}')
    found.extend((match.start(), 'compares the size of a pinned species with a constant, which decides nothing')
                 for match in guard.finditer(code))
    return sorted((code.count('\n', 0, offset) + 1, reason) for offset, reason in found)


def main(arguments: list[str]) -> int:
    parser = argparse.ArgumentParser(description='Check the guards of pinned vector species (CONV-310).')
    parser.add_argument('--root', type=Path, default=Path(__file__).resolve().parents[2], help='repository root')
    root = parser.parse_args(arguments).root
    sources = sorted(path for path in root.glob('bundles/*/src/main/**/*.java') if path.is_file())
    if not sources:
        print(f'pinned vectors: no main source below {root / "bundles"}', file=sys.stderr)
        return 2
    pinning = failures = 0
    for path in sources:
        name = path.relative_to(root).as_posix()
        try:
            text = path.read_text(encoding='utf-8')
        except UnicodeDecodeError as error:
            print(f'pinned vectors: {name} is not UTF-8: {error}', file=sys.stderr)
            return 2
        pinning += PINNED.search(code_of(text)) is not None
        for line, reason in findings(text):
            failures += 1
            print(f'{name}:{line}: {reason}')
    print(f'pinned vectors: {len(sources)} source(s), {pinning} pin a species, {failures} finding(s)')
    return 1 if failures else 0


if __name__ == '__main__':
    sys.exit(main(sys.argv[1:]))
