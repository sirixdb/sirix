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
    A source pins a width when it names one of
      * `SPECIES_64`, `SPECIES_128`, `SPECIES_256` or `SPECIES_512`, whether through its vector class
        or through a static import;
      * the shape of such a species, `S_64_BIT`, `S_128_BIT`, `S_256_BIT` or `S_512_BIT`;
      * `forBitSize` of an integer literal. A computed size, such as the one of another species, pins
        nothing.
    Such a source also uses `NativeVectors`, the class that compares the pinned width with the width
    the processor has. An import alone is no use.

VEC-103 - no guard on the size of a pinned species
    A comparison (`<`, `<=`, `>`, `>=`, `==`, `!=`) of `length()`, `laneCount()`, `vectorBitSize()`,
    `vectorByteSize()` or `vectorShape()` of a pinned species with a constant is refused, on either
    side of the operator. A species is pinned when it is one of VEC-102's `SPECIES_` names or a name to which the
    source assigns an expression that names a pinned width or another pinned name. A name to which
    the source assigns nothing but the size of a pinned species counts as that size. A constant is an
    integer literal, a name in upper case, or arithmetic over those. A comparison in which either side
    is computed from anything else, such as the bytes a node spans, stays allowed.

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
PINNED = re.compile(r'\b(?:SPECIES_(?:64|128|256|512)|S_(?:64|128|256|512)_BIT|forBitSize\s*\(\s*\d\w*\s*\))(?!\w)')
DECIDED = re.compile(rf'(?<![\w.]){DECISION}\s*\.')
# One assignment: the name and everything up to the end of its statement. Not a comparison.
ASSIGNED = re.compile(r'\b(\w+)\s*=(?!=)([^;]*)')
SIZE = r'\s*\.\s*(?:length|laneCount|vectorBitSize|vectorByteSize|vectorShape)\s*\(\s*\)'
TERM = r'(?:\d\w*|(?:\w+\s*\.\s*)*[A-Z][A-Z0-9_]*)\b(?!\s*[.(])'
CONSTANT = rf'{TERM}(?:\s*[-+*/%]\s*{TERM})*'
COMPARED = r'\s*(?:[<>]=?|[=!]=)\s*'
# What makes the operand beside it a part of a larger expression: these bind tighter than a comparison.
ARITHMETIC_AFTER = r'(?!\s*(?:[-+*/%]|<<|>>))'
ARITHMETIC_BEFORE = re.compile(r'(?:[-+*/%]|<<|>>)\s*\Z')


def code_of(text: str) -> str:
    """The source with everything that is not code blanked out, line for line."""
    return NOT_CODE.sub(lambda match: re.sub(r'[^\n]', ' ', match.group()), text)


def species_name(names: set[str]) -> str:
    """A pattern for every way to name a pinned species: its own name and the given ones."""
    return '(?:' + '|'.join([SPECIES, *(rf'(?:this\s*\.\s*)?{re.escape(name)}\b' for name in sorted(names))]) + ')'


def pinned_names(assignments: list[tuple[str, str]]) -> set[str]:
    """The names that hold a pinned species, through any number of assignments."""
    names: set[str] = set()
    while True:
        alias = re.compile(species_name(names))
        found = {name for name, value in assignments
                 if (PINNED.search(value) or alias.fullmatch(value.strip())) and not re.search(SIZE, value)}
        if found <= names:
            return names
        names |= found


def findings(text: str) -> list[tuple[int, str]]:
    """The findings of one source as (line, reason); empty for a source that pins no species."""
    code = code_of(text)
    first = PINNED.search(code)
    if first is None:
        return []
    found = []
    if not DECIDED.search(code):
        found.append((first.start(), f'pins a vector species without {DECISION}, which knows the processor\'s width'))
    assignments = ASSIGNED.findall(code)
    size = species_name(pinned_names(assignments)) + SIZE
    values: dict[str, list[str]] = {}
    for name, value in assignments:
        values.setdefault(name, []).append(value.strip())
    sizes = [name for name, given in values.items() if all(re.fullmatch(size, value) for value in given)]
    size = '(?:' + '|'.join([size, *(rf'{re.escape(name)}\b(?!\s*[.(])' for name in sorted(sizes))]) + ')'
    guard = re.compile(rf'(?<![\w.]){size}{COMPARED}{CONSTANT}{ARITHMETIC_AFTER}'
                       rf'|(?<![\w.)]){CONSTANT}{COMPARED}{size}{ARITHMETIC_AFTER}')
    found.extend((match.start(), 'compares the size of a pinned species with a constant, which decides nothing')
                 for match in guard.finditer(code) if not ARITHMETIC_BEFORE.search(code, 0, match.start()))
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
