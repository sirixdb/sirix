#!/usr/bin/env python3
"""Keep the documentation index complete: every markdown document under docs/ is listed.

`docs/README.md` is the way into the documentation directory. A document that the index does not
mention is invisible to a reader looking for it, and it drifts because nobody reviews it, so the
index is checked rather than trusted. The check runs with the other documentation checks in the
`DocsIndex` job of `.github/workflows/gradle.yml`, and locally as `just docs-index`.

The requirements below carry stable IDs; the tests in `tests/test_docs_index.py` are derived from
them, one test class per ID.

DOC-101 - the documents that are checked
    Every markdown file under the docs directory, at any depth, is a document. A file with another
    extension is not, so the archive may sit beside its evidence files. The index is not a
    document for its own purpose: it must not list itself.

DOC-102 - a document is listed when the index links it
    The index is the markdown file `README.md` at the top of the docs directory. A document is
    listed when the index holds an inline markdown link whose target, resolved relative to the
    index, is that document. The fragment (`#section`) and query of a target are not part of the
    path, and percent-encoding is decoded. A target with a URL scheme or a network location is a
    web link and lists nothing here; neither does a plain mention of a file name in prose.

DOC-103 - a directory link lists what the directory holds
    A link whose resolved target is a directory lists every document below it. An archive that
    grows one file per entry therefore needs one entry in the index, not one per file: the index
    names the directory and the files stay findable.

DOC-104 - a stale link fails as well
    A link in the index that resolves inside the docs directory and to nothing there fails the
    check. The index is only complete when it is also current: a renamed document must not leave
    its old entry behind. A link that resolves outside the docs directory is not the index's
    concern and is not checked.

DOC-105 - fail closed
    A missing docs directory, a missing index, or an index that cannot be decoded as UTF-8 fails
    the check with the cause named (exit status 2) rather than passing. The command line refuses
    a missing or unknown subcommand the same way.

DOC-106 - what the result says
    Passing is only evidence when the output names what was seen: the summary reports how many
    documents were found, how many are listed and how many are not. Every document that is not
    listed is printed as its repository-relative path, one per line, under a heading that says
    how to list it, and every stale link is printed with the target it names. The exit status is
    0 when the index is complete and 1 when a document is missing from it or a link is stale.
"""

from __future__ import annotations

import argparse
import re
import sys
from pathlib import Path
from urllib.parse import unquote, urlsplit

INDEX_NAME = 'README.md'

# An inline markdown link: the text in brackets, then the target in parentheses with an optional
# title. A document's own title can hold brackets, so the text part is matched non-greedily up to
# the first closing bracket of the target.
LINK = re.compile(r'\[[^\]]*\]\(\s*<?([^)\s>]+)>?(?:\s+"[^"]*")?\s*\)')


class Result:
    """What the check found, and the lines it reports."""

    def __init__(self) -> None:
        self.documents = 0
        self.listed = 0
        self.unlisted: list[str] = []
        self.stale: list[str] = []

    @property
    def exit_code(self) -> int:
        return 1 if self.unlisted or self.stale else 0

    def lines(self) -> list[str]:
        out: list[str] = []
        if self.unlisted:
            out.append(f'{len(self.unlisted)} document(s) in docs/ are not listed in docs/README.md:')
            out.extend(f'  {path}' for path in self.unlisted)
            out.append('Add each one to docs/README.md, or list the directory it lives in when the')
            out.append('directory is an archive.')
        if self.stale:
            out.append(f'{len(self.stale)} link(s) in docs/README.md point at nothing:')
            out.extend(f'  {target}' for target in self.stale)
            out.append('Update or remove each link, or restore the document it names.')
        out.append(
            f'docs index: {self.documents} document(s), {self.listed} listed, '
            f'{len(self.unlisted)} unlisted, {len(self.stale)} stale link(s)'
        )
        return out


def documents(docs_dir: Path) -> list[Path]:
    """Every markdown document under the docs directory, the index excluded (DOC-101)."""
    index = docs_dir / INDEX_NAME
    return sorted(
        path for path in docs_dir.rglob('*.md') if path.is_file() and path != index
    )


def links(index: Path) -> list[Path]:
    """The local targets of the index's inline links, resolved (DOC-102, DOC-104)."""
    text = index.read_text(encoding='utf-8')
    targets: list[Path] = []
    for match in LINK.finditer(text):
        parts = urlsplit(match.group(1))
        if parts.scheme or parts.netloc or not parts.path:
            continue
        targets.append((index.parent / unquote(parts.path)).resolve())
    return targets


def check(docs_dir: Path) -> Result:
    """Compare the documents under the docs directory with what its index lists."""
    if not docs_dir.is_dir():
        raise FileNotFoundError(f'docs directory not found: {docs_dir}')
    index = docs_dir / INDEX_NAME
    if not index.is_file():
        raise FileNotFoundError(f'docs index not found: {index}')

    found = documents(docs_dir)
    targets = links(index)
    root = docs_dir.resolve().parent

    result = Result()
    result.documents = len(found)
    for document in found:
        listed = any(
            document == target
            or (target.is_dir() and document.is_relative_to(target))
            for target in targets
        )
        if listed:
            result.listed += 1
        else:
            result.unlisted.append(_report_path(document, root))

    docs_dir_resolved = docs_dir.resolve()
    for target in targets:
        if target.is_relative_to(docs_dir_resolved) and not target.exists():
            result.stale.append(_report_path(target, root))
    return result


def _report_path(path: Path, root: Path) -> str:
    """The path as the reader of the repository knows it (DOC-106)."""
    try:
        return path.resolve().relative_to(root).as_posix()
    except ValueError:
        return path.as_posix()


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    subcommands = parser.add_subparsers(dest='command', required=True)
    check_command = subcommands.add_parser('check', help='fail when a document is not listed')
    check_command.add_argument(
        '--docs',
        type=Path,
        default=Path(__file__).resolve().parents[2] / 'docs',
        help='the docs directory (default: the one next to this repository)',
    )
    arguments = parser.parse_args(argv)

    try:
        result = check(arguments.docs)
    except (FileNotFoundError, UnicodeDecodeError) as error:
        print(f'docs index: {error}', file=sys.stderr)
        return 2
    print('\n'.join(result.lines()))
    return result.exit_code


if __name__ == '__main__':
    sys.exit(main())
