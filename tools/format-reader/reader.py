#!/usr/bin/env python3
"""Reads a SirixDB 1.0 resource without the engine, from the specification of its bytes.

  reader.py <resource directory>                 every revision, one line each
  reader.py <resource directory> --revision 3    the document of a revision
  reader.py <resource directory> --account       what every byte of every file is
"""

from __future__ import annotations

import argparse
import sys

import files
import pages
from account import Account
from tree import Resource
from wire import FormatError


def account(resource: Resource, out) -> bool:
    """Prints what the files hold. False if there is a page that no revision names."""
    for kind, n in files.resource_files(resource.store.directory).items():
        print(f"{n:8} file  {kind}", file=out)
    result = Account(resource)
    for kind, (n, size) in sorted(result.pages.items()):
        print(f"{n:8} pages {size:12} bytes  {pages.KIND_NAMES.get(kind, kind)}", file=out)
    for name, n in result.items.items():
        print(f"{n:8} {name}", file=out)
    for name, n in result.spare.items():
        print(f"{n:8} bytes of zeros: {name}", file=out)
    for note in resource.store.notes:
        print(f"note: {note}", file=out)
    if result.unpublished:
        print(f"note: {result.unpublished} revision records behind the last root copy", file=out)
    for at, size, kind in result.unread:
        print(f"no revision names the page at {at}: {size} bytes, {pages.KIND_NAMES.get(kind, kind)}", file=out)
    return not result.unread or bool(result.unpublished)


def main(argv: list | None = None, out=None) -> int:
    out = out or sys.stdout
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("directory")
    parser.add_argument("--revision", type=int)
    parser.add_argument("--account", action="store_true")
    options = parser.parse_args(argv)
    try:
        resource = Resource(options.directory)
        if options.account:
            return 0 if account(resource, out) else 1
        if options.revision is not None:
            print(resource.document(options.revision), file=out)
            return 0
        for revision in range(1, resource.store.count):
            if resource.root(revision) is None:
                print(f"revision {revision}: removed by retention", file=out)
            else:
                print(f"revision {revision}: {len(resource.document(revision))} characters", file=out)
        return 0
    except (FormatError, OSError) as e:
        print(f"refused: {e}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    sys.exit(main())
