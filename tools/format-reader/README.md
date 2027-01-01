# Format reader

Reads a SirixDB 1.0 resource without the engine: Python 3, standard library only. It is a second
witness for the [disk format](../../spec/FMT-disk-format.md). A form it cannot read is a gap of the
specification or a change of the format. It is a test tool, slow and without any promise of an interface.

```bash
python3 tools/format-reader/reader.py <resource directory>                # every revision, one line each
python3 tools/format-reader/reader.py <resource directory> --revision 3   # the document of a revision
python3 tools/format-reader/reader.py <resource directory> --account      # what each byte of each file is
python3 tools/format-reader/corpus.py <directory of members>              # compare generated corpus members
python3 -B -m unittest discover -s tools/format-reader/tests -p 'test_*.py'
```

A resource directory is `<database>/resources/<name>`. The exit status is 0 when all is well, 1 when a
page is named by no revision or a document differs, and 2 when the reader refuses the store.
`FORMAT_CORPUS=<directory of members>` lets the test compare those too.

What it found, and where its knowledge comes from, is in
[FORMAT_LAST_LOOK.md](../../docs/FORMAT_LAST_LOOK.md).

| File | Content |
|---|---|
| `store.py`, `pipeline.py`, `xxh3.py`, `wire.py` | superblock, root copies, revision records, frames, byte handlers, checksums, integers |
| `pages.py`, `leaf.py`, `regions.py`, `codecs_page.py` | page kinds, record pages, their columns and codecs |
| `tree.py`, `document.py`, `history.py` | revisions put together from fragments, documents as text, node histories |
| `hot.py`, `indexes.py`, `packed_gaps.py` | index trees and their postings |
| `projections.py`, `dictionary.py`, `aggregates.py`, `changelog.py` | projections, dictionaries of values, temporal aggregates |
| `files.py`, `account.py` | the text files; what every byte is |
