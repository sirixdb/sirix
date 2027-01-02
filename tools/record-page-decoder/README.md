# Record-page decoder

A second decoder for the record page of the [disk format](../../spec/FMT-disk-format.md), Python 3 and standard library only.
Its author had the text of FMT-250 to FMT-259 and FMT-292 to FMT-297 and nothing else: no Java code and no `tools/format-reader/`. So it
tests the *text*. A page that it refuses or reads differently is a gap in the specification until shown otherwise.
Keep it that way: repair the text first, then change the decoder from the text, and never from the engine or the other reader.

```bash
python3 tools/record-page-decoder/compare.py <directory of members>   # against format-reader, field by field
python3 -B -m unittest discover -s tools/record-page-decoder/tests -p 'test_*.py'
```

`decoder.py <settings> <pages> <output>` reads page images, one JSON object a line, and writes the records of each page.
`compare.py` makes these files from generated corpus members and is the only file that knows both readers.
`FORMAT_CORPUS=<directory of members>` lets the test compare them too.

| File | Content |
|---|---|
| `decoder.py` | parts of a page, frames, sections, values from regions, overflow pages |
| `regions.py`, `records.py`, `base.py` | regions; record kinds; integers, codecs and checksums |
| `tests/by_hand.py` | images written by hand for the forms the corpus does not have |

What it found is in [FORMAT_LAST_LOOK.md](../../docs/FORMAT_LAST_LOOK.md#the-text-alone).
