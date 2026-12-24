# Change-log encoding: counts and choices

This report belongs to the requirements [FMT-227 to FMT-230](../spec/FMT-disk-format.md#fmt-227--change-log-slab-columns).
It counts the bytes of the projection change log (index type 13) lane by lane, before and after the
log was stored as columns and flag blocks. It contains counts only, no timings.

## What was counted, and how

[`ChangeLogCensusMain`](../bundles/sirix-core/src/test/java/io/sirix/index/changelog/ChangeLogCensusMain.java)
walks the framed prefix of every data file below a directory and parses the change-log leaves by
hand. It counts every stored fragment of every revision, not only the pages of the last one.

| Store | Content |
|---|---|
| SH1 100k | the bitemporal benchmark generator, 100,000 contracts, 25 commits, valid times on whole days; only the `contracts` resource has a log |
| SH1 25k | the same generator at 25,000 contracts |
| own `typed` | [`ChangeLogStoreMain`](../bundles/sirix-core/src/test/java/io/sirix/index/changelog/ChangeLogStoreMain.java), 20,000 records, valid times with real times of day, projected as timestamps; one load, 20 commits of about 320 changed records, 5 commits that change one number |
| own `text` | the same records with millisecond times, projected as strings |

XML has no change log: it is initialised by JSON projection maintenance only
(`ProjectionIndexChangeListener`, `ProjectionChangeLog.initialize` takes a `JsonNodeReadOnlyTrx`).
There is therefore no XML row in any table below.

## Before (main at e3fb06d)

Stored bytes of change-log leaves:

| Lane | SH1 100k | own `typed` | own `text` |
|---|---:|---:|---:|
| leaf headers, common prefixes, frame length | 305,120 | 17,370 | 17,370 |
| provenance: slot directory | 2,786,808 | 106,612 | 106,612 |
| provenance: keys | 8,353,538 | 319,792 | 319,792 |
| provenance: lengths | 5,573,616 | 213,224 | 213,224 |
| provenance: values | 9,010,521 | 345,420 | 345,420 |
| slab chunks: values | 17,964,433 | 1,068,671 | 1,633,049 |
| slab chunks: directory, keys, lengths | 61,513 | 3,802 | 5,748 |
| slab extents, all lanes | 852 | 780 | 780 |
| operand blocks and their headers, all lanes | 11,494,211 | 315,103 | 315,103 |
| other | 712 | 563 | 563 |
| **change-log leaves** | **55,551,324** | **2,391,337** | **2,957,661** |
| whole data file | 473,686,016 | 25,559,040 | 42,336,256 |

SH1 25k: 15,005,882 bytes of change-log leaves in a store of 132,653,056.

SH1 100k holds 1,393,404 provenance slots, two for each record whose cells carry a flag. In SH1
that is every record: its valid times are 20-character timestamps, and the row extractor flags
those as not reproducible from the column (`ProjectionIndexRowExtractor`). The 25 slabs hold
325,272 entries: 195,773 inserts, 14,450 deletes, 115,049 updates.

**Keys, directory and lengths are a provenance cost.** Of the 16.8 MB of keys, directory entries and
length fields in the SH1 100k log, 16.7 MB belong to provenance slots. Everything else has 0.18 MB.
A leaf mode that packs those lanes has little left to save here once the flags share slots.

## Candidate layouts, counted before the specification

### Slabs

Bytes of the eight column lanes of SH1 100k, all 25 slabs, for each way to store them:

| Layout of a column | SH1 100k | own `typed` | own `text` |
|---|---:|---:|---:|
| both rows of every entry, frame of reference | 6,641,339 | 218,566 | 167,653 |
| unchanged cells once, frame of reference | 5,301,920 | 130,278 | 99,662 |
| unchanged cells once, with a common divisor | 3,750,007 | 130,470 | 99,854 |
| unchanged cells once, the smaller of divisor and dictionary | 3,719,300 | 130,470 | 99,854 |
| before and after values in separate lanes, divisor or dictionary | 3,689,530 | 131,379 | 100,494 |

The common divisor saves 1.55 MB on SH1 and nothing on times of day: whole days share the divisor
86,400. The price of storing it where it does not help is one byte per column and slab. A value
dictionary adds 0.8 % on SH1 and nothing elsewhere.

| Record keys | SH1 100k | own store |
|---|---:|---:|
| gap to the previous key, variable-length integer | 406,918 | 11,583 |
| gaps, frame of reference | 488,199 | 10,149 |
| keys, frame of reference | 864,493 | 14,369 |

Kinds, flags and masks repeat: the 325,272 SH1 entries have 110 distinct shapes (row kinds, all flags,
changed cells, differing cells), the 6,352 own entries 239. A dictionary of shapes and one code per
entry take 0.10 MB on SH1, against 17 bytes and more per entry in the row form.

### Flag blocks

Bytes of the values written over all SH1 100k revisions, if the records of one key range share one
slot. The estimate counts 30 bytes per written block for header, dictionary, key and slot fields.

| Record keys per block | Blocks written | Packed offsets | Stride and residual | Bitmap of the range |
|---:|---:|---:|---:|---:|
| 256 | 62,311 | 2,818,884 | 2,505,001 | 3,863,282 |
| 512 | 44,742 | 2,915,299 | 2,322,075 | 4,205,748 |
| **1,024** | 28,447 | 3,178,963 | **2,270,765** | 4,494,626 |
| 2,048 | 16,243 | 3,575,306 | 2,369,440 | 4,645,498 |
| 4,096 | 8,753 | 4,024,123 | 2,610,147 | 4,744,126 |

On the own store larger blocks are smaller in total (139,502 bytes at 1,024 keys, 103,913 at 4,096),
because its commits touch most blocks anyway. A small commit rewrites the block of each record it
changes, so a larger block costs a small commit more. 1,024 is also the key range of a document page.
