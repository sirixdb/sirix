# Change-log encoding: counts and choices

This report belongs to the requirements [FMT-227 to FMT-229](../spec/FMT-disk-format.md#fmt-227--change-log-slab-columns).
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

## After (slab columns and flag blocks)

The same programs over stores built again from the same inputs. Stored bytes of change-log leaves:

| Lane | SH1 100k before | after | own `typed` before | after | own `text` before | after |
|---|---:|---:|---:|---:|---:|---:|
| leaf headers, common prefixes, frame length | 305,120 | 112,114 | 17,370 | 2,478 | 17,370 | 3,653 |
| flags: values | 9,010,521 | 958,089 | 345,420 | 74,348 | 345,420 | 75,182 |
| flags: directory, keys, lengths | 16,713,962 | 124,300 | 639,628 | 28,960 | 639,628 | 29,632 |
| slab chunks: values | 17,964,433 | 4,912,743 | 1,068,671 | 511,778 | 1,633,049 | 1,101,167 |
| slab chunks: directory, keys, lengths | 61,513 | 16,920 | 3,802 | 3,437 | 5,748 | 6,325 |
| slab extents, all lanes | 852 | 750 | 780 | 2,425 | 780 | 1,933 |
| operand blocks and their headers, all lanes | 11,494,211 | 10,488,434 | 315,103 | 398,742 | 315,103 | 351,058 |
| other | 712 | 674 | 563 | 700 | 563 | 646 |
| **change-log leaves** | **55,551,324** | **16,614,024** | **2,391,337** | **1,022,868** | **2,957,661** | **1,569,596** |
| whole data file | 473,686,016 | 431,742,976 | 25,559,040 | 25,559,040 | 42,336,256 | 42,336,256 |

SH1 25k: 15,005,882 to 4,508,547 bytes of change-log leaves; the store from 132,653,056 to 124,264,448.

* The encoding of an operand block did not change. Its total moves because the counts are of leaf
  fragments: a leaf now holds the slots of more revisions, and a fragment that carries older slots
  forward counts them again. For the same reason the slab values of the own store are more than the
  columns counted above.
* Data files grow in steps, so that the own stores show no difference in file size. The framed bytes
  of `typed` went from 20,515,448 to 19,084,644, those of `text` from 36,350,131 to 34,907,145.
* The own store is the one with real times of day. Its log shrinks by 57 % (`typed`) and 47 %
  (`text`), SH1 by 70 %: days share a divisor, times of day do not.
* Keys, directory entries and lengths of all slots are now 0.23 MB of the SH1 100k log. That is what
  FMT-229 can still save.

### A small commit

Change-log bytes of the five commits of the own store that change one number each:

| Commit | `typed` before | after | `text` before | after |
|---|---:|---:|---:|---:|
| 22 | 36,322 | 382 | 51,241 | 67,635 |
| 23 | 868 | 17,160 | 936 | 425 |
| 24 | 36,318 | 17,200 | 51,176 | 67,558 |
| 25 | 838 | 367 | 906 | 409 |
| 26 | 837 | 366 | 905 | 1,142 |
| all five | 75,183 | 35,475 | 105,164 | 137,169 |

A commit writes either its own slots, some 400 bytes instead of 850, or the slots that leave the
versioning window as well. The second kind depends on what else shares the leaf, and in `text` it is
larger than before: smaller slabs let one leaf hold more of them. No promise per commit follows from
these counts beyond the bytes of the slots themselves.

### Allocations, slots and reads

Bytes allocated per call after warm-up, escape analysis off (`-XX:-DoEscapeAnalysis`), 20,000 records
with flags, eight columns / 64 columns:

| Operation | Before | After |
|---|---:|---:|
| flags of a record that has some | 696 / 808 | 80 / 136 |
| flags of a record that has none | 88 / 88 | 47 / 47 |
| first load, per record | 1,795 / 1,685 | 137 / 30 |
| one maintenance of 20 neighbouring records | 20,234 / 24,153 | 2,928 / 3,341 |
| one maintenance of one record | 1,109 / 1,325 | 1,827 / 2,218 |

| Slab of n updates, eight columns | Bytes before | after | Encode before | after | Decode before | after |
|---:|---:|---:|---:|---:|---:|---:|
| 1 | 110 | 61 | 688 | 640 | 736 | 920 |
| 20 | 1,471 | 417 | 5,952 | 2,440 | 9,032 | 7,520 |
| 300 | 21,527 | 5,389 | 87,512 | 32,008 | 131,112 | 103,840 |
| 5,000 | 358,011 | 88,810 | 1,407,104 | 449,512 | 2,180,312 | 1,720,640 |

Two numbers are higher than before. A maintenance that changes the flags of a single record allocates
some 700 to 900 bytes more, because it rewrites the block of its neighbours. Decoding a slab of one entry
allocates 184 bytes more, for the arrays of its lanes. Both happen once per maintenance, not per record.

Slots: 20 neighbouring records with changed flags write one slot instead of 20, a first load of 20,000
records 530 instead of 40,002. Looking up flags takes one slot instead of two, and with rows outside
the first slot one plus one per 2,048 columns, as before. A slab has a quarter of the chunks on SH1. The work
budgets hold unchanged.

Instructions were not counted: the machine offers no hardware counters. No time was measured.

## Choices

Each line is a decision a maintainer could take differently. The recommendation is what the
specification says and the code does.

| # | Question | Recommendation | What the other choice costs |
|---:|---|---|---|
| 1 | Record keys per flag block | 1,024 | 256: 10 % more bytes on SH1, less rewritten by a one-record change. 4,096: 15 % more on SH1, 25 % less on the own store, and a one-record change rewrites up to four times as much |
| 2 | Offsets inside a block | stride and packed residual | Plain 10-bit offsets: 0.9 MB more on SH1. A bitmap: 2.2 MB more, but a lookup needs no search |
| 3 | Scope of the flag dictionary | one per block | One per leaf, as the study proposed, needs the lane mode of the leaf (FMT-229), and still a key per record: 0.7 million keys on SH1 100k |
| 4 | A default flag row for the whole log | none | Would remove most flag blocks of SH1, where every record carries flags and few different rows occur; not counted. Then the unexceptional records are the ones that must be stored, and the choice of the default row must be kept right as data changes |
| 5 | Common divisor in number lanes | yes | Without it 1.55 MB more on SH1. With it one byte per lane where it does not help, and one 64-bit division per stored value on write |
| 6 | Value dictionary in number lanes | no | 0.8 % less on SH1, nothing on the own store, for a second form of every lane |
| 7 | Before and after values in one lane or two | one | Two: 0.03 MB less on SH1, 0.001 MB more on the own store, and one more lane header per column in every small commit |
| 8 | Record keys of a slab | variable-length gaps | Packed gaps: 20 % more on SH1, 12 % less on the own store. A slab is always read from its start, so random access has no user |
| 9 | Date and time text as numbers | no | Would shrink the `text` store, where time strings are most of a slab. Needs an exact text codec for ISO times with fractions and zones; the one in main covers dates and one fixed form |
| 10 | Slab reader | expands into the entries the maintainers already use | A column view read in place would avoid the row objects. It changes five consumers; no bytes change, so it can follow after 1.0 |
| 11 | Unpacking of slab lanes | 64-bit loads on the assembled bytes | Vector kernels need native memory. A slab is assembled from 2,048-byte slots into an array and is read once per maintenance |
| 12 | Checks of a flag lookup | header, length and the values it meets | All checks on every lookup would read the whole block; the page checksum already covers the bytes |
| 13 | Flag changes held in memory | up to 4,096 records or 1 MiB per maintenance | Writing at once would rewrite a block for each record in it. A larger buffer saves nothing on ordered data |
| 14 | Changed-cell bits beyond the last column | dropped | Keeping them costs up to 63 bits per shape for bits that nothing reads |
| 15 | Flag changes of a single record | rewrite its block | Costs 700 to 900 bytes of allocation more than the row form per maintenance. A slot per record avoids that and costs 25.7 MB instead of 1.1 MB on SH1 100k |
