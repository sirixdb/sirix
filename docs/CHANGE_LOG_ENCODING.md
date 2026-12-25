# Change-log encoding: counts and choices

This report belongs to the requirements [FMT-237 to FMT-239](../spec/FMT-disk-format.md#fmt-237--change-log-slab-columns).
It counts the bytes of the projection change log (index type 13) lane by lane, before and after the
log was stored as columns and flag blocks. It contains counts only, no timings.

## Decision

The maintainer accepted recommendations 1 to 15 under [Choices](#choices) on 2026-12-24 and
recommendations 16 and 17 on 2026-12-25. By 16 the rule "one slot for a passed leaf" stays limited to the
change log for now. By 17 a change-log leaf takes at most 16,512 bytes, or 33,024 if all its slots belong to
one slab. All can still be changed until the 1.0 format is frozen, and all are subject to the condition below.

On 2026-12-25 the maintainer set a condition for every part of the 1.0 format: **no measurable slowdown,
for reads and for commits.** A part that is measurably slower than main does not go in as it is, however
much smaller it is. [What costs more than before](#what-costs-more-than-before) lists every operation that
does more work than on main. Whether any of it can be measured decides
[`change-log-timing.sh`](../bundles/sirix-benchmarks/scripts/change-log-timing.sh) on the measuring
machine; that has not run yet. Counting for this list led to recommendation 17.

## Who pays and who gains

The log of a projection is written only while a temporal aggregate index is declared on it. The sizes
below therefore apply only to resources with such an index, and there only to the projections it reads. A
resource without one stores no change log and gains nothing from this encoding.

* Without a declaration on the projection, its maintenance neither captures rows nor writes a slab
  (`AbstractIndexController.bindAggregateDependents`,
  `ProjectionIndexChangeListener.aggregateMaintenanceEnabled`).
* The first declaration writes the flags of all exceptional records (`TemporalAggregateIndexes.build`,
  `ProjectionChangeLog.initialize`). From then on every commit that maintains the projection pays for a
  slab, an empty one if no record changed, for its flag blocks and for the operand blocks of each index.
* The readers are the background maintainer of the aggregate, which reads the slabs, and queries that the
  aggregate answers. These check the publication identity of a slab, and they read operand blocks for
  revisions the maintainer has not reached. Other queries do not open the log.
* Dropping the last declaration ends the writing. What is stored stays, as part of the older revisions,
  and a later declaration builds the flag blocks again.
* The hidden `$derived` resource keeps folded summaries in a tree of the same index type. It exists under
  the same condition.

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

## After (slab columns, flag blocks and the rule for passed leaves)

The same programs over stores built again from the same inputs. Stored bytes of change-log leaves:

| Lane | SH1 100k before | after | own `typed` before | after | own `text` before | after |
|---|---:|---:|---:|---:|---:|---:|
| leaf headers, common prefixes, frame length | 305,120 | 123,157 | 17,370 | 5,888 | 17,370 | 6,155 |
| flags: values | 9,010,521 | 981,729 | 345,420 | 73,274 | 345,420 | 73,274 |
| flags: directory, keys, lengths | 16,713,962 | 128,511 | 639,628 | 28,928 | 639,628 | 28,928 |
| slab chunks: values | 17,964,433 | 4,355,687 | 1,068,671 | 206,962 | 1,633,049 | 589,472 |
| slab chunks: directory, keys, lengths | 61,513 | 14,984 | 3,802 | 1,261 | 5,748 | 3,085 |
| slab extents, all lanes | 852 | 750 | 780 | 1,639 | 780 | 1,603 |
| operand blocks and their headers, all lanes | 11,494,211 | 10,269,060 | 315,103 | 206,796 | 315,103 | 194,386 |
| other | 712 | 674 | 563 | 646 | 563 | 619 |
| **change-log leaves** | **55,551,324** | **15,874,552** | **2,391,337** | **525,394** | **2,957,661** | **897,522** |
| whole data file | 473,686,016 | 431,742,976 | 25,559,040 | 25,559,040 | 42,336,256 | 42,336,256 |

SH1 25k: 15,005,882 to 4,206,069 bytes of change-log leaves. No commit of the own stores or of SH1 100k
stores more bytes of its log than on main.

Two rules about leaves are part of these numbers: one slot for a leaf passed on the way (see *A small commit*)
and leaves of limited size (recommendation 17). This was their effect one after the other:

| Store | Columns and flag blocks only | with the rule for passed leaves | and small leaves |
|---|---:|---:|---:|
| SH1 100k, tree of 3,263 leaf images | 16,614,024 | 15,835,719 | 15,874,552 (one tree) |
| SH1 100k, tree of 4,832 leaf images | 17,640,363 | 16,000,140 | |
| SH1 25k | 4,508,547 | 4,227,657 | 4,206,069 |
| own `typed` | 1,022,868 | 922,529 | 525,394 |
| own `text` | 1,569,596 | 1,066,820 | 897,522 |

Two builds of one store differ by some percent. Publication identities are random and part of the
operand-block keys, and SH1 100k came out with one of two trees. The two middle columns compare builds of equal
shape, 25k with equal identities; the last column is one build with random identities.

* The encoding of an operand block did not change. Its total moves because the counts are of leaf
  fragments: a leaf now holds the slots of more revisions, and a fragment that carries older slots
  forward counts them again. For the same reason the slab values of the own store are more than the
  columns counted above. Smaller leaves hold the slots of fewer revisions, so that less is carried.
* Data files grow in steps, so that the own stores show no difference in file size. The framed bytes
  of `typed` went from 20,515,448 to 18,602,050, those of `text` from 36,350,131 to 34,243,192.
* The log of the own store, the one with real times of day, shrinks by 78 % (`typed`) and 70 %
  (`text`), that of SH1 by 71 %.
* Keys, directory entries and lengths of all slots are now 0.23 MB of the SH1 100k log. That is what
  FMT-239 can still save.

### A small commit

Change-log bytes of the five commits of the own store that change one number each. "Columns" is the new
encoding with the writer as it was, "after" adds the rule of FMT-237 for leaves passed on the way:

| Commit | `typed` before | columns | after | `text` before | columns | after |
|---|---:|---:|---:|---:|---:|---:|
| 22 | 36,322 | 382 | 382 | 51,241 | 67,635 | 662 |
| 23 | 868 | 17,160 | 17,160 | 936 | 425 | 425 |
| 24 | 36,318 | 17,200 | 17,200 | 51,176 | 67,558 | 34,051 |
| 25 | 838 | 367 | 367 | 906 | 409 | 409 |
| 26 | 837 | 366 | 366 | 905 | 1,142 | 674 |
| all five | 75,183 | 35,475 | 35,475 | 105,164 | 137,169 | 36,221 |

With small leaves in addition, commits 22 to 26 take 2,138, 665, 647, 640 and 639 bytes in `typed` (4,729 in
all) and 2,181, 707, 689, 682 and 681 in `text` (4,940 in all). Every one is smaller than on main; commits 23
and 24 were not before. The explanation below is that of the first two steps.

**Why `text` grew.** Commit 22 has the same five new slots before and after the change of encoding, apart
from the smaller slab. Everything else it stored were slots of older revisions, none of them changed:

| Commit 22 of `text` | Before | Columns | After |
|---|---:|---:|---:|
| new: slab chunk and extent, 2 slots | 282 | 208 | 208 |
| new: operand block, 1 slot | 118 | 117 | 117 |
| new: operand header, 1 slot | 99 | 98 | 98 |
| unchanged: slab leaf | 43,026 (21 slots, r20) | 51,542 (28 slots, r20 and r21) | 62 (1 slot) |
| unchanged: operand block leaf | 7,617 (4 slots) | 15,501 (10 slots) | 79 (1 slot) |
| unchanged: operand header leaf | 99 (1 slot) | 169 (2 slots) | 98 (1 slot) |
| **all** | **51,241** | **67,635** | **662** |

Of the 51,542 bytes of the slab leaf, 51,207 are values, 140 keys, 168 directory entries and lengths.

1. A HOT node compares selected bits of a key only. The key of slab 22 (binary 10110) agrees with those of
   slabs 20 and 21 in the bits the nodes above compare, so its search ends at their leaf. Its place is a
   leaf of its own beside it.
2. The insert copies the leaf at which the search ends before it compares the whole key. The copy joins the
   commit with no changed slot.
3. The serializer writes a copy without a changed slot as a full image.

So the cost was there before, for each slab that got a leaf of its own, and it is the size of the leaf beside it. A
slab of `text` took 43 kB in the old form, and a leaf of 64 kB held one. It takes 26 kB now, and the leaf holds
two. Smaller slabs made the image that is stored for nothing larger.

**What changed.** After each slot the change log marks one slot, the first with the shortest value, in a leaf
that was copied and not changed. The serializer then writes a fragment of one slot. Nothing about the
format or the fragment chain changes; the fragment is smaller than the image it replaces. The bytes stored up to any commit cannot grow: a slot is stored again only when its
last copy leaves the versioning window, and the full image stored it no later than that. A single
commit can: it may have to carry a slot that the image of an earlier commit would have covered.
In the five comparisons above, no commit is larger with the rule.
No slot is searched twice and nothing is allocated.

**What remained.** Commit 24 of `text` stored 25,801 bytes of slab 17 and 7,746 of operand blocks again,
because their last copies leave the window of three revisions. That is the price of `SLIDING_SNAPSHOT` for
any leaf that takes part in a commit, and it is bounded by what a leaf may hold: recommendation 17
limits that. It could go entirely only if a passed leaf did not take part at all: the
insert would have to compare the key before it copies, or the commit would have to take the copy and its
fragment chain back. Both change the insert or commit path of every HOT index, which this part does not
touch. The other HOT indexes still store passed leaves in full. One call after their insert would
give them the same rule; its effect there is counted in a separate task.

### Size of a leaf

Smaller slots made fuller leaves, and a commit that takes part in a leaf stores again what leaves the versioning
window. That made small commits store up to 45,000 bytes where main stores 9,000. A limit on leaf bytes
removes it, but one limit for all leaves splits a slab of values that hardly pack. Counted with 2,000 records and
24 revisions; "long" slabs hold 200 records with texts of 300 characters that never repeat:

| Per operation | Main | 16,384 for all | 16,512 for all | 33,024 for all | **16,512, and 33,024 for one slab** |
|---|---:|---:|---:|---:|---:|
| read a long slab: leaves | 6.00 | 15.92 | 9.00 | 5.00 | **5.00** |
| read a long slab: read calls | 18.2 | 38.3 | 24.5 | 16.5 | **16.5** |
| write a long slab: bytes stored | 169,262 | 127,724 | 128,825 | 130,956 | **130,956** |
| write a slab of one record: bytes stored | 6,798 | 3,137 | 3,147 | 4,911 | **3,147** |
| commit of one record: bytes stored | 10,233 | 10,175 | 10,175 | 10,447 | **10,175** |
| commit of 200 records: bytes stored | 100,712 | 74,767 | 74,767 | 76,674 | **74,767** |
| commit of 5,000 inserts: leaves | 50.0 | 43.4 | 45.6 | 37.6 | **38.8** |

With 33,024 for all, a commit of one record is larger than on main; with 16,384 or 16,512 for all, reading a long
slab loads more leaves than on main. The rule with two limits is the only one of the four that does neither.
The limits are eight and sixteen full chunks with their keys and lengths.

## What costs more than before

The list the condition of 2026-12-25 asks for. Every number is counted; none is an elapsed time. Where
user CPU time is given, it was measured on a busy container with the steps of the kit. "Main" is
1ca9f8879, the merge base at the time. Three sources:

* the stage `count` of [`change-log-timing.sh`](../bundles/sirix-benchmarks/scripts/change-log-timing.sh),
  which runs the same operation with both arms: bytes allocated, slots and bytes stored, leaves and older
  fragments loaded, read calls and bytes read. Here with 2,000 records and 12 revisions;
* the same steps with escape analysis off, which counts objects that a fully compiled run may not create;
* cachegrind for instructions and cache misses (48 kB first level, 2 MB last level). The container has no
  hardware counters. A step costs a few hundred instructions more or less from run to run.

### Found and removed

| Operation | Main | This part, before | Now | What was done |
|---|---:|---:|---:|---|
| commit of one record, bytes stored | 9,885 | up to 45,000 | 9,823 | leaves of limited size, see [above](#size-of-a-leaf) |
| first read of a slab, read calls (point query, last revision) | 59.0 | 4 more | 59.0 | a slot is taken from the newest fragment that holds it; older ones are no longer loaded |
| maintenance after a commit of one record, read calls | 53.0 | 12 more | 52.5 | the same |
| one changed flag row in a block of many rows: slots written, bytes allocated | 2, 4,736 | whole block rewritten | 1, 4,742 (4,978 against 5,676 without escape analysis) | rows share parts of 256 bytes, and only the parts that change are read and written |
| lookup of a row outside part 0, bytes allocated | 344 | 454 | 88 | read in place, without a key, a view or a copy of the part |
| lookup of a row outside part 0, user CPU time | 0.60 to 0.64 µs | 0.78 to 1.04 µs | 0.54 to 0.55 µs | the packed cells are expanded eight at a time, not one by one |
| lookup of a record without flags, bytes allocated | 32 | 40 | 0 | the same |
| insert and removal of one record with flags in part 0, bytes allocated | 6,625 | more than main | 6,551 | arrays, key and work area are kept between maintenances |
| slab of one record, bytes allocated to write it | 592 | 624 | 488 | a slab whose entries have one shape needs no map of shapes |
| read of a slab of 200 records with long texts that never repeat: leaves, read calls | 6.0, 18.2 | 15.9, 38.3 | 5.0, 16.5 | a leaf that holds one slab only may take twice the bytes |
| slab of 200 records with 64 columns, each with flags of its own: instructions to write / read | 4.56 / 4.02 million | 4.77 / 6.78 million | 2.91 / 2.64 million | what a column stores of each shape is worked out once |

### What remains

| # | Operation | Main | Now | Why it is not removed | How often |
|---:|---|---:|---:|---|---|
| 1 | insert and removal of one record whose block keeps its rows outside part 0, two maintenances | 6,888 bytes allocated, removal writes 2 slots | 8,711 bytes, 3 slots | The last row moves into the gap, so that no part is stored for rows nobody uses. A gap left open would cost its bytes in every later commit that carries the part | No block of the four stores: 0 of 3,685 have rows outside part 0. A full block of 1,024 records takes about 250 different flag rows of eight columns for that, or 50 of 64 columns |
| 2 | flags of one record change, rows outside part 0 | 4,736 bytes allocated, 2 slots | 4,742 bytes, 1 slot | The part is copied out of the leaf before it is changed | as 1 |
| 3 | insert of a record with flags | no lookup | one lookup of part 0 | The block has to be read to be changed. In exchange one slot is written, not two | Once per block and commit, not per record: SH1 100k inserts 7,830 records per commit and stores 585 flag slots |
| 4 | stored bytes of one changed flag row | 2 slots, 37 bytes with keys and lengths | part 0 of its block, at most 2,048 bytes, 67 on average on SH1 100k, 41 in `typed` | It is what makes 1.4 million slots 14,636 | None of the 155,768 updates in the four stores changes flags; inserts and deletes do |
| 5 | one value far from all others in a column of a slab, 200 inserts | 7,290 bytes, 24,000 allocated | 10,189 bytes, 41,936 allocated; reading it allocates less, 50,680 to 39,608 | A lane has one width, at most 64 bits a value. Exceptions would be a second form of every lane | None of the 594 lanes of the four stores is widened by 8 bits or more by one value. The worst case is 8 bytes a value |
| 6 | writing and reading a slab of 200 records: first-level cache misses | write 3,285, read 2,111 | write 5,843, read 9,281 | The columns are passed one after the other over row objects. Last-level misses fall (835 to 238, 1,397 to 1,083) and so do instructions (1.06 to 0.24 and 1.00 to 0.28 million). User CPU time falls from 310 to 23 µs and from 312 to 29 µs | every slab |
| 7 | lookup of a record without flags, 64 columns | 2,365 to 3,056 instructions between runs, 0.34 µs of user CPU time | 2,609 instructions, 0.22 µs | The header of the block is read and checked, but part 0 replaces two slots and the tree is smaller. No more expensive than on main as far as this can be counted | every record without flags that a maintenance asks for |
| 8 | bytes read by a point query in an empty cache, first revision | 122,163 | 127,553 | Same leaves and read calls. The leaf with the slab's identity also holds chunks, up to 33,024 bytes in one leaf; on main up to 65,536 | First read of a revision after opening. In the last revision it is 408,442 against 374,423 |
| 9 | new slot in the change log | | one scan of the slots of the leaf it passes, once per leaf and commit | It finds the slot that is stored instead of the whole leaf | A leaf of flag slots has at most 16,512 bytes, some 200 slots |
| 10 | insert into any other HOT index | | one comparison of a field with null | The limit on leaf bytes belongs to the shared insert | every insert |
| 11 | commit that changes the flags of one record, bytes stored | 11,148 | 11,384 | The block of up to 1,024 records is one slot, stored again with its changed row | In the 24-revision store it is 11,374 against 11,290: which leaf leaves the versioning window decides |
| 12 | maintenance of the aggregates from the log after a commit of one record, leaves loaded | 6.09, 405,944 bytes allocated | 6.62, 407,808 bytes | Limited leaves are more leaves. Read calls: 52.96 to 52.52. The outlier of row 5 loads 7.19 leaves against 8.69, with read calls 64.30 to 64.94 and bytes read 98,831 to 91,928 | every maintenance from the log |
| 13 | point query in an empty cache, last of 24 revisions | 47 read calls, 349,000 bytes | 48, 391,000 | Not the log: strace shows the same reads of the index. Two record-page fragments now lie 42 kB apart in the smaller file, and the reader takes them in one call as it always does for near ones | Depends on where pages fall in the file; with 12 revisions 408,442 against 374,423 |
| 14 | commit of a slab of long texts that never repeat: read calls | 73.4 | 76.9 | After a split the HOT writer checks the path and loads its small child nodes, 1 kB each; how many there are swings (55 to 87 in windows of 300 commits, on both arms). Bytes read fall from 243,865 to 199,018, bytes stored from 169,782 to 131,228 | mean of 3,000 commits; only slabs that hardly pack split leaves in every commit |
| 15 | aggregate query in an empty cache, last revision: read calls | 480 | 485 | Same 335 leaves and 27 older fragments. Not traced; probably as 13, because the pages lie elsewhere in the smaller file. Bytes read fall from 1,700,903 to 1,501,190 | as 13 |
| 16 | reads of revisions the aggregates trail, in an empty cache: older fragments | 35 | 37 | Leaves fall from 35 to 31 and read calls from 119 to 106 | as 12 |
| 17 | maintenance that changes the flags of one record: user CPU time per step, 200,000 steps | 3.8 to 4.8 µs insert and removal, 2.1 to 2.6 µs change | 4.7 to 5.8 µs insert and removal, 2.0 to 2.1 µs change; with rows outside part 0 18 to 21 and 6.3 to 7.4 µs | The whole index of the block, up to 1,024 records, is read, checked and packed again. A slot for each record would avoid that and is what main has. Unpacking in runs instead of value by value has taken off a microsecond | Once per block and commit. The same count gives a whole commit 8 ms and more, so rows in part 0 add 0.01 % and rows outside, which no real store has (see 1), 0.2 % |

Page faults rise in some counts, such as the load of 20,000 flags. Less is allocated, so that no
collection falls into the counted window and the heap is touched for the first time instead of again.

## Choices

Each line is a decision a maintainer could take differently. Choices 1 to 15 were accepted on 2026-12-24,
choices 16 and 17 on 2026-12-25. All are open to change until the 1.0 format is frozen, on the condition of no
measurable slowdown. The specification says and the code does what the third column names.

| # | Question | Accepted recommendation | What the other choice costs |
|---:|---|---|---|
| 1 | Record keys per flag block | 1,024 | 256: 10 % more bytes on SH1, less rewritten by a one-record change. 4,096: 15 % more on SH1, 25 % less on the own store, and a one-record change rewrites up to four times as much |
| 2 | Offsets inside a block | stride and packed residual | Plain 10-bit offsets: 0.9 MB more on SH1. A bitmap: 2.2 MB more, but a lookup needs no search |
| 3 | Scope of the flag dictionary | one per block | One per leaf, as the study proposed, needs the lane mode of the leaf (FMT-239), and still a key per record: 0.7 million keys on SH1 100k |
| 4 | A default flag row for the whole log | none | Would remove most flag blocks of SH1, where every record carries flags and few different rows occur; not counted. Then the unexceptional records are the ones that must be stored, and the choice of the default row must be kept right as data changes |
| 5 | Common divisor in number lanes | yes | Without it 1.55 MB more on SH1. With it one byte per lane where it does not help; the writer divides at most 64 times per lane and multiplies otherwise |
| 6 | Value dictionary in number lanes | no | 0.8 % less on SH1, nothing on the own store, for a second form of every lane |
| 7 | Before and after values in one lane or two | one | Two: 0.03 MB less on SH1, 0.001 MB more on the own store, and one more lane header per column in every small commit |
| 8 | Record keys of a slab | variable-length gaps | Packed gaps: 20 % more on SH1, 12 % less on the own store. A slab is always read from its start, so random access has no user |
| 9 | Date and time text as numbers | no | Would shrink the `text` store, where time strings are most of a slab. Needs an exact text codec for ISO times with fractions and zones; the one in main covers dates and one fixed form |
| 10 | Slab reader | expands into the entries the maintainers already use | A column view read in place would avoid the row objects. It changes five consumers; no bytes change, so it can follow after 1.0 |
| 11 | Unpacking of slab lanes | 64-bit loads on the assembled bytes | Vector kernels need native memory. A slab is assembled from 2,048-byte slots into an array and is read once per maintenance |
| 12 | Checks of a flag lookup | header, length and the values it meets | All checks on every lookup would read the whole block; the page checksum already covers the bytes |
| 13 | Flag changes held in memory | up to 4,096 records or 1 MiB per maintenance | Writing at once would rewrite a block for each record in it. A larger buffer saves nothing on ordered data |
| 14 | Changed-cell bits beyond the last column | dropped | Keeping them costs up to 63 bits per shape for bits that nothing reads |
| 15 | Flag changes of a single record | rewrite the first part of its block | It has at most 2,048 bytes, 67 on average on SH1 100k. Two slots per record write about 37 and cost 25.7 MB instead of 1.1 MB on SH1 100k. The 700 to 900 bytes of allocation it took more when this was accepted are gone |
| 16 | Leaves a new slot passes | one slot, for the change log only for now | The full image: 0.5 MB more in the `text` log of 26 revisions. The rule for every HOT index: its effect is counted in a separate task |
| 17 | Bytes in a change-log leaf | at most 16,512, or 33,024 if all slots belong to one slab | Counted under [size of a leaf](#size-of-a-leaf): with one limit for all leaves either a small commit or the read of a slab that hardly packs does more than on main |
