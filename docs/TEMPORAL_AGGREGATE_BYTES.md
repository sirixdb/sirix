# Bytes of the stored temporal aggregates

What the stored aggregate structure ([TEMPORAL_AGGREGATE_INDEX.md](TEMPORAL_AGGREGATE_INDEX.md))
costs, lane by lane. Every number is a count of stored bytes, chunks or allocations. Nothing here is
a timing.

## How to repeat the counts

Two programs in the core test sources do the counting:

- `io.sirix.index.aggregate.TemporalAggregateCensusMain <derived resource directory> <tree=lanes>...`
  walks every revision of a `$derived` resource and counts each stored HOT leaf image once, however
  many revisions reach it.
- `io.sirix.index.aggregate.TemporalAggregateProbeMain build|probe` builds the JSON store below and
  counts the chunks read and bytes allocated by aggregate point reads. It prints a hash of all
  answers, so two versions of the code can be compared over the same content.

The stores:

- **SH1 t100k**: `BitemporalGenerateMain t100k`, loaded by `BitemporalSirixLoadMain`. Its valid times
  are whole days. Tree 0 groups by `grade` with two sums, tree 1 by `(sid, grade)` with the minimum
  and maximum of `cost`. The maintainer runs in the background during the load, so the number of
  parts and derived revisions varies a little from load to load.
- **Time of day**: 20,000 JSON records with valid times to the second over eight years, then 24
  commits of 200 changed records each (one record each in the small-change row). Tree 0 groups by a
  string with one sum, tree 1 by an integer with sum, minimum and maximum. Maintenance runs after
  every commit, so two loads store the same content.

There is no XML store in this list: temporal aggregates are declared over a JSON projection and
`TemporalAggregateIndexes` accepts only a JSON resource, so no XML resource holds this structure.

## Format 5: eight bytes per number

Counted at `e3fb06d`.

| Lane | SH1 t100k | Time of day |
|---|---:|---:|
| Leaf framing and common prefixes | 144,455 | 192,530 |
| Key suffixes: group heads | 1,771,090 | 3,883 |
| Key suffixes: parts | 729,939 | 58,845 |
| Key suffixes: headers and mappings | 92 | 0 |
| Slot directory, 2 bytes per slot | 648,462 | 97,450 |
| Slot length fields, 4 bytes per slot | 1,296,924 | 194,900 |
| Group-head values | 11,284,334 | 482,551 |
| Part values | 95,768,480 | 80,835,888 |
| Header and mapping values | 5,316 | 3,656 |
| **Total** | **111,649,092** | **81,869,703** |

Inside the part values:

| Lane | SH1 t100k | Time of day |
|---|---:|---:|
| Part headers | 3,882,752 | 171,616 |
| Endpoints | 1,582,936 | 2,024,400 |
| Counts and presence | 3,631,480 | 4,048,800 |
| Sums, 16 bytes each | 1,862,432 | 4,048,800 |
| Tree node identities | 11,669,456 | 18,272,464 |
| Tree node links | 11,669,456 | 18,272,464 |
| Tree node vector positions | 23,338,912 | 36,544,928 |
| Frequency vectors | 20,926,848 | 1,944,400 |
| Delta candidates and their directory | 17,204,208 | 409,808 |

SH1 holds 99,033 small deltas and 22,303 trees; the other store holds 4,733 and 630. 71,763 of the
SH1 deltas change only extrema and store no endpoint at all.

Leaf bytes added by the median publication after the build: 3,052 for one changed record and 168,185 for 200, both in the
time-of-day store.

Point reads, at random valid times over every group of the newest revision:

| Store and tree | Parts | Reads | Chunks per part | Bytes allocated per read |
|---|---:|---:|---:|---:|
| SH1 tree 0 | 4 | 20 | 2.500 | 13,425 |
| SH1 tree 1 | 36,898 | 40,000 | 1.334 | 11,492 |
| Time of day tree 0 | 54 | 300 | 2.240 | 80,990 |
| Time of day tree 1 | 1,091 | 10,000 | 2.392 | 27,602 |

## Format 6: narrow columns

The same stores, loaded again with the narrow form.

| Lane | SH1 t100k | Before | Time of day | Before |
|---|---:|---:|---:|---:|
| Leaf framing and common prefixes | 104,510 | 144,455 | 85,903 | 192,530 |
| Key suffixes: group heads | 491,439 | 1,771,090 | 4,107 | 3,883 |
| Key suffixes: parts | 311,699 | 729,939 | 30,674 | 58,845 |
| Key suffixes: headers and mappings | 1,245 | 92 | 185 | 0 |
| Slot directory, 2 bytes per slot | 622,106 | 648,462 | 49,240 | 97,450 |
| Slot length fields, 4 bytes per slot | 1,244,212 | 1,296,924 | 98,480 | 194,900 |
| Group-head values | 2,810,470 | 11,284,334 | 108,374 | 482,551 |
| Part values | 20,519,795 | 95,768,480 | 27,306,242 | 80,835,888 |
| Header and mapping values | 11,836 | 5,316 | 8,776 | 3,656 |
| **Total** | **26,117,312** | **111,649,092** | **27,691,981** | **81,869,703** |

SH1 shrinks to 23 % and the time-of-day store to 34 %. The second store gains less because its valid
times are milliseconds: a node identity then needs about 47 bits, where whole days need 23.

Inside the part values:

| Lane | SH1 t100k | Time of day |
|---|---:|---:|
| Part headers and descriptors | 2,598,579 | 176,492 |
| Endpoints | 747,940 | 1,156,317 |
| Counts and missing values | 201,160 | 196,354 |
| Sums | 642,257 | 768,383 |
| Tree node identities | 5,149,694 | 13,278,733 |
| Tree node links | 3,051,868 | 7,344,716 |
| Tree node vector positions and sizes | 3,331,750 | 4,532,345 |
| Frequency vectors | 3,443,222 | 285,258 |
| Delta candidates | 1,311,125 | 36,494 |

The two tables "inside the part values" count a whole part for every stored copy of its first chunk,
so their sums differ a little from the lane above.

Leaf bytes added by the publications after the build, in the time-of-day store:

| Changed records per commit | Median before | Median now | All 24 commits before | All 24 commits now |
|---|---:|---:|---:|---:|
| 1 | 3,052 | 1,156 | 319,934 | 390,088 |
| 200 | 168,185 | 86,099 | 42,233,244 | 14,487,061 |

The sum for one changed record grew. [Commits of one record](#commits-of-one-record) says why, and why
the narrow form writes fewer bytes over a longer history.

Point reads, with the same random valid times. The answer hashes of both formats are equal in every
row. The first SH1 row makes 8,000 reads and not 20, because over 20 reads the loading of classes
outweighs the reads.

| Store and tree | Reads | Chunks per part | Before | Bytes allocated per read | Before |
|---|---:|---:|---:|---:|---:|
| SH1 tree 0 | 8,000 | 1.562 | 2.531 | 4,348 | 10,040 |
| SH1 tree 1 | 16,000,000 | 1.001 | 1.334 | 1,847 | 8,544 |
| Time of day tree 0 | 300 | 1.528 | 2.240 | 30,625 | 80,990 |
| Time of day tree 1 | 10,000 | 1.652 | 2.392 | 13,077 | 27,602 |

`TemporalAggregatePointWorkBudgetTest` keeps these counts from growing: its limits are the counts of
format 5 for fixed histories.

**Whole bytes instead of bits.** With every width rounded up to whole bytes, the parts would take
26,454,807 bytes in SH1 instead of 20,517,827 (29 % more), and 32,531,717 instead of 27,777,920 in the
time-of-day store (17 % more).

**Merges.** A part's tier follows its weight, the count of its numbers, and not its bytes. The first
version of the code kept the bytes. `TemporalAggregateMaintenanceWorkBudgetTest` then failed: a
checkpoint of 256 or 4,096 rows fell one tier lower and would have been rewritten after 16 or 256
changes instead of 256 or 4,096.

**Not timed.** The paired timing of reads and commits (CONV-302) is still to come. The kit for it is
[temporal-aggregate-timing.sh](../bundles/sirix-benchmarks/scripts/temporal-aggregate-timing.sh). What
the format does more often than main is listed next.

## Work compared with main

The condition for this format is that neither reads nor commits become measurably slower. This list
names every operation known to do more work than main (merge base 1ca9f8879), how often it occurs and
what was done about it. A smaller size is no excuse for an entry.

The instructions were counted by stepping through the compiled code of one thread, after a warm-up.
They vary between runs with the decisions of the compiler, so a range is given where runs differed.
Bytes, chunks and heads come from the `count` stage of the kit, over the same content in both forms.

That stage counts 29 operations. More than 2 % above main are the read calls of two of the 22 cold
reads, the bytes of one, and the stored bytes of one of the seven writes. Allocation is lower in 23
operations and within 2 % in 6. No read looks at more chunks or heads. All four entries are in the
table.

| Operation | Main | Now | How often |
|---|---:|---:|---|
| Decode a head of 1 part, instructions | 400 to 435 | 535 to 550 | each group read, each changed group |
| 8 parts | 870 to 880 | 845 | |
| 16 parts | 935 to 1,250 | 1,190 to 1,220 | |
| 91 parts, the most a head can have | 3,200 to 6,170 | 4,790 to 5,800 | |
| Encode a head of 1 part, instructions | 220 | 340 to 370 | each changed group |
| 8 parts | 315 | 600 to 610 | |
| 16 parts | 410 | 840 to 1,340 | |
| 91 parts | 1,290 | 2,580 to 3,880 | |
| Write a group key of two integers | 85 to 90 | 260 to 300 | each group read by key, each changed group |
| Write a part key | 35 | 105 to 135 | each chunk read or written |
| List 20 heads with 169 parts, without reading a part | 96,000 to 98,000 | 84,000 to 117,000 | grouped reads |
| Cold point read of SH1, sums, read calls | 8.7 to 9.3 | 11.0 | first read after the page cache is lost |
| Cold point read of SH1, extrema, read calls | 23.3 | 24.1 | the same |
| Cold grouped read of the time-of-day store, bytes read | 13,864,287 | 14,837,718 | the same |
| Publication of one changed record, 1,500 rows, bytes stored | 13,050 | 22,212 | 40 commits; see [below](#commits-of-one-record) |

**Heads.** Main copied eight bytes per part. A narrow part id needs a shift, a mask and an addition, so
a head of few parts stays dearer. Decoding copied both arrays a second time and read each field on
its own; now it copies nothing twice and reads id and tier with one load. The arrays a caller gets
are still copies. For encoding, joining several fields in one word before storing it was tried and
took more instructions (2,658 to 3,450 for 91 parts), so it was not kept. A second stored form for
small heads is ruled out. What is left does not matter for a commit: a publication encodes one head
for each changed group and tree, at most 4 for one changed record and 177 for 200. Decoding and
encoding a head of up to 16 parts takes at most about 1,200 instructions more than main, so for one
record it is at most 0.1 % of the 5.0 million instructions of the publication. The whole publication
fell from 5.11 to 5.00 million.

**Keys.** Numbers in keys are written without a loop. That took a key of two integers from 340 to
about 260 instructions and a part key from 120 to about 105. Every point read builds one group key and
some part keys, and still needs fewer instructions as a whole (next table).

**Listing heads.** Both forms visit the same heads. About 4,000 of the instructions per listing are the
decoding above; the rest is code of the shared index cursor, which the compiler inlines differently
from run to run. A grouped query that lists the heads and reads their parts needs fewer instructions.

**Cold reads.** A leaf of narrow parts holds about three times as many parts. More of them changed
within the three revisions that a leaf is assembled from, so more often a second or third fragment
of the leaf has to be read. The number of read calls grew in the two point reads above and the
bytes in one grouped read. In the same reads the other figure fell: 22 % and 45 % fewer bytes, and
28 % fewer calls. All other cold reads need no more of either. Fewer fragments would need another
rule for splitting leaves, which all indexes share, so nothing was changed. The timing of these three
reads is the first to look at.

**Allocation of a publication** is no longer an entry: 564 to 399 kB for one record in 1,500 rows,
1,066 to 674 kB in 20,000 rows, 20.4 to 16.7 MB for 200 records. The commit before it allocates the same
within 1 % over 200 commits.

Whole reads, instructions per read, main against now:

| Store and tree | Point read | Grouped read |
|---|---|---|
| SH1, sums | 13,339 to 14,225 → 7,913 to 7,964 | 65,723 → 46,931 |
| SH1, extrema, last revision | 41,378 to 46,949 → 29,422 | |
| SH1, extrema, first revision | 8,901 → 8,787 | |
| Time of day, sums | 112,126 → 66,001 | |
| Time of day, extrema | 101,790 → 69,732 | |
| One part per group, sums | 6,420 to 6,453 → 5,518 to 5,620 | |
| One part per group, extrema | 12,025 → 7,960 | |
| Many deltas, sums | 45,002 to 47,878 → 44,298 to 45,787 | 278,608 to 306,156 → 264,524 to 268,572 |
| Many deltas, extrema | 116,733 to 118,536 → 70,776 | 2,319,512 → 1,536,843 |

Point reads of many deltas for the sums are level, within the variation of the compiler. The figures
for the other trees were counted before a delta candidate was read with two loads instead of four;
that change lowered the two extrema rows for the last revision of SH1 and for many deltas.

Elapsed time of one of these reads is above main: the sum of one group over many deltas, read with an evicted page
cache in reads 11 to 30 of a new process, takes 1.73 ms against 1.47 ms (+15.9 %, and +12.5 % in a second run of 20
pairs). The checksums of the 17 pages it reads take 255,710 of its 2.64 million instructions until the last compiler
tier has their loop, and 40,727 afterwards. It was accepted on 2027-01-01 until every page checksum is a CRC32C
([decision](FORMAT_PULL_REQUEST.md#decisions-of-the-project-owner)).

### Commits of one record

Over 24 commits of one record, main stored 319,934 bytes in the time-of-day store and the narrow form
390,088. The cause is not a wider part but the leaf it lies in. An index leaf is stored again as a whole
when its last whole image leaves the window of three revisions. Every publication touches the leaf
with the header, the changed heads and the newest parts. In a small tree that leaf also holds
checkpoint chunks and all revision mappings, which did not change, and they are stored again with it.
Parts on main are three to four times as large, so its leaves split earlier and the touched leaf
kept less of such content. Main has the same effect in smaller stores.

Mean bytes stored per commit of one record, over 200 commits:

| Rows | Main | Now |
|---:|---:|---:|
| 1,000 | 18,448 | 18,744 |
| 1,500 | 16,193 | 20,247 |
| 2,000 | 15,239 | 18,101 |
| 3,000 | 17,239 | 20,438 |
| 4,000 | 18,202 | 14,296 |
| 5,000 | 18,959 | 17,960 |
| 6,500 | 19,011 | 14,990 |
| 10,000 | 22,942 | 15,780 |
| 20,000 | 39,157 | 19,359 |
| 30,000 | 48,784 | 16,908 |

The first 24 commits at 20,000 rows still store more, 443,872 against 373,344 bytes in this series.
Up to 3,000 rows the narrow form stores 2 to 25 % more over the first 200 commits. The difference
depends on where in its history a store is: the `count` stage begins after its warm-up commits and saw
16,653 against 25,434 bytes per publication over 200 commits at 1,500 rows. With the commit of the
record itself, of about 97,000 bytes in both forms, that is 7 % more. Over the first 1,200 commits the
narrow form stores less there too: 20,554 against 22,343 bytes per commit at 1,500 rows, and 19,840
against 26,863 at 300 rows.

This part alone does not remove it. TXN-313 and the leaf sections remove the case of 20,000 rows and most of the
others. What is left goes with a limit on the leaves of the aggregate tree (FMT-604): a leaf splits before its slots
take more than 10,320 bytes, five full chunks. With a limit of two chunks (4,128 bytes), the first one tried, a
publication of one record stored 6,117 bytes at 1,500 rows where main stores 15,402, and 11,050 against 35,194 at
20,000 rows; with five chunks the store grows by 1 % more for each commit than with two, and by 23 % less than on
main. The instructions, and what the limit costs reads, are
[counted with the joined format](FORMAT_INTEGRATION.md#small-aggregate-trees). The publication runs after the
commit has returned. The kit times this case as `commit/1500/1` and `publish/1500/1`; 1,500 rows are the worst size
of the table.

## Decided choices

**The maintainer accepted the 12 choices below on 2026-12-25.** They can be changed until the 1.0
format is frozen. The specification,
[FMT-601 to FMT-605](../spec/FMT-disk-format.md#temporal-aggregate-slots-fmt-601-to-fmt-605), has them
as accepted. The last column says what the other choice costs.

The acceptance has a condition, set by the maintainer on the same day for every part of the 1.0 storage
format: no measurable slowdown, for reads and for commits. A part that is measurably slower than main
does not go in as it is, and smaller size is no excuse for it.

| Choice | Accepted | The other choice |
|---|---|---|
| Width of a column | Bits, 0 to 64 | Whole bytes: a read saves a shift and a mask, the parts grow by 29 % and 17 % in the two stores above |
| One width for a whole part | One base and width per column and part | One per block of rows: narrower in long parts, but a read needs the block header first, which can lie in another chunk |
| Rows or columns inside a part | The fields of a row lie together | Pure columns: a whole column could be read with SIMD, but one sums row or node would spread over several chunks. No read of this structure scans a whole column; only the background fold does |
| Presence | Stored as missing values, count minus presence | Presence itself: one subtraction less, one full column more where no value is missing |
| Prefix counts of a frequency vector | Stored as the excess over the entry number | The counts themselves: one subtraction less, several bits more per entry where values are distinct |
| Interval ends of candidates | Ranks into the endpoint table | The coordinates themselves: no extra endpoint for changes that touch only extrema, but two wide coordinates per candidate |
| Packed fields at a chunk boundary | Chunks overlap by 8 bytes | No overlap: saves 8 bytes per chunk after the first, but a field can then need two chunk reads |
| Part length | Computed from the header | Stored: a few bytes per part, and one more fact that can disagree |
| What the merge tiers follow | The weight of a part, its size in the old form divided by 8 | The stored bytes: no weight to define, but checkpoints are rewritten up to 16 times as often |
| Group keys | Shortest integers and string lengths, for the aggregates and the change log together | The old items: nothing changes in the change log, and every group-head slot keeps up to 7 zero bytes per integer (about 1.3 MB in SH1 t100k) |
| Slot directory and length fields (6 bytes per slot) | Unchanged: they belong to the HOT leaf that all index types share (FMT-211, FMT-212, FMT-217). Only the number of slots falls | Packed lengths in this index alone: the packed leaf writer was measured slower on cold reads and commits and withdrawn for 1.0 (FMT-217) |
| Header and revision-mapping slots | Unchanged, 20 and 40 bytes | Narrow: a few dozen bytes per derived commit, 16 of them a random identity that cannot shrink |
