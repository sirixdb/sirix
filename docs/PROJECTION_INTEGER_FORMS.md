# Integer forms of projection columns: counted bytes

Working record for the integer lane of a projection BODY segment. Bytes are counted, not timed.
`ProjectionColumnCensus` (sirix-core test sources) walks every frame of `sirix.data`, so old
revisions count too. *Stored* includes frame length, envelope and alignment; *payload* is the
segment before the overflow page's outer codec (FMT-216).

## Stores

| Store | Built by | Page bytes | Projection bytes stored |
|---|---|---:|---:|
| SH1, tier `t100k`, 25 publications | `BitemporalGenerateMain`, `BitemporalSirixLoadMain` | 460,227,720 | 39,895,199 |
| JSON orders, 100,000 rows, 24 commits of 200 changed amounts | `ProjectionCensusStores json` | 27,277,000 | 7,286,628 |
| XML orders, 50,000 rows, one commit | `ProjectionCensusStores xml` | 7,106,864 | 1,127,084 |

The order stores have ten columns: `id`, `created` and `updated` with real seconds, `slot` on quarter
hours, `due` on whole days, `amount`, `price` in steps of 50, `status` with 8 codes, `customer` with
200 random 63-bit identifiers, `qty`.

## Before: totals per lane

| Store | Lane | Segments | Outer codec | Payload | Stored |
|---|---|---:|---:|---:|---:|
| SH1 | timestamps, whole days | 7,110 | 3,212 | 21,164,611 | 17,161,984 |
| SH1 | integers, own page | 13,197 | 0 | 20,557,178 | 20,748,648 |
| SH1 | integers, inline in leaves | 3,399 | 0 | 931,933 | 942,130 |
| SH1 | bodies without present cells | 1,102 | 0 | 36,366 | 39,672 |
| SH1 | record keys | 2,740 | 2,613 | 3,418,527 | 912,101 |
| SH1 | other projection payloads | 134 | 134 | 581,172 | 90,664 |
| JSON orders | timestamps, seconds | 196 | 0 | 481,384 | 484,320 |
| JSON orders | timestamps, whole minutes | 98 | 0 | 265,734 | 267,200 |
| JSON orders | timestamps, whole days | 98 | 0 | 290,734 | 292,200 |
| JSON orders | integers, 64-bit | 98 | 98 | 803,234 | 404,224 |
| JSON orders | other integers | 2,532 | 0 | 5,777,876 | 5,815,660 |
| XML orders | timestamps, seconds | 98 | 0 | 240,628 | 242,096 |
| XML orders | timestamps, whole minutes | 49 | 0 | 132,867 | 133,600 |
| XML orders | timestamps, whole days | 49 | 0 | 145,367 | 146,104 |
| XML orders | integers, 64-bit | 49 | 49 | 401,617 | 202,056 |
| XML orders | other integers | 245 | 0 | 389,335 | 392,988 |

A small commit of JSON orders, mean of 24 commits:

| Changed cells per commit | Page bytes | of which projection |
|---|---:|---:|
| 1 | 59,860 | 2,544 |
| 200 | 709,071 | 209,702 |

## What each form would make of the payload

Computed per segment from the decoded values; a form that is larger counts as today's size.

| Store and lane | Today | Common divisor | Dictionary | Dictionary, entries packed | Day and second as two lanes |
|---|---:|---:|---:|---:|---:|
| SH1, whole days | 21,164,611 | 7,586,050 | 16,584,456 | 8,255,305 | 7,489,805 |
| SH1, integers | 21,489,111 | 21,489,111 | 21,489,111 | 21,489,111 | 21,489,111 |
| JSON, seconds | 481,384 | 481,384 | 481,384 | 481,384 | 481,384 |
| JSON, whole minutes | 265,734 | 141,616 | 265,734 | 238,279 | 155,978 |
| JSON, whole days | 290,734 | 79,116 | 125,888 | 84,742 | 80,978 |
| JSON, 64-bit integers | 803,234 | 803,234 | 259,368 | 261,132 | 803,234 |
| JSON, other integers | 5,777,876 | 5,703,758 | 5,696,942 | 5,693,414 | 5,777,876 |

- **Real times of day save nothing.** The two JSON columns with real seconds stay at 481,384 bytes
  under every form. Their divisor is 1, and a row group's 1,024 times are nearly all distinct.
- **Day and second as two columns save nothing there either.** The day needs `log2(days)` bits and
  the second 17, together no fewer than `log2(days * 86400)`. Where the split wins at all, on whole
  days, it is the divisor form with an empty second lane.
- SH1's integer columns (ids, cost, quantity, grade) are uniform over their range: no form helps.

## After: the same stores written with FMT-240

| Store | Page bytes | Projection bytes stored | Change of the projection |
|---|---:|---:|---:|
| SH1, tier `t100k` | 449,291,016 | 29,905,695 | -25.0 % |
| JSON orders, loaded once | 9,767,144 | 1,761,620 | -21.8 % (was 2,253,772) |
| JSON orders, after 24 commits of 200 changed amounts | 26,784,848 | 6,794,476 | -6.8 % |
| XML orders | 6,860,792 | 881,012 | -21.8 % |

| Store | Lane that changed | Payload before | Payload after | Stored before | Stored after |
|---|---|---:|---:|---:|---:|
| SH1 | timestamps, whole days | 21,164,611 | 7,551,640 | 17,161,984 | 7,172,480 |
| JSON orders | timestamps, whole days | 290,734 | 79,116 | 292,200 | 80,488 |
| JSON orders | timestamps, whole minutes | 265,734 | 141,616 | 267,200 | 142,992 |
| JSON orders | price in steps of 50, status codes | | | 5,815,660 | 5,659,436 |
| XML orders | timestamps, whole days | 145,367 | 39,558 | 146,104 | 40,248 |
| XML orders | timestamps, whole minutes | 132,867 | 70,808 | 133,600 | 71,496 |
| XML orders | price in steps of 50, status codes | | | 392,988 | 314,884 |

The rows with price and status are the totals of all integers below 64 bits. Timestamps with real
seconds stay at 484,320 (JSON) and 242,096 (XML) bytes, SH1's integers at 21,690,778: to the byte what
they were. The outer codec still shrinks 1,055 of SH1's 7,110 timestamp segments, before 3,212, so a
cold read decompresses fewer of them.

A small commit writes what it wrote before: 59,860 page bytes for one changed cell and 709,071 for
200. The first version of the change wrote 66,538 and 722,943, because bodies that had become shorter
than 512 bytes moved into the HOT leaves, which every commit that touches them writes again. The
placement rule of FMT-240 keeps them in their pages. It also keeps the number of side pages, and with
it the page reads of a scan, at what they were: SH1 has 13,197 + 7,110 integer pages before and after.

## Statements of the study, checked against main (e3fb06d)

- *Scans work on the encoded values with SIMD.* Only in part. `ProjectionColumnSegmentFoldScan` reads
  the segment bytes, but unpacks a block of 1,024 values into a scratch array with a scalar loop
  (`ProjectionIndexRowGroupCodec.unpackInto`); the Vector API only compares that array
  (`ProjectionVectorKernels.compareWord`). Every other scan runs over columns decoded to 8-byte cells.
- *New column kinds.* Not needed. The width byte in front of the packed values already had 66 to 255
  reserved, so the forms are selectors of the same body.
- *Timestamps.* `ProjectionTemporalCodec` stores epoch seconds. A column with real times of day has
  divisor 1.

## What costs more than before

**Condition of 2026-12-25.** The maintainer accepted the forms under one more condition, for every part
of the 1.0 format: no measurable slowdown of a read or a commit. A part that is measurably slower than
main does not go in as it is, and a smaller store is no excuse. This section lists what the forms make
the database do more often than main (1ca9f88), and what was done about it; the [timing
plan](#timing-plan) names the kit that decides.

Counted, not estimated: instructions and cache lines of one thread of a real JVM (Java 25, AVX2) under
QEMU user emulation with a counting plugin, after a warm-up, two processes or more per figure. One
process is not enough. The JIT compiles the same loop differently from process to process: a filter
over the same column takes 187 instructions per value in one process of main and 276 in the next,
whatever the form. A run whose warm-up was too short is worthless and was thrown away. There was no
hardware counter and no quiet clock, so cycles and time are for the kit.

### What still costs more

| Operation | Case | Main | Now | Why, how often, what it costs |
|---|---|---:|---:|---|
| Encode a lane | 64 rows, 8 distinct values | 6,230 to 6,710 | 6,780 to 7,060 instructions | The search and the sorting of the entries are fixed work, which 64 rows hardly pay for. Only the last row group of a small resource has so few rows. With 1,024 rows the same column takes 0.75 to 0.84 of main's instructions |
| Encode a lane | any, cache lines touched | 103 to 131 (1,024 rows), 9 to 10 (64) | 132 to 194, 10 to 16 | The search for entries needs its table: 11 KB per thread, reused, in the first two cache levels. Each lane with a range has to be searched before the writer knows that it stays plain. The instructions fall by 10 to 62 % meanwhile |
| Place a segment | each BODY segment of a commit | 15 | 18 plain, 61 divisor, 86 dictionary instructions | The placement rule derives the plain length from the lane. Encoding the same segment takes tens of thousands |
| Sum | plain codes of 51 bits, in a process that sums no other width | 46.7 per value | 48.4 | Of so wide a run hardly a load is saved. In a process with several widths the same sum takes 51.3 against 60.6. Needs a range of more than 2^48 within a row group, and the scan refuses such a sum over more than 16 row groups, because it could overflow |
| Stored bytes | codes in long runs or a short cycle | 79 to 141 per segment | 101 to 206 | Only where the outer codec (FMT-216) shrinks the repeating plain bytes further than the codes: runs of 32 equal values and more, or a fixed cycle. At most 72 bytes more per segment; 20 of 264 shapes tried, while 211 got smaller, and all together 144,215 bytes became 65,847. Judging after the outer codec would need a trial compression of both forms in every commit |

Two more differences are not counted as instructions. A thread that writes or reads these lanes keeps
11 KB of tables and one state per scanned column. And the word loop has a branch per code that depends on
the width alone; its pattern repeats after at most 64 codes, but a count cannot show whether the
processor predicts it. The cases `even`, `late` and `huge` of the kit measure it.

### What was removed

The first version of the forms did all of this. Each cause went without a second stored form:

| Operation | First version, against main | Cause | Now, against main |
|---|---|---|---|
| Encode a lane, 1,024 rows | +12,000 to +33,000 instructions | the divisor was sought in every cell by division, cells were looked up twice, the search for entries ran on when there were too many | 0.38 to 0.90 |
| Skip a row group by its bounds | up to +82 instructions | base, divisor and entries were read before the bounds were looked at; then presence and selector still were | 0.92 (1,024 rows); 216 to 250 against 206 to 213 (64) |
| State of a scan | +36 bytes per column and scan | six new fields in an object made for each scan | nothing allocated without a filter |
| `between` over 256 entries | +3,200 instructions per row group | each bound read and checked all entries | 9 entries at most for the second bound |
| Decode, plain | up to +7 instructions per value where a process had also decoded the new forms | the loops were inlined into the scan and shared its registers | one method per target, which the JIT compiles by itself |
| Sum, plain | up to +29 % in some processes | the same | the same |
| Decode plain codes of 49 to 56 bits | +4.0 instructions per value in a process that decodes no other width | a loop of its own for the words that lie whole in the segment | 48.8 against 55.1 at 56 bits |
| Filter a plain lane of 51 bits | +2 to +5 % in some processes | the same | 169.5 against 178.6 to 183.1 |
| Decode wide codes in a native image | +2.3 instructions per value | words loaded once save nothing where a load is one instruction | 17.2 to 18.7 against 19.2 |
| Sum of a constant column | +90 to +130 instructions per row group | the state had more fields to set | the base times the number of rows |

### Reads, per value

Instructions per value, both processes; 1,024 rows unless noted. `last` is a plain lane of 51 bits whose
257th distinct value stands in its last row.

| Read | Real times of day (26 bits, plain) | Whole days (divisor) | 8 status codes (dictionary) | 256 values (dictionary) | `last` (plain) | One value |
|---|---|---|---|---|---|---|
| sum, main | 41.0 | 41.6 | 35.1 | 61.6 to 66.6 | 60.6 | 0.56 |
| sum, now | 29.7 | 21.9 | 12.3 to 13.0 | 27.9 to 30.6 | 51.3 | 0.43 |
| least and greatest, main | 66.8 | 66.8 | 66.8 | 64.9 | 66.8 | 9.5 |
| least and greatest, now | 35.9 to 39.9 | 38.3 to 39.4 | 26.3 to 26.8 | 37.4 | 54.2 to 55.3 | 0.28 |
| decode into a slab, main | 63.2 | 63.2 | 63.2 | 60.3 | 63.3 | 1.54 |
| decode into a slab, now | 28.9 to 30.4 | 27.9 | 16.0 to 28.2 | 24.5 to 39.3 | 48.4 | 0.89 to 1.59 |
| `>`, main | 180.7 to 181.2 | 180.6 to 181.1 | 180.6 to 181.0 | 180.7 to 181.2 | 180.7 to 181.2 | skipped |
| `>`, now, same compiled comparison | 156.7 | 156.8 | 156.8 | 168.9 | 169.5 | skipped |
| `between`, main | 307.7 to 308.2 | 307.7 to 308.2 | 307.7 to 308.1 | 307.8 to 308.2 | 307.8 to 308.2 | skipped |
| `between`, now, same compiled comparison | 284.8 | 284.9 | 285.1 | 297.5 | 296.8 | skipped |
| sum, 64 rows, main | 45.8 to 46.2 | | | 64.0 to 64.4 (16 values) | 64.0 to 64.4 | 6.1 to 6.6 |
| sum, 64 rows, now | 37.1 to 39.4 | | | 32.6 to 35.2 (16 values) | 56.8 to 62.4 | 6.5 to 6.7 |

- **Real times of day** save no byte, and cost none and no instruction: their searches end after a few
  cells (divisor) or at the 257th distinct value (entries), and they are read and written with fewer
  instructions than before.
- No read touches more cache lines per value than before: a sum over whole days 32 lines per row group
  instead of 66, over 256 values 68 instead of 114, over a plain lane the same.
- Nothing is read from more pages or chunks: every body lies where its plain form would, and the side
  pages of the three stores are the same in number.
- A small commit writes the bytes it wrote before (59,860 for one changed cell, 709,071 for 200).
- A commit allocates what it allocated before. Counted object by object, without escape analysis, 200
  changed timestamps take 41,702,954 bytes instead of 41,701,938, and none of the writer's tables is
  among them. With escape analysis each arm differs by 32 KB from process to process, in either
  direction.

## Mutation of the changed lines

891 mutants, 866 detected. The other 25 have an entry in
[mutation-dispositions.toml](../.github/mutation-dispositions.toml). 24 give the same result and take
the same work, or one constant step more at a single boundary, which is what
[CONV-201](../spec/CONV-conventions.md#conv-201--mutation-disposition-record) calls equivalent. One
copies the state of a scan anew each time; the allocation test, which cannot run in the lane, detects
it.

The loop for wide codes that only a native image takes is tested in the lane as well, because the
unpacker takes the choice as an argument. `projectionDirectLoadTest` repeats the unpacking tests in a
JVM that loads eight bytes with one instruction.

A mutant that changes only the work done is not equivalent. Those are visible in counters, which
`ProjectionIntegerFormsWorkBudgetTest` checks and the compiler drops in production: which loop sums or
decodes the codes of each width, how many codes are read with a look for the end of the segment, how
many entries a fold or a filter reads, and how many places the writer's search looks at. The hash of
that search stays: without it a cell looks at 128 places instead of 1.0 to 1.4 with 256 entries.

## Timing plan

[`projection-forms-timing.sh`](../bundles/sirix-benchmarks/scripts/projection-forms-timing.sh) compares
the merge base with main and the branch. It builds both from their commits, builds the same store with
each, and refuses to go on unless both give the same bytes for every query on the first and the last
revision. Its header describes the stages, the settings and how long each took in a container.

```bash
SIRIX_BENCH_LEDGER=<ledger> bundles/sirix-benchmarks/scripts/projection-forms-timing.sh <output directory>
```

- **Store.** One million records with the 15 integer and timestamp fields of `ProjectionFormsStore`,
  one projection over all of them, and 24 commits of 200 records. There is a field for each form, for
  the plain form, and for each worst case of the list above: `late` (the longest search in vain),
  `runs` (more stored bytes), `time` and `created` (real times of day).
- **Counting** (`count`). Every case runs in processes of its own under `perf stat`, user mode, with the
  counters on only after the warm-up. The table shows instructions, cycles, cache misses, allocated
  bytes, read calls and stored bytes, old against new, and marks what grew by more than 0.5 %. It is no
  verdict, but it sees what lies below the 4 % that timing resolves.
- **Timing** (`lane`, `warm`, `cold`, `commit`, `load`). Alternating pairs of fresh processes. The
  verdict is that of [CONV-302](../spec/CONV-conventions.md#conv-302--timed-acceptance-verdict): slower means
  a paired difference above 4 % and above the noise bound. `lane` also has the allocation legs, where
  one byte per operation more is a regression.
- **Decision.** A regression in any case sends its cause back to the list above. A case that `count`
  marks and timing does not confirm stays in the list with both figures.
- **Not covered.** Native images, though `JAVA_ARGS=-Dsirix.projection.manualLE=false` makes the JVM load
  eight bytes with one instruction as they do; several scan threads (`THREADS` sets them); XML stores,
  whose projections use the same lanes.

## Choices decided by the maintainer

**Decided on 2026-12-24:** the maintainer accepted all eight choices below as recommended. They can
still change until the 1.0 format is frozen. FMT-240 holds the resulting rules; this list keeps the
reasons and what the other choice would cost. Its former title was "Choices a maintainer may decide
differently".

1. **64-bit lanes keep the plain form.** Recommended: with direct loads they are read by vector code
   at 1.4 instructions per value, and no other form reaches that. A dictionary for them would save
   143,680 of 7,286,628 stored bytes in the JSON store (2.0 %), 71,848 of 1,127,084 in the XML store
   (6.4 %) and nothing in SH1. The outer codec already halves these segments on disk.
2. **Real times of day get no form of their own.** Recommended: day and second as two lanes save
   nothing on them, and a filter would have to read both. The price is that such columns stay at
   about 19 bits per value, before and after.
3. **The outer codec stays as it is** (FMT-216, at least 20 % saving, whole segment). Recommended,
   since no part of a segment depends on it. Taking it off integer bodies would make a cold read
   cheaper and cost the runs it still finds, about 0.5 MB of 7.2 MB for the timestamps of SH1.
4. **Dictionary entries are eight bytes each.** Recommended: they are read without unpacking. Packing
   them saves 3,528 payload bytes in the JSON store. In SH1 they matter only where the divisor is
   the better form anyway.
5. **At most 256 entries and one for four rows, codes of at most 28 bits, at least 64 rows.**
   Recommended: beyond these a read takes more instructions than today. None of them costs a byte in
   the three stores: every lane below 64 bits has the size it would have without them.
6. **The saving is measured on the whole segment before the outer codec**, so equal cells give equal
   bytes and no trial compression runs on a write. The other choice, measuring after it, would keep
   the plain form for some repetitive columns.
7. **Double columns are left alone.** They have the decimal form. A dictionary could serve doubles
   with few distinct values later under selector 67.
8. **A body in a new form stays where its plain form would lie.** Recommended: a small commit then
   writes no more than before. Storing every body of at most 512 bytes in the HOT leaf would save a
   page read per such body on a cold scan, and 1,082 bytes in the JSON store as loaded, for 6,678
   bytes more in every commit of one cell.
