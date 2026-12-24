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

## Instructions per value

Counted by running the machine code the JIT compiler emitted in a CPU emulator. The JVM assembles an
8-byte load from single bytes (`MANUAL_LE`); a native image loads it at once, which the second column
shows on the JVM with that switch off. No timed comparison has run.

| Loop, 1,024 values | JVM default | direct loads |
|---|---:|---:|
| unpack, plain, any width to 56 | 59.1 | 21.6 |
| unpack, divisor, or codes for a filter (`unpackScaledInto`) | 29.6 | 16.1 |
| unpack, dictionary (`unpackMappedInto`) | 13.9 | 10.3 |
| sum, plain, 10 / 23 / 40 bits (`sumPacked`) | 20.1 / 33.1 / 45.1 | 12.5 / 17.6 / 16.3 |
| sum, divisor codes over 16 bits (`sumPaired`) | 26.6 | 10.8 |
| sum, dictionary (`sumMapped`) | 11.7 | 8.3 |
| read one dictionary entry, once per row group | 54.5 | 6.1 |

The two loops over divisor codes cross at the same width for 64 to 1,024 rows on the JVM's default,
which is why `sumCodes` changes over there. Each cell is `sumPacked` / `sumPaired`, 1,024 values:

| Code width | 1 | 8 | 15 | 16 | 17 | 19 | 28 |
|---|---:|---:|---:|---:|---:|---:|---:|
| JVM default | 11.1 / 26.6 | 18.1 / 26.6 | 25.1 / 26.6 | 26.1 / 26.6 | 27.1 / 26.6 | 29.1 / 26.6 | 38.1 / 26.6 |
| direct loads | 9.0 / 10.8 | 11.8 / 10.8 | 14.5 / 10.8 | 15.1 / 10.8 | 15.2 / 10.8 | 16.0 / 10.8 | 19.6 / 10.8 |

The first version changed over after 19 bits, which cost widths 17 to 19 up to 2.5 instructions per
value. With direct loads the pairs would pay from 6 bits on; one limit serves both, chosen for the
JVM's default.

What a row group pays once decides the two limits on small ones. The table gives the worst quotient of
new to plain over the plain widths and the code widths the selection admits, the reading of
divisor and entries included (that share is estimated from the compiled code, not measured in place).

| Read | from 32 rows | from 64 rows |
|---|---:|---:|
| unpack, divisor | 0.86 | 0.81 |
| sum, divisor | 1.18 | 0.99 |
| unpack, dictionary | 0.83 | 0.70 |
| filter, dictionary | 0.87 | 0.86 |
| sum, dictionary | 1.11 | 0.99 |

Without the limit of one entry for four rows, a filter over 512 rows with 256 entries would reach 1.01
and a sum over few rows more. Decoding allocates nothing in any form
(`ProjectionIntegerFormsAllocationTest`). The direct scan's per-column stream object, one per scan and
column, grows by six fields (36 bytes).

## Mutation of the changed lines

549 mutants, 531 detected, none without a test. The other 18 have an entry in
[mutation-dispositions.toml](../.github/mutation-dispositions.toml): they give the same result and
differ in cost at one boundary at most. Five more had changed only the work done, and
[CONV-201](../spec/CONV-conventions.md#conv-201--mutation-disposition-record) does not call that
equivalent. None of them needed an entry:

- *Which loop sums divisor codes* (two): the choice stays, since the table above shows that it pays.
  Two counters show how many codes each loop took, and
  `ProjectionIntegerFormsWorkBudgetTest` checks them for every width.
- *The hash of the writer's dictionary search* (two): the hash stays. Without it a cell looks at 128
  places instead of 1.0 to 1.4 with 256 entries. A counter shows the places looked at, and the same
  test allows two per cell.
- *The direction of that search* (one): wrapping around at the end of the table is gone. With 256
  places behind the last start no search reaches the end, and one that runs downwards leaves the
  table, which ordinary cells show.

The counters are off in production, where the compiler drops them.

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
