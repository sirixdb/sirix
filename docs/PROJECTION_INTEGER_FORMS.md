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

Counted by running the machine code the JIT compiler emitted in a CPU emulator, 1,024 values per
call. The JVM assembles an 8-byte load from single bytes (`MANUAL_LE`); a native image loads it at
once, which the second column shows on the JVM with that switch off.

| Loop | JVM default | direct loads |
|---|---:|---:|
| unpack, plain, any width to 56 | 63.1 | 22.6 |
| unpack, plain, 64 bits | 42.1 | not measured |
| sum, plain, 10 / 19 / 23 bits | 23.9 / 30.1 / 32.9 | 14.3 / 16.2 / 17.1 |
| sum, plain, 64 bits | not measured | 1.4 |
| unpack, divisor, two codes per load | 29.6 | 15.6 |
| unpack, dictionary, eight codes per load | 13.2 | 9.9 |
| sum, dictionary | 11.7 | 8.1 |

These are the prototype loops that fixed the limits of FMT-231. A dictionary adds the load of its
table once per segment.

## Choices a maintainer may decide differently

1. **64-bit lanes keep the plain form.** Recommended: with direct loads they are read by vector code
   at 1.4 instructions per value, and no other form reaches that. A dictionary for them would save
   143,680 of 7,286,628 stored bytes in the JSON store (2.0 %), 71,848 of 1,127,084 in the XML store
   (6.4 %) and nothing in SH1. The outer codec already halves these segments on disk.
2. **Real times of day get no form of their own.** Recommended: day and second as two lanes save
   nothing on them, and a filter would have to read both. The price is that such columns stay at
   about 19 bits per value.
3. **The outer codec stays as it is** (FMT-216, at least 20 % saving, whole segment). Recommended,
   since no part of a segment depends on it. Taking it off integer bodies would make a cold read
   cheaper and cost the runs it still finds, at most what the recount below shows.
4. **Dictionary entries are eight bytes each.** Recommended: they are read without unpacking. Packing
   them saves 3,528 payload bytes in the JSON store. In SH1 they matter only where the divisor is
   the better form anyway.
5. **At most 256 entries, codes of at most 28 bits.** Recommended: beyond them a load no longer yields
   enough codes to pay for the extra step. Neither limit costs a byte in the three stores beyond
   what the recount shows.
6. **The saving is measured on the whole segment before the outer codec**, so equal cells give equal
   bytes and no trial compression runs on a write. The other choice, measuring after it, would keep
   the plain form for some repetitive columns.
7. **Double columns are left alone.** They have the decimal form. A dictionary could serve doubles
   with few distinct values later under selector 67.
