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
