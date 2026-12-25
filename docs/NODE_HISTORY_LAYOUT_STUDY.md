# Node history layout: counts before and after

Counts behind the on-disk form of the node-history index (record-to-revisions, index type 3). They
are sizes and work counts of the stores named here, not promises for other data, and not timings.

## Stores

- **SH1 100k:** the repository's SH1 generator, tier `t100k` (234,884 events, 25 publications,
  events SHA-256 `fe3f025b…1f42c39`), loaded by `:sirix-query:bitemporalSirixLoad` with its
  defaults (sliding snapshot). The figures are the sum of the resources `contracts`, `products` and
  `suppliers`; the metadata resources hold only a handful of history pages and are left out.
- **Meter log:** [`NodeHistoryStoreBuilder`](../bundles/sirix-core/src/test/java/io/sirix/format/NodeHistoryStoreBuilder.java)
  with 10,000 readings and 100 commits, seed 42: JSON readings with real instants and times of day;
  each commit corrects 20 random readings (every tenth 100), rewrites the same 5, removes 2 and
  appends 10. Built once per versioning strategy.
- **XML log:** the same builder, 1,000 elements and 20 commits.

[`NodeHistoryCensus`](../bundles/sirix-core/src/test/java/io/sirix/format/NodeHistoryCensus.java)
walks every page frame of `sirix.data`, so superseded page versions count too: they are the history
of the resource and stay in the file.

## Before

Bytes per lane, records as slotted pages (page kind 1, record kind 35, commit `ec88c10`):

| Lane | SH1 100k | Meter log, sliding snapshot |
| --- | ---: | ---: |
| Body counts and sizes | 759,492 | 44,568 |
| Body of a page that holds a document root | 153 | 51 |
| Frame length and alignment | 322,310 | 18,881 |
| Header (with 8-byte salt) | 1,350,304 | 79,264 |
| Kind, version, flags | 126,591 | 7,431 |
| Page key, revision, index type | 290,659 | 14,862 |
| Records and their directory (compressed) | 5,594,891 | 239,091 |
| Region table, overflow and FSST trailers | 590,716 | 34,664 |
| Slot bitmap | 5,401,216 | 317,056 |
| **Total** | **14,436,332** | **755,868** |
| Pages | 42,197 | 2,477 |
| Entries | 15,398,138 | 857,930 |
| Runs of consecutive nodes with the same list | 1,113,008 | 33,553 |
| Distinct lists, summed over the pages | 189,769 | 14,781 |

The same meter log under the other strategies: incremental 983,279, differential 858,860, full 1,393,296 bytes.

What the counts say:

- The slot bitmap is the second largest lane of SH1 and the largest of the meter log. It costs 128
  bytes in a page version that holds 16 entries as well as in one that holds 1,024.
- A page holds few lists: 4.5 distinct ones on average in SH1, shared by 26 runs. 92 % of the SH1
  entries name one revision, and no entry names more than 6. The meter log's five hot readings reach
  101 revisions.
- **The XML store holds no node history.** `XmlNodeTrxImpl` never writes the index, whatever
  `storeNodeHistory` says (VER-207). Its only page is the one every new resource gets, and that page
  holds a document root, not a history entry.

## Candidates

Sizes computed from the lists of the two stores above, frame and alignment included. `contracts` is
the largest resource of SH1 (13,950,556 bytes today); the meter log is the sliding-snapshot store
(755,868 bytes today). Both forms store every distinct list once per page. *Runs* keep the first
slot of each group of equal neighbours and a code naming its list. *Direct* keeps a code per slot.

| Layout | contracts | Meter log |
| --- | ---: | ---: |
| Runs, 2-byte starts | 5.87 MB | 222 KB |
| Runs, 10-bit starts | 4.48 MB | 183 KB |
| **Runs, 1-byte starts and a run count per 256 slots** | **4.15 MB** | **179 KB** |
| Direct, slot bitmap, rank and codes of the populated slots | 11.96 MB | 777 KB |
| Direct, a code for each of the 1,024 slots | 14.66 MB | 1,030 KB |

No page of either store is larger as runs than it is today. A page of `contracts` has 34 runs at the
median, 112 at the 90th percentile, 184 at the 99th and at most 226.

## Work per lookup

Prototypes of both forms, checked against a plain model for all slots of the sampled pages, compared
with the current `getValue` on the same pages. Instructions are single-stepped after JIT compilation
and net of about 70 for the measuring loop; cache lines are the distinct 64-byte lines of page
memory a lookup touches. One JVM, one machine; the ranges are over pages and rounds.

| Per lookup | Today | Runs | Direct |
| --- | ---: | ---: | ---: |
| Instructions | 310–360 | 250–260 | 205–235 |
| Cache lines | 3.12 | 2.5–3.1 | 4.66–4.77 |

Both forms execute fewer instructions than today. The direct form saves about 40 more, and touches
about two lines more than runs because its codes are spread over the page. Runs therefore are the
form that is not worse than today in either count, and the smaller one.

The prototype was optimistic. With the binary search in the production code a lookup executed 409
instructions against 421 today, and 495 against 443 in a page of 1,024 runs. The page in memory
therefore holds a map of the run starts with ranks, built while the runs are checked, and a lookup
searches nothing:

| Production code, commit `ec88c10` against runs | Before | After |
| --- | ---: | ---: |
| Instructions, `getValue`, 48 pages of `contracts` | 421 | 346 |
| Instructions, `getRecord` through the reader, same nodes | 1,003 | 925 |
| Instructions, `getValue`, 48 pages of the meter log | 461 | 341 |
| Instructions, `getValue`, one page of 1,024 runs | 443 | 361 |
| Cache lines of the page, mean over all 2,661,958 nodes of `contracts` | 3.13 | 3.09 |
| Cache lines of the page, most in one lookup of `contracts` | 4 | 6 |
| Allocated bytes per lookup, `getValue` / `getRecord` | 88 / 175 | 48 / 135 |
| Instructions to load and merge a page of `contracts` (three fragments) | 852,000 | 84,000 |
| Allocated bytes for the same | 7,859 | 3,675 |

The instructions include about 70 per lookup for the measuring loop, and are equal in repeated
rounds. 1.4 % of the lookups in `contracts` touch five or six lines, one or two more than any did
before: their codes and lists lie in different lines of a page with many lists. The page reads of a
lookup are the same as before in every revision and under every strategy
([budget](../bundles/sirix-core/src/test/java/io/sirix/budget/NodeHistoryFirstPageWorkBudgetTest.java)).

These are counts, not timings. A paired timing on a quiet machine has to follow before a merge;
[`node-history-timing.sh`](../bundles/sirix-benchmarks/scripts/node-history-timing.sh) runs it.

## After

The same stores, written by the code of this change (page kind 21). Entries, runs, distinct lists and
pages are the same as before.

| Lane | SH1 100k | Meter log, sliding snapshot |
| --- | ---: | ---: |
| Codes | 763,004 | 25,081 |
| Counts, base and widths | 377,015 | 22,323 |
| First revisions | 430 | 763 |
| Frame length and alignment | 318,535 | 18,690 |
| Gaps | 121,737 | 12,490 |
| Kind, version, flags | 126,591 | 7,431 |
| List ends | 104,698 | 7,856 |
| Long lists | 0 | 472 |
| Overflow references | 0 | 0 |
| Page key, revision | 121,871 | 4,954 |
| Salt | 337,576 | 19,816 |
| Starts | 1,767,971 | 55,809 |
| **Total** | **4,039,428** | **175,685** |

| Store | Before | After |
| --- | ---: | ---: |
| SH1 100k | 14,436,332 | 4,039,428 |
| Meter log, sliding snapshot | 755,868 | 175,685 |
| Meter log, incremental | 983,279 | 189,964 |
| Meter log, differential | 858,860 | 164,061 |
| Meter log, full | 1,393,296 | 292,125 |

Node-history bytes of a commit that changes one value, mean of 13 commits on 5,000 readings: 225 before
and 36 after with sliding snapshot and incremental, 256 and 38 with differential, 298 and 36 with
full. The whole commit
falls from 1,843 to 1,650 bytes with sliding snapshot, from 3,184 to 2,965 with differential and
from 6,353 to 6,090 with full.

**Pages of many runs.** These stores have few (at most 226 runs), but updating one field of every record makes them.
The same 5,000 readings with four commits that each rewrite two fields of every reading: 250 to 450
runs per page, 27,679 bytes before. With one byte per start they took 49,703 bytes, 1.8 times as
much as today. Above 128 runs the starts are therefore a map of 128 bytes, and the store takes
19,790 bytes (full: 31,013 before, 23,613 after). The contents that are still larger than on main
are in [Cost against main](#cost-against-main).

The commit and many-run figures above were counted before long lists became packed histories, and
were not counted again; the totals of the stores were.

## Cost against main

The condition is that neither a read nor a commit gets measurably slower. This lists every operation
that was found to do more work than on main (merge base `1ca9f8879`), what became of it, and what is
left. Instructions are single-stepped after JIT compilation, one operation on one page.

### Removed

| Operation | Main | Before | Now | What was done |
| --- | ---: | ---: | ---: | --- |
| Encode a page that alternates between two lists, instructions | 1,157,234 | 1.17 × | 0.88 × | The encoder compares a list in place with the two last ones before it hashes, and packs whole words |
| Merge three fragments, 1,024 lists of 3 | 895,890 | 1.21 × | 0.86 × | The lists of one page are not compared with each other |
| Merge three fragments, 1,024 lists of 10 | 1,104,259 | 1.28 × | 1.06 × | The same; the rest is below |
| Bytes of a page in which each node has its own 11 revisions | 9,402 | 25,864 | 9,208 | Long lists are packed histories |

### Every page operation now

Instructions of the new form as a share of main's. "Unpack" prepares a page for modification.

| Page | Encode | Decode | 1,024 lookups | Merge 3 | Unpack | Unpack 3 | Bytes, main → now |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| One run | 0.40 | 0.01 | 0.47 | 0.07 | 0.11 | 0.17 | 270 → 23 |
| 30 runs, 5 lists | 0.78 | 0.04 | 0.56 | 0.08 | 0.15 | 0.21 | 642 → 73 |
| One entry | 0.79 | 0.47 | 0.89 | 0.98 | see below | see below | 219 → 27 |
| 20 entries | 0.75 | 0.74 | 0.93 | 0.45 | 0.89 | 0.98 | 305 → 109 |
| Two lists, strictly alternating | 0.88 | 0.50 | 0.57 | 0.24 | 0.88 | 0.90 | 291 → 412 |
| Every third node removed | 0.82 | 0.33 | 0.29 | 0.19 | 0.65 | 0.70 | 283 → 327 |
| 1,024 lists of 3 revisions | 0.91 | 0.79 | 0.61 | 0.86 | 0.92 | 0.94 | 10,528 → 7,198 |
| 1,024 lists of 10 | 0.67 | 0.67 | 0.57 | **1.06** | 0.95 | 0.95 | 27,267 → 12,702 |
| 1,024 lists of 30 | 0.58 | 0.51 | 0.55 | 0.59 | 0.68 | 0.71 | 32,578 → 26,892 |
| 5 lists of 40 | 0.81 | 0.03 | 0.49 | 0.08 | 0.11 | 0.18 | 314 → 46 |
| 5 lists of 300 | 0.42 | 0.03 | 0.56 | 0.08 | 0.11 | 0.18 | 1,570 → 791 |

The shares differ by some percent between runs, because the JIT compiler decides differently, in main's
code too: its encode of one run took from 1.1 to 2.2 million instructions. No operation allocates more than on main, except for 24 to 32 bytes per unpacked page; an encode of
the same commit allocates at least 450 bytes less. No read loads a page more
([budget](../bundles/sirix-core/src/test/java/io/sirix/budget/NodeHistoryFirstPageWorkBudgetTest.java)).

### Left

| What does more work | Cost | How often | Why it stays |
| --- | --- | --- | --- |
| A lookup in a page of many runs or lists touches more cache lines | `contracts`: 3.09 lines on average (main 3.13), 1.4 % of the lookups touch 5 or 6 (main at most 4). About 900 lists per page: 5.06 (main 3.37), at most 7. Every node its own long list: 6.3 (main 3.5), at most 9 | 1.4 % of the lookups in SH1. The other two stores are made for the case | Codes and lists lie in lanes, and a lane that is packed is not beside its neighbour. First revision and end side by side were counted: 3.089 lines instead of 3.090. The lines are fewer in number, so more of them stay cached, see below |
| A page whose nodes alternate strictly between two lists | 291 → 412 bytes, a fragment of the kit's store 257 → 283; a commit of one change there writes 4,231 bytes instead of 4,202 | None of the 42,197 history pages of SH1 | Main's general-purpose compression recognises the period. The map of starts and one bit per code do not. A form for periods would be a second stored form |
| A page in which every third node is removed | 283 → 327 bytes | None in SH1 | The same |
| A page of 100 or more nodes that each have an own list of 32 to 128 revisions with equally wide, small gaps | At most 1.4 ×: 10,482 → 14,620 bytes for 1,024 lists of 32 revisions with gaps of 1 to 3. With gaps up to 100 at most 1.15 × | None in SH1 (no list has more than 6 revisions) or in the meter log. A store made of such lists by random halves takes 0.63 × | Main's block encoding stores 32 revisions in 8 bytes here, and its compression finds repeated words between the lists. The page needs a length and a code per list. Pages with 20 such nodes or fewer, which is what a commit of a few changes writes, take fewer bytes than on main |
| Merging three fragments of 1,024 lists of 10 | 1,104,259 → 1,172,043 instructions | None in SH1 | Each list is taken out and packed again. The same read decodes the page with 171,800 instructions fewer, so it does 0.94 × of main's work |
| Unpacking a fragment with one entry | Up to 2,400 instructions more from three fragments when the code is compiled for nothing else; fewer than main in a mixed run | Every commit that changes one node of a page | The same commit saves 8,300 instructions in the encode and 3,800 in each fragment it decodes |
| The first page that a thread writes or merges | About 180 KB of scratch memory, once per thread, reused for every later page | Once per thread | It is what keeps the encode free of garbage. Main keeps scratch buffers per thread for its compression too; they were not counted |

**Cache lines that are missed.** 400,000 lookups of random nodes, the touched lines run through a
simulated cache with least-recently-used replacement. More lines per lookup do not mean more misses,
because the page is a fraction of its former size in memory:

| Store | Touched lines, main → now | Missed with 32 KB | Missed with 256 KB | Missed with 1 MB |
| --- | ---: | ---: | ---: | ---: |
| `contracts`, 2.7 million nodes | 32.5 MB → 0.76 MB | 3.11 → 2.94 | 2.95 → 1.87 | 2.54 → 0.00 |
| 900 lists per page, 20,000 nodes | 667 KB → 82 KB | 2.30 → 1.89 | 1.34 → 0.00 | 0 → 0 |
| Own long lists, 2,500 nodes | 107 KB → 44 KB | 1.60 → 0.41 | 0 → 0 | 0 → 0 |

**Whole commits.** Bytes that one commit writes to the data file, over all its pages, in the stores of
the timing kit with 20,000 members (sliding snapshot):

| Store | One change, main → now | 200 changes, main → now |
| --- | ---: | ---: |
| Meter readings | 10,694 → 10,475 | 138,864 → 125,202 |
| Every second number changed once | 4,202 → 4,231 | 46,107 → 45,547 |
| About 900 lists per page | 9,363 → 7,038 | 144,402 → 93,864 |
| Five nodes per page with 40 revisions | 3,450 → 3,237 | 32,358 → 28,522 |
| Every node its own long list | 10,518 → 8,843 | 31,656 → 26,850 |

The allocation of these commits is the same as main's within 0.1 % or lower.

**Pages compared one by one.** Of the 42,197 history pages of SH1 none is larger than the page that
main writes for the same nodes in the same revision; the largest share is 0.58. In the meter log it
is 0.40.

## Choices a maintainer could take differently

[FMT-241](../spec/FMT-disk-format.md#fmt-241--node-history-page) follows the recommendation in each row.

**Decision.** The maintainer accepted all 13 recommendations on 2026-12-25. They can be changed until
the format is frozen. The condition, which holds for every part of the 1.0 storage format: no
measurable slowdown, for reads and for commits. A part that is measurably slower than main does not
go in as it is, and a smaller size does not excuse it.

One row differs from what was accepted: the encoding of lists of more than 10 revisions. The accepted
one did not hold the condition for the bytes of a commit, so it was replaced on the same day. The
maintainer has not confirmed this yet.

| Choice | Recommendation | What the other choice costs |
| --- | --- | --- |
| Runs or direct codes | Runs | Direct: about 40 instructions fewer and two cache lines more per lookup, 2.9 times the bytes in `contracts`, 4.3 times in the meter log |
| A page kind of its own (21) or a body form inside page kind 1 | Page kind 21 | A form inside kind 1 needs a discriminator there, and every reader of kind 1 has to test it. A new kind uses up one ID |
| Starts of 1 byte with counts per 256 slots, or of 10 or 16 bits | 1 byte | 10 bits: 8 % more bytes and an unaligned read per search step. 16 bits: 41 % more |
| Starts of a page with more than 128 runs as a map of 128 bytes | Yes | Bytes only: 1.8 times today's size when one field of every record is updated. The map costs a second form of one lane, which only the loader and the encoder see |
| Starts in front of the codes, or behind the lanes that a lookup reads | Behind | In front they push codes and lists into a second cache line; same bytes |
| Keep the 8-byte page salt | Keep | Without it 42,197 pages of SH1 save 338 KB, and equal pages have equal images again (FMT-206) |
| Lists of more than 10 revisions in the current integer encoding, or packed with their own widths | Own widths. **Changed after the decision**, which was for the current encoding | The current encoding breaks the condition above: a page in which every node has its own list of 11 revisions took 25,864 bytes, 2.8 times as much as main ([counts](#cost-against-main)). SH1 has no such list |
| Say "removed" with a code, or drop the entry | A code | A dropped entry would let an older fragment's list show through |
| Oversized lists stay in overflow pages from 1,023 bytes on | Keep the limit | A higher limit saves a page read for lists of some thousand revisions, and rewrites the whole list with every change of the page |
| A bit for the integer values of pull request 1610 | Leave the bits unassigned | A reserved bit would fix a layout nobody has specified; an unassigned one is refused in the same way |
| The document root in the first page of the index | Say "removed" for it | Keeping the record needs a second record form in this page, and no reader looks for it there. Saying nothing leaves the page incomplete for ever, so its lookups read an older fragment more in every second revision under the incremental strategy |
| Unpack pages under modification into the slotted working form | Unpack | Editing in place would save copying, and every write path would need a second form |
| Record XML node history | Not in this change | It is missing today (VER-207) and changes what an XML commit writes |

An outer encoding for whole pages is left out as asked; an unassigned flag bit can carry it later.

## Pull request 1610 in this layout

Pull request 1610 (branch `codex/covering-long-history`, read and not changed) keeps the integer values
of a JSON number beside its revisions, in the same record kind 35 of the same index: a negative
count, a flags byte and at most 256 pairs of revision and value. Both changes fit together, but its
record form has no place in this page and must become lanes:

- The values become one more lane behind the long lists, announced by an unassigned flag bit. A page
  without values stays as it is, and a lookup that wants no value reads nothing of that lane.
- Its events may repeat a revision, which a list of this page cannot: a gap of 0 is not stored. The
  events need a lane of their own, or the last value of each revision only.
- Its `PageKind.readHistory`, which decodes one record out of a page body of kind 1, becomes the
  in-place lookup of FMT-243.
- The revisions of such nodes still form runs; their values differ from node to node and do not. How
  large the values become as a lane was not counted.

Whichever of the two is merged second has to regenerate the checked-in fixtures.

## What mutation testing left open

The changed-source lane made 791 mutants of the changed lines and tests detected 777. Of the other 14:

- Four change nothing observable and have an entry in `.github/mutation-dispositions.toml`.
- Four move the encode counters, which the lane runs without. `PageSectionDiagCountersTest` detects each
  of them in the ordinary test run.
- Four are in `BitUnpackSimd.Plan`, whose lines were only formatted. The plans are cached in a static
  field, so the lane's reused JVM never sees the changed constructor. In a JVM of its own
  `ColumnKernelEquivalenceTest` or `ColumnKernelFuzzTest` detects each of them.
- Two remove the release of memory after a merge that failed. No input is known that makes a merge
  fail there, so no test covers them.

The last ten have no entry yet, so the lane reports them on a pull request.

## Files other changes may touch too

The bytes of `compat-1-0-store.zip` and `readers-1-0-format.zip` were generated again, because both hold node history.
Any other change of the format that lands beside this one has to generate them once more.
The packer is `BitUnpackSimd.pack`, and one value is read with `BitUnpackSimd.decodeOneLoad`; the
change adds no other packing code.
