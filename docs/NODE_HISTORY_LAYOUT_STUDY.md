# Node history layout: counts before and after

Counts behind the on-disk form of the node-history index (record-to-revisions, index type 3). They
are sizes and work counts of the stores named here, not promises for other data, and not timings. The one
exception is [Reading a long list](#reading-a-long-list), whose times say that it is.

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
| Bytes of a page with 200 nodes that change at regular intervals, each its own list, 3,000 commits | see [below](#long-histories) | up to 6.95 × | at most 0.81 × | A block of a packed history can say that its gaps repeat |
| Read nodes with long lists that follow no rule, time | see [below](#reading-a-long-list) | 1.7 × | 0.88 to 1.02 × | A block is decoded in one pass with one load for eight gaps, and with vectors in lists of 64 revisions or more |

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
| 1,024 lists of 30 | 0.63 | 0.51 | 0.55 | 0.59 | 0.68 | 0.71 | 32,578 → 26,892 |
| 5 lists of 40 | 0.81 | 0.03 | 0.49 | 0.08 | 0.11 | 0.18 | 314 → 43 |
| 5 lists of 300 | 0.42 | 0.03 | 0.56 | 0.08 | 0.11 | 0.18 | 1,570 → 791 |

The same for a page with 64 nodes that each have an own long list, all of them changed. "Commit" adds
up what a commit does with the page: decode it, unpack it from three fragments and encode it.

| Lists | Encode | Decode | 1,024 lookups | Merge 3 | Unpack 3 | Commit | Bytes, main → now |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 11 revisions, gaps to 100 | 0.84 | 0.89 | 0.89 | 0.89 | 0.99 | 0.87 | 1,097 → 1,109 |
| 30 revisions, gaps to 20 | 0.77 | 0.78 | 0.76 | 0.83 | 0.76 | 0.77 | 2,339 → 1,755 |
| 32 revisions, gaps to 3 | 0.96 | 0.70 | 0.91 | 0.84 | 0.94 | 0.94 | 1,635 → 1,047 |
| 32 revisions, gaps to 2 | 0.95 | 0.63 | 0.91 | 0.84 | 0.93 | 0.92 | 1,438 → 783 |
| 33 revisions, equal gaps but one | **1.29** | 0.79 | 0.95 | 0.83 | 0.92 | **1.21** | 668 → 983 |
| 100 revisions, equal gaps | 0.99 | 0.77 | 0.75 | 0.99 | **1.10** | 0.99 | 682 → 719 |
| 300 revisions, five of seven commits | 0.83 | 0.49 | 0.64 | 0.98 | **1.10** | 0.83 | 1,903 → 855 |
| 300 revisions, gaps to 3, every ninth to 90 | **1.21** | 0.16 | 0.82 | 0.94 | **1.08** | **1.13** | 14,759 → 9,908 |

The lookups of this second table were counted with the last form of the decoder, those of the first
before it. Of the 1,024 nodes looked up in this table 64 have a list.
The shares differ by some percent between runs, because the JIT compiler decides differently, in main's
code too: its encode of one run took from 1.1 to 2.2 million instructions, and that of 5 lists of 300 from 1.2 to
2.3 million (now 0.9 to 1.0). No operation allocates more than on main, except for 24 to 32 bytes per unpacked page; an encode of
the same commit allocates at least 450 bytes less. No read loads a page more
([budget](../bundles/sirix-core/src/test/java/io/sirix/budget/NodeHistoryFirstPageWorkBudgetTest.java)).

### Reading a long list

The timing kit's trial run found what the instructions hide: a lookup in `SHARED` took 1.7 times as
long as on main (828 → 1,391 ns), a scan 1.6 times, in each of five alternating rounds. Each gap was
loaded by itself, and blocks with outliers were gone through up to three times. The decoder now loads
eight gaps at once. A list of 64 or more revisions is decoded with vectors as soon as the process has
decoded half a million values.

CPU time of whole reads in fresh alternating processes, median of five or more rounds, on four shared
cores. The rounds of one arm differ by 10 % and more, so this shows that the slowdown is gone and does
not replace the kit's verdict:

| Read | Now, share of main |
| --- | ---: |
| `SHARED`, lookups of random nodes (up to about 400 revisions) | 0.88 |
| `SHARED`, scan | 0.88 |
| `BURSTS`, lookups (about 140 revisions, the last row of the next table) | 1.02 |
| `BURSTS`, scan | 1.01 |
| `HISTORIES`, lookups (about 33 revisions) | 1.01 |
| `HISTORIES`, scan | 0.88 |
| `COUNTERS`, lookups (one in 200 nodes with 41 revisions) | 0.94 |

Decoding a list alone, warm, on the same machine, as a share of main's time (mean of two runs):

| Gaps | 32 revisions | 80 | 130 | 380 | 1,000 |
| --- | ---: | ---: | ---: | ---: | ---: |
| Equal | 0.78 | 0.81 | 0.79 | 0.76 | 0.90 |
| Random to 3 | 0.82 | 0.78 | 0.91 | 0.93 | 1.06 |
| Random to 20 | 0.82 | 0.76 | 0.90 | 0.85 | 1.02 |
| Random to 100 | 0.83 | 0.82 | 0.92 | 0.81 | 1.02 |
| Random to 1,000 | 1.05 | 0.74 | 0.87 | 0.79 | 1.05 |
| In a random 40 % of the commits | 1.03 | 0.93 | 1.04 | 1.05 | 1.16 |
| Equal, with a pause after every 33rd on average | 1.01 | 0.95 | 0.92 | 1.03 | 1.14 |
| Equal, every 33rd on average twice as long | 1.03 | 0.95 | 1.14 | 1.17 | 1.37 |
| To 3, every ninth on average 90 | **1.28** | **1.21** | **1.31** | **1.33** | **1.46** |

Lists of 11 to 26 revisions take 0.6 to 1.0 times as long. A decode of 32 revisions takes about 50 ns, a
lookup around it about 180.

### Left

| What does more work | Cost | How often | Why it stays |
| --- | --- | --- | --- |
| A lookup in a page of many runs or lists touches more cache lines | `contracts`: 3.09 lines on average (main 3.13), 1.4 % of the lookups touch 5 or 6 (main at most 4). About 900 lists per page: 5.06 (main 3.37), at most 7. Every node its own long list: 6.3 (main 3.5), at most 9 | 1.4 % of the lookups in SH1. The other two stores are made for the case | Codes and lists lie in lanes, and a lane that is packed is not beside its neighbour. First revision and end side by side were counted: 3.089 lines instead of 3.090. The lines are fewer in number, so more of them stay cached, see below |
| A page whose nodes alternate strictly between two lists | 291 → 412 bytes, a fragment of the kit's store 257 → 283; a commit of one change there writes 4,408 bytes instead of 4,253 (+3.7 %) | None of the 42,197 history pages of SH1 | Main's general-purpose compression recognises the period. The map of starts and one bit per code do not. A form for periods would be a second stored form |
| A page in which every third node is removed | 283 → 327 bytes | None in SH1 | The same |
| A page of 100 or more nodes that each have an own list of 32 to 128 revisions with equally wide, small gaps | At most 1.4 ×: 10,482 → 14,620 bytes for 1,024 lists of 32 revisions with gaps of 1 to 3. With gaps up to 100 at most 1.15 × | None in SH1 (no list has more than 6 revisions) or in the meter log. A store made of such lists by random halves takes 0.63 × | Main's block encoding stores 32 revisions in 8 bytes here, and its compression finds repeated words between the lists. The page needs a length and a code per list. Pages with 20 such nodes or fewer, which is what a commit of a few changes writes, take fewer bytes than on main |
| A page of 20 or more nodes that joined at different times and then changed in the same irregular commits, some hundred of them | Without [joined lists](#joined-lists) up to 4.2 × the bytes of the page and 2.2 to 2.9 × those of a commit ([counts](#long-histories)). With them fewer bytes than main, and a lookup of such a node with more instructions | None in SH1 or in the meter log. The kit's store `SHARED` is made for it | Main's compression finds the common ends of the lists. Joined lists store them once, and a lookup then decodes a second list |
| A page of 20 to 200 nodes whose regular changes fail now and then | Up to 1.66 × the bytes | The same | Each failure ends a repetition, and the next one begins with the next group of 32 gaps. Blocks that end anywhere were counted: 3 to 6 % fewer, 27 % for lists with a common end, but more for lists that repeat to their end |
| Decoding a list in which many gaps are far wider than the others, or a repetition that breaks often | Up to 1.3 × main's time below 1,000 revisions and 1.5 × at 1,000: 15 ns more for 32 revisions, 180 ns for 380 ([times](#reading-a-long-list)). Whole reads of such a store take 1.01 to 1.02 × | None in SH1. The meter log's five hot readings change in every commit and have neither | Each such gap is stored apart from the others, which takes half the bytes, and is put back first. Storing none apart was tried: it reads like the other lists, but pages of nodes that change in bursts then take 4.8 × main's bytes. Allowing it only where it halves a block left this shape at 1.3 × and let lists outgrow main's |
| Encoding a changed list of more than 10 revisions looks for a repetition | About 400 instructions for each group of 32 gaps. Together with the packing more than main needs in two of the shapes above: equal gaps with one other gap (1,400 instructions per list), and 300 revisions without a rule (4,900 per list; between 0.98 × and 1.21 × in two builds that differ in a few lines, by what the JIT compiler inlines) | Per changed node with such a history. None in SH1 | Without the search the bytes of regular histories grow without bound. The first form of the search took 2,600 instructions per group. Now two bits of each gap rule out most periods in one word, a group is not measured again when its repetition does not pay, and gaps below 4 are not packed a second time. Another loop for the packing was tried and gained nothing |
| Merging three fragments of 1,024 lists of 10 | 1,104,259 → 1,172,043 instructions | None in SH1 | Each list is taken out and packed again. The same read decodes the page with 171,800 instructions fewer, so it does 0.94 × of main's work |
| Unpacking a fragment with one entry | Up to 2,400 instructions more from three fragments when the code is compiled for nothing else; fewer than main in a mixed run | Every commit that changes one node of a page | The same commit saves 8,300 instructions in the encode and 3,800 in each fragment it decodes |
| The first long lists that a process decodes with vectors | About 30 MB of short-lived objects until the vector code is compiled, and the compilation itself. After that a read allocates 0.65 to 0.83 × main's bytes | Once per process, when it has decoded half a million values and then meets a list of 64 or more revisions | Without vectors a read of `BURSTS` takes 1.24 × main's time and one of `SHARED` up to 1.06 ×. Main's column scans start vectors in the same way |
| The first page that a thread writes or merges | About 180 KB of scratch memory, once per thread, reused for every later page | Once per thread | It is what keeps the encode free of garbage. Main keeps scratch buffers per thread for its compression too; they were not counted |

**Cache lines that are missed.** 400,000 lookups of random nodes, the touched lines run through a
simulated cache with least-recently-used replacement. More lines per lookup do not mean more misses,
because the page is a fraction of its former size in memory:

| Store | Touched lines, main → now | Missed with 32 KB | Missed with 256 KB | Missed with 1 MB |
| --- | ---: | ---: | ---: | ---: |
| `contracts`, 2.7 million nodes | 32.5 MB → 0.76 MB | 3.11 → 2.94 | 2.95 → 1.87 | 2.54 → 0.00 |
| 900 lists per page, 20,000 nodes | 667 KB → 82 KB | 2.30 → 1.89 | 1.34 → 0.00 | 0 → 0 |
| Own long lists, 2,500 nodes | 107 KB → 44 KB | 1.60 → 0.41 | 0 → 0 | 0 → 0 |

### Long histories

These counts were made without [joined lists](#joined-lists), which change the last two rows of the first table and
`SHARED` in the second.

The counts of whole commits first showed what no data set at hand contains: how the bytes of a page
grow over thousands of commits. Bytes of a page with 200 nodes that each have an own list, main → now;
in brackets the share, and the share before a block could say that its gaps repeat:

| Change of the nodes | 300 commits | 1,000 commits | 3,000 commits |
| --- | ---: | ---: | ---: |
| In every commit | 3,028 → 1,345 (0.44; 0.62) | 4,050 → 1,838 (0.45; 1.26) | 25,642 → 2,428 (0.09; 0.57) |
| In every tenth commit | 2,711 → 1,992 (0.73; 1.33) | 3,203 → 2,156 (0.67; 2.89) | 3,643 → 2,405 (0.66; 6.95) |
| In five of seven commits | 4,366 → 2,257 (0.52; 2.21) | 5,077 → 2,485 (0.49; 5.91) | 101,623 → 2,625 (0.03; 0.88) |
| Every 7.3 commits | 3,453 → 2,813 (0.81; 1.12) | 5,559 → 3,005 (0.54; 1.78) | 7,879 → 3,209 (0.41; 3.38) |
| In five of seven, 2 % of them left out | 8,032 → 7,431 (0.93; 1.33) | 17,328 → 19,966 (**1.15**; 1.80) | 109,388 → 55,672 (0.51; 0.82) |
| In every tenth, 3 % of them left out | 2,857 → 2,817 (0.99; 1.27) | 5,596 → 7,372 (**1.32**; 1.82) | 11,647 → 19,364 (**1.66**; 2.40) |
| In a random 8 % | 5,778 → 4,095 (0.71; 0.71) | 14,195 → 10,749 (0.76; 0.76) | 34,517 → 29,081 (0.84; 0.84) |
| In a random half | 14,525 → 10,199 (0.70; 0.70) | 37,471 → 30,441 (0.81; 0.81) | 107,115 → 86,647 (0.81; 0.81) |
| All in the same irregular 8 %, joined at different times | 2,053 → 2,268 (**1.10**; 1.10) | 3,188 → 7,622 (**2.39**; 2.39) | 5,693 → 23,710 (**4.16**; 4.19) |
| All in the same irregular half, joined at different times | 4,098 → 4,558 (**1.11**; 1.11) | 9,661 → 17,855 (**1.85**; 1.86) | 101,303 → 60,468 (0.60; 0.60) |

With 1,024 such nodes no page is more than 3 % larger than on main, and one node alone takes at most
0.61 × main's bytes.

**Whole commits.** Bytes that one commit writes to the data file, over all its pages, in the stores of
the timing kit with 20,000 members (sliding snapshot). It is the mean of 400 commits after 300 others,
and of 40 larger ones after 100 others:

| Store | One change, main → now | 200 changes, main → now |
| --- | ---: | ---: |
| Meter readings | 11,030 → 10,807 | 195,653 → 176,918 |
| Every second number changed once | 4,253 → **4,408** | 91,087 → 76,443 |
| About 900 lists per page | 9,094 → 7,336 | 169,169 → 118,827 |
| Five nodes per page with 40 revisions | 4,047 → 3,838 | 81,051 → 70,581 |
| Every node its own long list | 11,312 → 9,545 | 28,645 → **28,918** |
| Long lists with only their ends in common (`SHARED`) | 6,621 → **14,481** | 14,213 → **41,465** |
| Long lists with wide gaps among narrow ones (`BURSTS`) | 41,726 → 30,568 | 97,230 → 74,933 |

`SHARED` is the worst case found: a commit of one change writes 2.2 × and one of 200 changes 2.9 × the
bytes of main. The store is made for the case, and no data set at hand has it;
[a price list whose prices change together would](FORMAT_INTEGRATION.md#nodes-that-change-together). It does not take more
processor time: 1.02 × for one change (six rounds) and 1.01 × for 200 (three rounds after 600 commits;
before that the compiler still works, longer for the new code). What is left is to write the additional
8 KB and 27 KB. Whether that makes such a commit measurably slower is what the stage `commit` of the
timing kit has to show; if it does, the condition below is not met for data of this shape.

The same commits allocate between 16.9 % less and 0.2 % more than on main, a load 0.3 to 0.5 % less. Every read
allocates less: a cached lookup 136 bytes instead of 176, a scan of all nodes about a third less.

**Pages compared one by one.** Of the 42,197 history pages of SH1 none is larger than the page that
main writes for the same nodes in the same revision; the largest share is 0.58. In the meter log it
is 0.40.

## Joined lists

[FMT-244](../spec/FMT-disk-format.md#fmt-244--joined-lists-of-a-node-history-page) was added after the seven parts of
the format were counted together. Nodes that were added at different times and have changed in the same commits since
have different lists with the same end. They can share a *common list* now. Each of them stores its first revision and
only what differs: a common change it missed, or a change of its own.

**Decision.** The maintainer accepted the joined lists on 2026-12-26, if a lookup is no slower than on main. The
[counts](#the-lookup-was-repaired) meet that; the timing on a quiet machine has to confirm it. It is three commits: the form, the [repair of its lookup](#the-lookup-was-repaired) and the counts of the repair.
Reverting them, the newest first, takes it out again without another change.

### What it brings

Bytes of one page with nodes that joined at different times in the first half of the commits, mean of five random
histories:

| Common changes | Nodes | Commits | Main | Without | With |
| --- | ---: | ---: | ---: | ---: | ---: |
| 8 % of the commits | 20 | 1,000 | 1,024 | 1,092 | 223 |
| | 200 | 300 | 2,207 | 2,607 | 1,180 |
| | 200 | 1,000 | 3,600 | 8,878 | 1,305 |
| | 200 | 3,000 | 6,721 | 27,643 | 1,617 |
| | 1,024 | 3,000 | 179,038 | 108,529 | 5,701 |
| Half of the commits | 20 | 1,000 | 2,589 | 3,078 | 350 |
| | 200 | 300 | 4,189 | 5,718 | 943 |
| | 200 | 1,000 | 9,607 | 25,013 | 1,458 |
| | 200 | 3,000 | 107,297 | 82,152 | 2,191 |
| | 1,024 | 3,000 | 259,453 | 212,334 | 191,562 |

In the last row most lists stay alone: a page under modification holds the common list once for each node, and the
writer stops joining when that would take more than three quarters of the largest page.

| Store | Main | Without | With |
| --- | ---: | ---: | ---: |
| `SHARED`, node history after 1,000 commits | 2,664,562 | 3,222,874 | 904,294 |
| `SHARED`, commit of one change | 5,214 | 7,091 | 3,066 |
| `SHARED`, commit of 200 changes | 17,215 | 42,012 | 10,191 |
| Price list, a tenth of 1,000 commits common, node history | 1,167,696 | 1,307,200 | 675,289 |
| the same, all pages | 7,811,660 | 7,670,475 | 7,037,500 |
| Price list, half of the commits common, node history | 4,735,473 | 9,123,938 | 1,545,041 |
| the same, all pages | 11,814,732 | 15,988,098 | 8,406,631 |

### What it costs where the shape does not occur

No byte. SH1 25k, the meter log, `HISTORIES` and `COUNTERS` have the same number of pages and of bytes of every page
kind with and without it. (Loads of SH1 25k end with 61,226,058 or with 61,239,238 bytes in all pages, with and without
it: some give the change log 302 leaves more. Loads that ended alike were compared.)

SH1 has no list of more than 10 revisions, so a page there costs one comparison when it is written and one when it is
read. A page with four or more long lists of 16 bytes or more is looked at closer: the writer decodes five lists and
compares their last eight revisions, and four more only if two of these are alike. That is 4 to 5 % of the instructions
that write such a page: 496,890 → 517,623 for 205 lists of 33 revisions and 550,205 → 576,633 for 205 lists of 300. A
page of short lists takes 489,646 → 491,752.

Between whole commits this is not visible. `HISTORIES`, in which every node has a random list of its own, pays it at each
page it writes. A commit of one change there takes 5.78 → 5.87 million instructions, less than two counts of the same
code can differ by. A commit of 200 changes takes 4.75 → 4.55 ms of processor time (medians of five processes, which
spread over 1.3 ms). A lookup of a node there takes 1,563 → 1,629 instructions, and 135 → 140 ns, where main takes 166
(medians of three processes).

### What it costs where it does

* **A lookup of a joined node** copies the common list and applies the short list of its own. A loaded page decodes a
  common list for the first lookup that needs it and keeps it ([below](#the-lookup-was-repaired)). In `SHARED` that is
  2,106 to 2,245 instructions, against 4,463 to 4,509 on main.
* **A page keeps the decoded common lists**, 4 bytes for a revision and 65,536 bytes at most. They count in the size by
  which the cache charges the page, from the time it is loaded.
* **The writer** compares each changed list of a page with the two common lists that most nodes share, then with at most
  four new ones, and makes a new one only if it halves what the nodes have of their own. Before these limits a page
  collected more than ten slightly different common lists, and after a thousand commits one of 200 changes took four times
  the processor time. Now it takes 28.0 million instructions on main, 32.6 without joined lists and 30.1 with
  them, and 5.46, 5.04 and 5.46 ms of processor time (medians of six processes, which spread over 1 ms). To bring a whole page of such nodes into the form for the first time takes 1.78
  million instructions instead of 0.54.
* **A page under modification** repeats the common list in the slot of every joined node, because its slots are
  independent of each other. That form exists in memory only.
* **Two images.** Which lists are joined may depend on the joins that a page had when it was read, so equal contents can
  have different bytes on such a page. Elsewhere one content still has one image.

### The lookup was repaired

At first a lookup decoded the common list each time, up to twice the revisions of the node, and took 7,340 to 7,521
instructions where main takes 4,373. The maintainer's condition of 2026-12-26 is that such a lookup is no slower than on
main, with the same bytes and without a loss elsewhere. The stored bytes did not change; what a page in memory keeps
did. All counts are of the kit's stores with 20,000 nodes and sliding snapshots: instructions
are from two processes (one for `COUNTERS` and for commits), times are medians of five processes for `SHARED` and for
commits and of three for the others, unless a row says otherwise.

| Lookup of one node, warm | Main | Before | After |
| --- | ---: | ---: | ---: |
| `SHARED`, instructions | 4,463 to 4,509 | 7,444 to 7,679 | 2,106 to 2,245 |
| `SHARED`, ns of processor time | 538 | 683 | 358 |
| `HISTORIES`, instructions | 1,737 to 1,770 | 1,631 | 1,567 to 1,631 |
| `HISTORIES`, ns | 152 | 144 | 146 |
| `COUNTERS`, instructions | 1,015 | 958 | 962 |
| `COUNTERS`, ns | 86 | 76 | 74 |

The times of `SHARED` depend on how fast the machine writes the new arrays: between 148 and 411 ns after the repair, and
between 349 and 625 on main. In every group of runs the lookup was faster than on main. The JIT compiler decides about
24 allocated bytes of a lookup, before the repair and after it; otherwise it allocates the record and its array.

| Other work | Main | Before | After |
| --- | ---: | ---: | ---: |
| `SHARED`, page loaded and merged for one lookup, all caches cleared, million instructions | 2.74 | 2.19 | 2.19 |
| the same, allocated bytes | 36,877 | 31,542 | 32,421 |
| `SHARED`, lookup in a write transaction, page modified, ns (two processes) | 587 | 695 | 384 |
| `HISTORIES`, the same | 114 | 147 | 117 |
| `SHARED`, commit of 200 changes, ms of processor time | 4.65 | 4.58 | 4.58 |
| the same, million instructions | 25.6 | 25.7 | 25.5 |
| `SHARED`, commit of one change, ms (three processes) | 1.45 | 1.39 | 1.36 |
| `HISTORIES`, commit of 200 changes, ms | 4.74 | 4.00 | 4.03 |
| the same, million instructions | 29.7 | 27.3 | 27.3 |
| `COUNTERS`, commit of 200 changes, ms (three processes) | 13.9 | 12.6 | 12.5 |

| Size in the caches after every node was read, merged pages / fragments | Main | Before | After |
| --- | ---: | ---: | ---: |
| `SHARED` | 163,840 / 376,832 | 40,960 / 90,112 | 44,060 / 96,288 |
| `HISTORIES` | 196,608 / 393,216 | 114,688 / 221,184 | the same |
| `COUNTERS` | 671,744 / 1,359,872 | 114,688 / 311,296 | the same |

The time before the repair in a write transaction is from another run, in which main took 531 ns. The rows on merging,
on the commit of one change and on the caches were counted before the last step of the repair, which only changed how a
transaction reads packed lists from slots.

A fragment is charged for its common lists too, although only a lookup in it would decode them.

What a merge, a scan of the runs, the writer and the page on disk do with joined lists is as before: none of them decodes
one more. In a page under modification the slots repeat the bytes of the common list, so the transaction finds a decoded
one by these bytes. It reads packed lists from their slots in place now as well, which it copied first before.

**Left:** the first lookup of a common list on a loaded page decodes it, as every lookup did before. A lookup also
decodes a common list again that lies beyond the 65,536 bytes of its page, and one in a cached page whose fragments did
not fit an encoded page together and which therefore has slots. No store counted here has such a page.

### Choices in it

| Choice | Why | The other choice |
| --- | --- | --- |
| A node lists what differs, missed changes too | A missed change costs one revision | "My beginning, then the end of list *n*" cannot say a missed change, and a commit that sets a value to what it is records none (TXN-313) |
| The common list is a list of its own | It can be what most nodes have | The longest list of a node as the common one. It was not counted: a missed change of that node would have to be repaired in all others, and a commit to it changes all others |
| A common list has at most twice the revisions of a list that joins it | It bounds the copy that a lookup makes, and what the first one decodes | Four times: up to 5 % fewer bytes on the pages of 200 nodes above, a third more with 1,024, and a lookup copies up to twice as much |
| The page finds the groups by itself | No setting to know | |

## Choices a maintainer could take differently

[FMT-241](../spec/FMT-disk-format.md#fmt-241--node-history-page) follows the recommendation in each row.

**Decision.** The maintainer accepted all 13 recommendations on 2026-12-25. They can be changed until
the format is frozen. The condition, which holds for every part of the 1.0 storage format: no
measurable slowdown, for reads and for commits. A part that is measurably slower than main does not
go in as it is, and a smaller size does not excuse it.

One row differs from what was accepted: the encoding of lists of more than 10 revisions. The accepted
one did not hold the condition for the bytes of a commit, so it was replaced on the same day. The
maintainer accepted its own widths and repetitions on 2026-12-26, under the same condition.

| Choice | Recommendation | What the other choice costs |
| --- | --- | --- |
| Runs or direct codes | Runs | Direct: about 40 instructions fewer and two cache lines more per lookup, 2.9 times the bytes in `contracts`, 4.3 times in the meter log |
| A page kind of its own (21) or a body form inside page kind 1 | Page kind 21 | A form inside kind 1 needs a discriminator there, and every reader of kind 1 has to test it. A new kind uses up one ID |
| Starts of 1 byte with counts per 256 slots, or of 10 or 16 bits | 1 byte | 10 bits: 8 % more bytes and an unaligned read per search step. 16 bits: 41 % more |
| Starts of a page with more than 128 runs as a map of 128 bytes | Yes | Bytes only: 1.8 times today's size when one field of every record is updated. The map costs a second form of one lane, which only the loader and the encoder see |
| Starts in front of the codes, or behind the lanes that a lookup reads | Behind | In front they push codes and lists into a second cache line; same bytes |
| Keep the 8-byte page salt | Keep | Without it 42,197 pages of SH1 save 338 KB, and equal pages have equal images again (FMT-206) |
| Lists of more than 10 revisions in the current integer encoding, or packed with their own widths and repetitions | Own widths and repetitions. **Changed after the decision**, which was for the current encoding | The current encoding breaks the condition above: a page in which every node has its own list of 11 revisions took 25,864 bytes, 2.8 times as much as main ([counts](#cost-against-main)). Own widths alone let the bytes of regular histories grow to 6.95 times ([counts](#long-histories)). SH1 has no such list |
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

The changed-source lane was run in parts, the last one on `0f4b2ce4`. In the codec of the packed histories,
the vector code, the encoder, the lanes and the leaf page it made about 1,090 mutants of the changed
lines. The survivors, which the lane reports on a pull request unless they have an entry:

- **Equivalent**, with an entry in `.github/mutation-dispositions.toml`: 13 in the encoder and the codec.
- **The same result for other work.** Most of the rest: which of two loops decodes or packs a block,
  whether a list of exactly 64 revisions uses vectors, when a buffer grows, which periods are looked at
  first. The rule for entries does not call a mutant equivalent when its cost differs, so these have
  none. The time of a read or a commit is what the timing kit checks.
- **No reader.** Four change `lastSlotIndex` of a leaf page, which only tests of other methods read.
- **Memory after a failed merge.** Two remove its release. No input is known that makes a merge fail
  there, so no test covers them.

Reading the reports found one defect, an outlier without high bits that was accepted
([write-up](postmortems/history-outlier-without-high-bits.md)), and four faults that no test would have
noticed, which have tests now: a page that keeps its old image after taking entries, a newer entry lost
inside an older run that spills, a wrapping sum in the vector code, and a repetition that ends at the
largest revision. One test detected 261 mutants for a wrong reason and was corrected
([write-up](postmortems/revision-list-codec-test-thread-state.md)).

## Files other changes may touch too

The bytes of `compat-1-0-store.zip` and `readers-1-0-format.zip` were generated again, because both hold node history.
Any other change of the format that lands beside this one has to generate them once more.
The packer is `HeapBits.pack`, and one value is read with `BitUnpackSimd.decodeOneLoad`; the
change adds no other packing code.
