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
form that is not worse than today in either count, and the smaller one. A first runs prototype that
read each lane offset from the header took about 390 instructions, more than today; the offsets are
therefore kept packed in 32 bytes in front of the lanes in memory. A search over eight starts at a
time in one word gave no steady gain over the plain binary search and was dropped.

These are counts, not timings. A paired timing on a quiet machine has to follow before a merge.

## Choices a maintainer could take differently

[FMT-241](../spec/FMT-disk-format.md#fmt-241--node-history-page) follows the recommendation in each row.

| Choice | Recommendation | What the other choice costs |
| --- | --- | --- |
| Runs or direct codes | Runs | Direct: about 40 instructions fewer and two cache lines more per lookup, 2.9 times the bytes in `contracts`, 4.3 times in the meter log |
| A page kind of its own (21) or a body form inside page kind 1 | Page kind 21 | A form inside kind 1 needs a discriminator there, and every reader of kind 1 has to test it. A new kind uses up one ID |
| Starts of 1 byte with counts per 256 slots, or of 10 or 16 bits | 1 byte | 10 bits: 8 % more bytes and an unaligned read per search step. 16 bits: 41 % more |
| A 144-byte bitmap of run starts on disk for pages with more than 140 runs | No | It would shorten the few densest pages, and the page reader would need a second form. In memory every page has that bitmap |
| Starts in front of the codes, or behind the lanes that a lookup reads | Behind | In front they push codes and lists into a second cache line; same bytes |
| Keep the 8-byte page salt | Keep | Without it 42,197 pages of SH1 save 338 KB, and equal pages have equal images again (FMT-206) |
| Lists of more than 10 revisions in the current integer encoding, or packed with their own widths | Current encoding | Own widths could be smaller for lists between about 11 and 31 revisions; long lists would be decoded by new code whose speed is not known. SH1 has no such list |
| Say "removed" with a code, or drop the entry | A code | A dropped entry would let an older fragment's list show through |
| Oversized lists stay in overflow pages from 1,023 bytes on | Keep the limit | A higher limit saves a page read for lists of some thousand revisions, and rewrites the whole list with every change of the page |
| A bit for the integer values of pull request 1610 | Leave the bits unassigned | A reserved bit would fix a layout nobody has specified; an unassigned one is refused in the same way |
| The document root in the first page of the index | Say "removed" for it | Keeping the record needs a second record form in this page, and no reader looks for it there. Saying nothing leaves the page incomplete for ever, so its lookups read an older fragment more in every second revision under the incremental strategy |
| Unpack pages under modification into the slotted working form | Unpack | Editing in place would save copying, and every write path would need a second form |
| Record XML node history | Not in this change | It is missing today (VER-207) and changes what an XML commit writes |

An outer encoding for whole pages is left out as asked; an unassigned flag bit can carry it later.
