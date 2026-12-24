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
