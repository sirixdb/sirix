# The 1.0 format as one: seven parts on one branch

Seven branches each built one part of the 1.0 on-disk format. This page records how they were joined, where
they met, what the whole stores and costs against `main`, and what has to be done to take a part out again.
The layouts are owned by the [format chapter](../spec/FMT-disk-format.md); what a part costs alone is in its
own document. Everything here is counted, except the processor time in
[one section](#nodes-that-change-together). No elapsed time was measured: that needs the
[driver](#counting-and-timing-it) on a quiet machine.

## Parts

`Main` is the merge base `ac48cdf65`. Main `0f01d501e` was merged after the seven parts (`2aa440070`), and main
`1162284379` after the repairs of the format audit, then `31d7b0d9e`; [what main's versions decided](#decisions-of-the-merge-of-main) is listed
below. Each part is one merge commit, in this order. "Later commits"
are those that change the same files under `src/main`.

| # | Part | Requirements | Head | Merge | Later commits that touch the same code |
|---:|---|---|---|---|---|
| 1 | A commit stores no index page that did not change | TXN-313 | `62401eceb` | `9287246cc` | parts 2 and 6 and `fb6c6a9e3` (`AbstractHOTIndexWriter`, `HOTLeafPage`), 3 (`ProjectionIndexHOTStorage`), 5, 6 and 7 (`PageKind`) |
| 2 | Change log as columns and flag blocks | FMT-237 to FMT-239 | `85a0a181e` | `e00cd8c2c` | `9cf1ab90d` (`BitUnpackSimd`, `ChangeLogFlagBlock`, `ChangeLogSlabDecoder`, `ChangeLogSlabEncoder`), parts 5 and 6 (`BitUnpackSimd`, `NodeStorageEngineReader`) |
| 3 | Integer forms of projection columns | FMT-240 | `8e501d3dc` | `237ff0ff3` | none |
| 4 | Temporal aggregates in narrow columns | FMT-601 to FMT-605 | `61163601b` | `081d9df35` | part 6 (`HeapBits`) |
| 5 | Node history | FMT-241 to FMT-243, with TXN-406, VER-104, VER-207, VER-208 | `0f4b2ce47`, then `532d6cce3` | `1441901fc`, then `7d24c9ce7` | part 6 (`BitUnpackSimd`, `NodeStorageEngineReader`, `PageKind`), part 7 (`PageKind`), main's 1682 (`VersioningType`) |
| 6 | Index leaves in sections | FMT-233 to FMT-236 | `7b19d5e93` | `f90ae8c14` | part 7 (`PageKind`), `fb6c6a9e3` |
| 7 | Compact parent pages | FMT-228 to FMT-232, VER-305, VER-306, TXN-619 | `8d5714350` | `32794fac3` | `b481b64d1` (`SerializationType`) |

Part 7 waits for its timing, so it came last. It is the easiest to take out.

### Taking a part out

`git revert -m 1 <merge>` conflicts in these files, counted again on 2026-12-29 with the last code. Every removal
changes the bytes of a page, so both fixture archives must be written again afterwards ([VERIFICATION.md](VERIFICATION.md) names the tool). The rows
of its forms in the [corpus inventory](../spec/FMT-corpus-inventory.md), and what `StoredForms` reads for them, go too; without
M1 the rows `SerializationType.HASH_FORM_NONE` and `reference:no-checksum` name members instead of "not stored". The two
registries under `.github/` and the format chapter conflict nearly always; there the entries of the part go
and all others stay.

| Part | Conflicts besides the registries and the format chapter |
|---:|---|
| 7, after M1 | `SerializationType`, `IndirectPageReadBenchmark`, two files of `readers-base-pages`, the budget README, the chapter VER; the changed files of the part itself go. In `SerializationType` take the older side and keep three strict checks: `refuseRetiredReferenceSlot`, more than 4 references, a slot beyond the body |
| 6 | `HOTLeafPage`, `HotLeafStoreWork`, `ValidTimeScanWorkTest`, three tests of its leaves, its study, `docs/README.md`, the chapter CONV. FMT-239 depends on this part and then lacks its key form |
| 5, after its joined lists | its own classes, most of which go; `NodeStorageEngineReader`, `NodeKind`, `PageKind`, `KeyValueLeafPage`, `VersioningType`, `BitUnpackSimd`, five temporal axes, `HeapBitsTest`, its tests, `node-history-timing.sh`, its study. Many repairs came after the merge, so this is work by hand |
| 4 | `HeapBitsTest`, `temporal-aggregate-timing.sh`, its study. Slab format number 5 and the shared group keys (`ChangeLogGroupKey`) are also those of part 2 |
| 3 | the build file of the core, `projection-forms-timing.sh`, the chapter CONV |
| 2 | `ChangeLogFlagBlock`, `ChangeLogSlabDecoder`, `ChangeLogSlabEncoder`, `AbstractHOTIndexWriter`, `BitUnpackSimd`, `ChangeLogCensusMain`, five change-log tests, its study |
| 1 | none to take: main has the part itself since #1692 |

**Checksums and parent pages together.** The checksum of an index child (M1, FMT-249) is stored in the reference block of
part 7, that of an older fragment behind the envelope of the page that follows it ([design](FRAGMENT_CHECKSUMS.md)); that
change came last, so it goes before both. So M1 goes first ([how](FORMAT_FREEZE_AUDIT.md)), then part 7. Format the sources again afterwards. This order was tried on
2026-12-29: the rest compiles, and the 44 tests of the strict parent pages and of the random histories pass. To take out part
7 and keep M1, the older form of a reference would need a checksum field, which is a change of the format of its own.

**The joined lists of node history** (FMT-244) came after the seven parts, as three commits of their own: "Let nodes that
change together share their revisions", the repair of its lookup, "Decode a common list once per loaded page", and "Count the
repaired lookup of joined lists". They are [accepted](#nodes-that-change-together) under a condition. Later repairs of part 5
touch the same files, so a `git revert` of the three, the newest first, conflicts in `NodeStorageEngineReader`, `NodeKind`,
`RevisionListCodec`, `NodeHistoryEncoder`, two tests and the documents; the joiner and its tests go. The short way is one
line: without the call of `joiner.join` in `NodeHistoryEncoder.write` no page gets a joined list. This was tried on
2026-12-29, and the 101 tests of the node history pages and of the random histories pass. What then is never written can be
removed later. To take out part 5, revert the three first.

## Decisions of the maintainer

| Decided | On | Where |
|---|---|---|
| Choices 2 to 9 of the index leaves, as built | 2026-12-26 | [HOT_LEAF_SECTIONS](HOT_LEAF_SECTIONS.md#choices) |
| Choice 1 of the index leaves, the key form with at most two runs | 2026-12-27 | the same |
| Node histories of more than ten revisions in the packed form | 2026-12-26 | [NODE_HISTORY_LAYOUT_STUDY](NODE_HISTORY_LAYOUT_STUDY.md#choices-a-maintainer-could-take-differently) |
| Joined lists (FMT-244), if a lookup is no slower than on main | 2026-12-26 | [below](#nodes-that-change-together) |
| A page that cannot be read is reported as an error (FMT-248) | 2026-12-26 | [FMT-248](../spec/FMT-disk-format.md#fmt-248--a-page-that-cannot-be-read) |
| M1, the checksum in every reference (FMT-249) as an XXH3-64 in eight bytes, and the compact parent pages (part 7, FMT-228 to FMT-232): merged as they are | 2027-01-01 | [FORMAT_PULL_REQUEST](FORMAT_PULL_REQUEST.md#decisions-of-the-project-owner) |
| Every page checksum becomes a CRC32C in four bytes, in a pull request of its own before 2027-01-10 | 2027-01-01 | the same |

All of them hold on one condition: nothing gets measurably slower, for reads and for commits.

Two things are slower than on main and were accepted on 2027-01-01 until the step to CRC32C: the first 40 to 100
commits of a process, and a cold read in a process that has just started
([figures and cause](FORMAT_PULL_REQUEST.md#decisions-of-the-project-owner)). Both parts can still be taken out:
[M1](FORMAT_FREEZE_AUDIT.md#0-state-of-the-repairs), [the compact parent pages](#taking-a-part-out).

## Decisions where the parts met

* **The stopgap of the change log is gone.** `storePassedLeafAsFragment`, its paragraph in FMT-237 and its
  tests are removed. TXN-313 does it for every index. The limits on leaf bytes (16,512, and 33,024 for one
  slab) live on in the writer of part 1.
* **"Ordinary size" is what those limits measure**, not the smaller bytes a leaf takes on disk in sections.
  A leaf therefore splits at the same place as before part 6, and no read opens more leaves.
* **One slab format number, 5**, for the narrow group keys of part 4 and the columns of part 2.
* **One set of functions for packed values.** `HeapBits` packs and unpacks heap arrays, `BitUnpackSimd` keeps
  what reads memory segments with vectors. The first use of `BitUnpackSimd` starts the Vector API, 29 to 38 ms
  in a new process; `HeapBits` does not touch it. Instructions for 64 values: unpack 858 (3 to 20 bits) and
  1,650 (40 to 60 bits) against 1,777 and 2,401 to 4,449 of the functions it replaces; pack 751 to 1,253
  against 864 to 1,293.
* **The projection codec keeps its own loops.** They read byte by byte on purpose: `sirix.projection.manualLE`
  is main's decision for cold queries. The shared functions would be two to three times as fast when warm.
  Changing that is a decision about cold queries, not about the format.
* **A later structure of the engine gets a slot of its own** in the revision root page, and the dictionaries of the
  name page are closed (FMT-227). The other way, to reserve numbers of the name page now, would take them from the
  NAME indexes of users; this one costs a reference of about 18 bytes in each revision of a resource that uses it.
  The symbol tables and the whole values of projections, which stood below the name page then, have a
  [value page](VALUE_PAGE.md) of their own since; the closed dictionaries are 0 in JSON and 0 to 3 in XML.
  The rule changes no byte. Its tests found that a recovery cut a store before it refused it, which is repaired.
* **Leaves without a change.** Part 6 encodes a leaf when it is written, and part 1 forbids one that did not
  change. The check of TXN-313 is an assertion, as on main; a process without assertions stores a complete image.
* **Two readers were lenient and are now strict.** A slot bitmap with zero bytes at its end and a negative
  count of references are refused as damage (`b481b64d1`).

### Decisions of the merge of main

Main `1162284379` holds later, validated versions of several repairs. Its version replaced the older copy here, tests included;
what a part adds on top was carried over by hand.

* **Unchanged index pages (1692, part 1).** Main's position-taking `storeEntry` and its rule for a changed page
  ([HOT_INDEX_SPECIFICATION](HOT_INDEX_SPECIFICATION.md)) hold. The leaf limit of part 2 is one check in front of it, and no
  work for an index without a limit.
* **Restore windows (1682).** Main's `olderFragmentKeys` lists the fragments. The key of the newest one is made by
  `PageFragmentKeyImpl.ofNewest`, because it has to carry the checksum of FMT-249; main's own line would have dropped it.
* **At most 255 older fragments.** The reference blocks of part 7 use main's `SerializationType.MAX_OLDER_FRAGMENTS`
  instead of a number of their own.
* **Routing index of a leaf (1730).** Main builds it only when a leaf of 16 to 32 entries is decoded, and FMT-236 says so. Part 6
  adds one condition: a leaf whose packed keys have no suffix bytes gets none, since its keys are compared as words.
* **Extraction positions (1691 and FMT-305).** The stored position stays the distance from the leading bit; main's width test
  decides which vector routine reads the key.
* **Copied keys (1732).** `copyKey` of main and `copyKeyPrefix` of part 6 both stay: one copies a whole key, the other a
  bounded prefix. `copyKey` reads the tail from the packed sections.
* **Vectors of later commits (1704).** Main's `VectorPage` as it is, with its two forms and the highest index number.
* **A projection behind a truncate.** Main has no repair yet, so the one of this branch stays (`truncateTo`).
* **A packed leaf takes a key in place.** Main asks a leaf whether a key fits without a split. A packed leaf (part 6) answers
  with the bytes its entries have in the ordinary form, which it never exceeds. It is no longer split just because it is packed.
* **Searches and other comparisons are counted apart.** Main counts the key bytes a search reads. Comparing two keys of a
  packed leaf outside a search counted there too; it now has a counter of its own (`HOTLeafPage.packedComparisonReads`), and
  the budget of the valid-time scan bounds the sum of both.
* **Writes that leave a full page (#1727).** Merged on 2026-12-29, after the counts, without a conflict and without a decision.
  It stores no byte differently: the commits of 1, 200 and 5,000 records, counted again with it on both sides, are the same to
  the byte.
* **The corpus of stored examples (#1733).** Main `b04b51642`, merged on 2026-12-29 without a conflict; no main source of the
  format changed. Its [inventory](../spec/FMT-corpus-inventory.md) needs a row for each form, so the parts brought theirs: node
  histories, sections of index leaves, integer lanes, flag blocks, aggregate parts and reference blocks. The scanner of the
  corpus reads them from the stored bytes. Four new members hold what no member of main holds: node histories, a projection of
  few numbers, indexes without an entry and an aggregate with few cells. Two more forms are left out, each with its reason. The three
  rows that main has open stay open. Main's generator wrote another place into the settings of a member before it packed it.
  Here no file names a place (CONF-113) and a changed settings file is refused (CONF-114), so the corpus is packed as it was written; two runs are
  compared without the checksum, which covers the drawn identity. The number of members a test of main names is 66, not 62.
* **Two inputs of main's restore window test.** It changed the settings file without its checksum (CONF-114) and stored node
  histories that go down (`2004, 1008`), which VER-207 excludes and FMT-241 refuses to write. The test now writes a settings
  file with its checksum and ascending histories. What it asserts is unchanged.
* **One-call JSON version storage (#1734).** Main `6257a6bfa`, merged on 2026-12-29 without a conflict.
* **Creation failures and the close of a worker (#1735).** Main `4def09dc1`, merged on 2026-12-30. Both sides had taken the
  number TXN-617. Main keeps it, with TXN-618 behind it; the requirement of part 7, stored references point backward, is
  [TXN-619](../spec/TXN-transactions-durability.md#txn-619--stored-references-point-backward) now. No stored byte and no read
  code is touched.
* **Order labels of projection rows (#1713, FMT-310).** Main `d2b4de4c8`, merged on 2026-12-30; only the table of reviewed
  mutants conflicted, and both sides stay in it. Its product code meets part 3 in `ProjectionIndexHOTStorage` and the two
  codecs. The rewrite of the labels of a whole cluster (`ProjectionOrderLabelPatch`) publishes the keys segment and the
  descriptor of a row group through `putColumnSegmentSlot` and `putBlob`, which keep at most 512 bytes of a value in a leaf
  and put a longer one into an overflow page, as before part 3. The projection index has no limit on leaf bytes; the
  change log and the [aggregate trees](#small-aggregate-trees) have one. Its suites (`ProjectionOrder*`,
  `ProjectionStructuralOrderAllocationTest`, `SirixDeweyID*`, the query histories of `ProjectionOrderHistoryPropertyTest`)
  pass on the joined format. It is the comparison base for the commit counts of projections.
* **Isolation of `MainTest` and time limits of the core tests (#1736).** Main `265abb11c`, merged on 2026-12-30 without a
  conflict: test and CI files only. A partitioned run of the core tests on Linux now ends after 27 minutes; main's lane
  without index tests takes 20 to 22 ([headroom](CI_CORE_HEADROOM.md)).
* **Uncertain commits and durability recovery (#1709), job list of the CI verdict (#1737).** Main `597fef2b0`, merged on
  2026-12-30. Three conflicts: the catalogue of the index definitions is printed into memory first (main,
  [TXN-706](../spec/TXN-transactions-durability.md)) and in UTF-8 (the audit); the Java API manifest has the hash of the merged
  `ResourceSession`; TXN-404 names the tests of both sides. Where the rules meet: this branch adds no force of a file,
  so none can be repeated after a failure; the recovery after a reopen copies the stored bytes of the accepted root
  reference from one slot to the other, checksum included, and does not encode it again; and every write of the
  parts happens inside the commit that the fence of an uncertain outcome refuses at its start, also the pages a commit
  leaves out because they did not change.
* **Subtree moves keep the order of DeweyIDs, XML selections by revision (#1738).** Main `43bdeb145`, merged on
  2026-12-30. Two conflicts, both lists of tests: the tests of `JsonNodeTrxImpl` for mutation runs and the table row of
  TXN-701 keep those of both sides. Where the rules meet: main's limit on the bytes of a DeweyID is a rule of the slots
  of document records, which the parts leave as they are (a record in a row has the same DeweyID, FMT-262); the slots of the packed node history, which part 5 rewrote,
  hold no DeweyID.
* **Heap of large values in cached page fragments bounded (#1739).** Main `bf2cd4cdc`, merged on 2026-12-30. Three
  conflicts: the imports of `AbstractResourceSession`, the read of a record in `NodeStorageEngineReader` (the split of
  part 5 into a history in runs and a slotted record, with the record key that main now hands to `readOverflowPage`),
  and lists of tests for mutation runs. Where the rules meet: main's test of the ownership of overflow records wrote
  into the index of changed nodes, which the audit removed as unused, and uses the node history index now; and
  `lookupSlotWithGuard` no longer reads an overflow page, so for an unreadable one FMT-248 asks the error of the reads
  that hand out the record and, of this lookup, a place without a value that is not "absent".

### Errors the joined tests found

| Error | On main too | Where |
|---|---|---|
| A restore window of one listed an older fragment nobody reads | no longer | main's version (1682) |
| Vectors added by a later commit were lost | no longer | main's version (1704) |
| A projection kept in memory outlived a truncate | yes | `3d66dd2cc` (`NodeStorageEngineWriter.truncateTo`); main gets a repair of all caches from another branch |
| The cursor of an XML resource never returned a value node (`getValueNode()`; no stored value was wrong) | yes | [write-up](postmortems/xml-value-node-of-the-cursor.md); no part touches it, the mutation lane found it |
| Node history was wrong after some reverts | yes | part 5; pull request 1673, which is part of this branch |
| After a truncate a node had the name of the removed revision, or none | yes | `a99e026c9` (`BufferManagerImpl.clearCachesForResource`); [write-up](postmortems/names-cache-after-truncate.md) |
| An allocation test failed beside tests with mocks | no, the test is new | `5ca22dc1d`, [write-up](postmortems/allocation-test-beside-mocks.md) |

`WholeFormatHistoryDifferentialTest` compares random histories of a store with a plain model: all four
versioning types, windows of 1, 3 and 8, every index kind, revert, truncate and reopen, reads of every
revision.

## Bytes

Counted with [PageKindCensus.java](../bundles/sirix-query/bench/format-bytes/PageKindCensus.java), which reads
the frames of `sirix.data`. SH1 is the repository's bitemporal generator. *Orders* is a JSON store of 100,000
orders with times of day to the second, written in 20 commits behind the load.

Counted on 2026-12-29 against main `1162284379`, which already leaves out unchanged index pages (#1692).

| Store | Main | Joined | Share |
|---|---:|---:|---:|
| SH1 100k, all pages | 453,230,889 | 242,641,263 | 53.5 % |
| SH1 100k, files | 465,297,408 | 255,582,208 | 54.9 % |
| SH1 25k, all pages | 116,712,216 | 61,898,237 | 53.0 % |
| SH1 25k, files | 132,653,056 | 71,188,480 | 53.7 % |
| Orders, all pages | 103,934,707 | 55,485,973 | 53.4 % |
| Orders, files | 109,445,120 | 59,113,472 | 54.0 % |

By page kind, SH1 100k (155,065 pages on main, 148,459 joined) and orders:

| Pages | SH1 100k main | Joined | Orders main | Joined |
|---|---:|---:|---:|---:|
| Leaves: value index | 58,599,152 | 15,200,325 | 72,536,158 | 31,784,489 |
| Leaves: change log | 53,664,026 | 14,327,234 | | |
| Leaves: temporal aggregates | 107,242,465 | 22,488,908 | | |
| Leaves: valid time | 23,547,739 | 6,440,740 | 8,639,472 | 2,084,190 |
| Leaves: projection | 14,705,677 | 9,688,121 | 2,041,935 | 1,293,229 |
| Overflow (projection segments) | 51,163,001 | 41,174,374 | 3,341,890 | 3,341,890 |
| Node history | 14,284,009 | 3,889,814 | 270,762 | 27,554 |
| Parents of index leaves | 1,429,912 | 1,304,132 | 956,464 | **1,050,341** |
| Parents of record pages | 3,624,728 | 3,175,256 | 709,146 | 474,893 |
| Document records | 124,832,312 | 124,832,312 | 7,687,224 | 7,687,224 |

Document records are now half of the store. No part touches them. The parents hold the checksum of every reference (M1),
about 2.1 MB of SH1 100k and 1.2 MB of the orders: 0.9 % and 2.2 % of all pages.

Bytes of one commit to a store of 100,000 orders, mean of four:

| Records changed | Main | Joined | Share |
|---:|---:|---:|---:|
| 1 | 398,804 | 381,137 | 95.6 % |
| 200 | 1,617,359 | 963,014 | 59.5 % |
| 5,000 | 5,381,847 | 2,912,409 | 54.1 % |

### The sum of the parts

Alone, the parts save in the files of SH1 100k: 1 and 2 together 50.3 MB, 3 about 10 MB, 4 85.5 MB, 5 10.4 MB,
6 83.9 MB, 7 about 2.7 MB. That is about 243 MB; together they save 218.1 MB. These numbers are against main before #1692;
against main of today, which holds part 1, it is 209.7 MB. The missing 25 MB were promised twice: the sections of part 6 and
the columns of parts 2 and 4 both remove the slot directories, lengths and repeated key bytes of the same leaves. No part
stores more in the joined format than alone.

| Lane | Its part alone | Joined |
|---|---:|---:|
| Change log | 15,713,869 | 14,327,234 |
| Temporal aggregates | 26,117,312 | 22,488,908 |

## Work of reads

Orders with 100,000 records and 20 commits, main `1162284379` → joined, per call, counted on 2026-12-29. Instructions come
from callgrind (the container has no processor counters), without the JIT compiler's threads. Bytes are allocated by the
calling thread at the last revision. The last column is the read calls and bytes of a read with empty caches at the last
revision.

| Read | Instructions, first revision | Instructions, last revision | Allocated | Empty cache: calls / bytes |
|---|---:|---:|---:|---:|
| Point read of a number | 14,597 → 14,824 (+1.6 %) | 14,851 → 15,022 (+1.2 %) | 4,256 → 4,255 | 13 / 23,598 → 13 / 13,701 |
| Point read of a text | 18,615 → 19,800 (+6.4 %) | 18,966 → 19,493 (+2.8 %) | 4,626 → 4,628 | 14 / 25,795 → 14 / 18,038 |
| Point read of an absent number | 10,481 → 10,510 (+0.3 %) | 10,761 → 10,641 (−1.1 %) | 3,636 → 3,642 | 41 / 164,008 → 41 / 44,488 |
| Range of 1,000 records | 3.625 → 3.545 million (−2.2 %) | 3.620 → 3.685 million (+1.8 %) | 404,910 → 404,910 | 17 / 48,266 → 17 / 18,767 |
| Scan of a value index | 277.5 → 260.0 million (−6.3 %) | 298.4 → 260.4 million (−12.7 %) | 34,323,416 → 34,323,416 | 989 / 3,678,234 → 987 / 1,895,138 |
| Path index, name index | 62.2 → 60.0 million each (−3.5 %) | 69.9 → 69.9 million each (0.0 %) | 12,072,672 → 12,072,672 | 23 / 176,818 → 21 / 176,803 |
| Range over valid times | 69.6 → 48.0 million (−31.0 %) | 69.6 → 49.3 million (−29.2 %) | 711,704 → 711,584 | 320 / 929,615 → 278 / 260,063 |
| Grouping over a projection | 15.09 → 15.17 million (+0.5 %) | 16.49 → 16.41 million (−0.4 %) | 92,724 → 92,529 | 9 / 7,178 → 9 / 7,178 |
| Range sum over a projection | 2.362 → 2.059 million (−12.8 %) | 2.353 → 2.072 million (−11.9 %) | 99,360 → 99,168 | as above |

One process per figure: a point read has compiled forms that differ by some percent, in both arms.

| Commit to the same store | Instructions | Allocated |
|---|---:|---:|
| 1 record | 34.93 → 35.94 million (+2.9 %) | 4,067,557 → 3,509,292 (−13.7 %) |
| 1 record, after 700 commits in the process | 31.43 → 33.11 million (+5.3 %) | 4,113,721 → 3,560,149 (−13.5 %) |
| 200 records | 770.1 → 753.8 million (−2.1 %) | 76,858,821 → 65,942,378 (−14.2 %) |
| 5,000 records | 8,545 → 8,589 million (+0.5 %) | 2,036,052,941 → 1,971,595,870 (−3.2 %) |

The checksum of every reference (M1) is what a small commit costs more: it reads about 300 older pages with 1.86 MB, and
hashing them takes two million instructions. Less these, the commit of one record is cheaper than on main
([numbers](FORMAT_FREEZE_AUDIT.md#0-state-of-the-repairs)). In the first count of the joined branch a commit of 200 records
took 9.0 % more. Three causes are removed: the hash of the library, which called a method for each 8 bytes; a search of the
whole leaf for each entry that a commit carries forward; and a key array and a search for each entry when a leaf is rebuilt
from its fragments.

### Counted again with the counters of a processor

The table above comes from callgrind. On 2026-12-30 the same store was counted on a machine with counters, main
`d2b4de4c8` → branch `8c9db4a3a` with the shortcut of the point lookup: instructions in user mode of the thread that
calls, after a warm-up in the same process, median of three processes that differ by at most 0.7 %.

| Read | First revision | Last revision |
|---|---:|---:|
| Point read of a text | 13,768 → 14,640 (+6.3 %) | 14,228 → 14,503 (+1.9 %) |
| Point read of a number | 12,839 → 12,942 (+0.8 %) | 12,714 → 12,991 (+2.2 %) |
| Point read of an absent number | 8,937 → 8,936 (0.0 %) | 9,074 → 9,115 (+0.4 %) |
| Range of 1,000 records | 2,591,075 → 2,514,015 (−3.0 %) | 2,598,347 → 2,586,130 (−0.5 %) |
| Scan of a value index | 211.2 → 214.8 million (+1.7 %) | 229.7 → 222.2 million (−3.3 %) |

| Commit to the same store | Calling thread | All threads of the program | Allocated |
|---|---:|---:|---:|
| 1 record | 67.05 → 58.19 million (−13.2 %) | 75.01 → 59.51 million (−20.7 %) | 4,386,605 → 3,981,868 |
| 200 records | 1,158.7 → 1,123.9 million (−3.0 %) | 1,162.4 → 1,128.8 million (−2.9 %) | 105,118,838 → 89,400,140 |

Three costs of reads were found by this count and removed; they are
[listed with the index leaves](HOT_LEAF_SECTIONS.md#what-was-removed). A commit takes fewer instructions than on main here, with
the checksums of M1 in it, counted after 3,000 commits of one record and 400 of 200 records in the same process. The
callgrind count above had +2.9 % for one record, against an older main and after fewer commits; which of the two makes
the difference was not examined.

### Allocated bytes per operation

Bytes that the calling thread allocates for one operation, counted on 2026-12-29 by the kits of the parts, and the test
that holds each. Leaves are those of the kit `hot-leaf`, `NUMBERS`; histories are `ALTERNATING` of the kit `node-history`;
the change log has blocks of 1,024 records.

| Operation | Main | Joined | Held by |
|---|---:|---:|---|
| Lookup of a key in a loaded index leaf, there or absent; first of the next changes | 0 | 0 | `HOTLeafLookupAllocationTest`, `HOTLeafCodecAllocationTest` |
| Loading an index leaf from its bytes: numbers, random texts | 2,320, 2,320 | 1,400, 1,560 | `HOTLeafCodecAllocationTest` |
| Writing an index leaf, all entries or one changed | 0 | 0 | `HOTLeafCodecAllocationTest` |
| Rebuilding an index leaf from three fragments | 21,648 | 6,624 | `HOTCarryForwardAllocationBudgetTest`: nothing for each entry |
| Finding the entries that a commit carries forward | one array for each entry | one array for a leaf | `HOTCarryForwardAllocationBudgetTest` |
| Point read of a value index, last revision | 4,256 | 4,255 | the lane `topTierAllocationBudgetTest` |
| Decoding a parent page of 1,024 references with two older fragments each | 217,560 | 184,792 | `ReferenceBlockWriteAllocationBudgetTest`: 24 bytes for each entry |
| Writing the references of a parent page | 0 | 0 | `ReferenceBlockWriteAllocationBudgetTest` |
| Lookup of a node history | 176 | 136 | `NodeHistoryLookupAllocationBudgetTest`, `NodeHistoryReadAllocationBudgetTest`: the record and its array |
| Loading and writing a page of node histories | 913, 1,182 | 729, 966 | the kit `node-history` counts it |
| Lookup of the flags of a record, there or absent, in the change log | 232, 32 | 32, 0 | `ChangeLogLookupAllocationBudgetTest` |
| Writing and reading a slab of 200 records | 46,672, 87,480 | 15,064, 66,808 | the kit `change-log` counts it |
| Sum over a segment of 1,024 numbers of a projection | 72 | 24 | `ProjectionIntegerFormsAllocationTest`: 0 for a lane and a column |
| Aggregate at one point of SH1: extrema, sums, last revision | 5,345, 9,466 | 1,208, 3,145 | `TemporalAggregatePointWorkBudgetTest` |
| Reading the settings of a resource | 16,411 | 11,272 | `ResourceSettingsReadAllocationBudgetTest` |

Whole commits are in the table above; `HOTCommitAllocationBudgetTest` holds their fixed parts.

## What costs more than on main

The lists of single operations are in the documents of the parts:
[change log](CHANGE_LOG_ENCODING.md#what-costs-more-than-before),
[projections](PROJECTION_INTEGER_FORMS.md#what-costs-more-than-before),
[aggregates](TEMPORAL_AGGREGATE_BYTES.md#work-compared-with-main),
[node history](NODE_HISTORY_LAYOUT_STUDY.md#cost-against-main),
[index leaves](HOT_LEAF_SECTIONS.md#what-costs-more-than-on-main). The joined format has these on whole
operations:

| Operation | Main | Joined | Remark |
|---|---:|---:|---|
| Point read of a text, first revision, instructions | 13,768 | 14,640 (+6.3 %) | Part 6: keys lie in packed sections. Counted with processor counters, as the next four rows ([table](#counted-again-with-the-counters-of-a-processor)) |
| The same, last revision | 14,228 | 14,503 (+1.9 %) | as above |
| Point read of a number, first and last revision, instructions | 12,839, 12,714 | 12,942, 12,991 (+0.8 %, +2.2 %) | Part 6 |
| Scan of a value index, first revision, instructions | 211.2 million | 214.8 million (+1.7 %) | Part 6. The last revision needs 3.3 % fewer |
| Grouping over a projection, first revision, instructions | 15.09 million | 15.17 million (+0.5 %) | Callgrind. The last revision needs 0.4 % fewer |
| Commit of one record, instructions; the same after 700 commits | 34.93, 31.43 million | 35.94, 33.11 million (+2.9 %, +5.3 %) | Callgrind: M1, about two million for the hash of 300 older pages. With processor counters and after 3,000 commits it takes 13.2 % fewer than main ([table](#counted-again-with-the-counters-of-a-processor)) |
| Commit of 5,000 records, instructions | 8,545 million | 8,589 million (+0.5 %) | Part 6 writes the sections of about 1,000 leaves; M1 hashes the pages it reads |
| Extrema of all groups, empty cache, last revision, bytes read | 13,437,719 | 15,065,260 (+12.1 %) | Part 4: fuller leaves. 18 % fewer read calls, 62 % fewer bytes allocated |
| Parents of index leaves, all of the orders, bytes | 956,464 | 1,050,341 (+9.8 %) | M1: 8 bytes for each reference. Without it they take less than on main |
| Publication of one record, 1,500 rows, commits 201 to 400, bytes | 15,402 | 23,053 | [below](#small-aggregate-trees). The commit before it stores 97,017 → 74,975 with its publication |
| The same in the change-log kit's store of 2,000 records, bytes stored | 1,877 | 16,945 | [below](#small-aggregate-trees) |
| The same, bytes read | 29,468 | 62,519 | The leaf that is stored again is read whole |
| Leaves of the path and name index, commit of one record, bytes | 148,916 | 148,940 | 3 bytes for each leaf |

The operations of the change log alone, instructions counted again against the new main with its own kit: the flags of a
record looked up and found +3.7 % (5,034 → 5,219), not found +13.1 % (2,046 → 2,315), changed +7.7 % (16,319 → 17,574), inserted
and removed +40 % (27,786 → 39,027), and one row changed that lies outside part 0 of its block 16,454 → 80,949. No block of the
four stores has such rows. Reading a slab of 200 records needs 61 to 74 % fewer, writing one with an outlier 68 % fewer.

The same steps with the counters of a processor, on 2026-12-30 against main `d2b4de4c8`, 20,000 records, instructions of
the calling thread: the flags of a record found −46.7 % (3,996 → 2,130), not found −20.6 % (1,725 → 1,370), changed
+17.7 % (13,094 → 15,417), inserted and removed +60.5 % (21,671 → 34,791); 20 and 200 records of a block changed
−78.7 % and −85.1 %. Rows outside part 0: found +13.3 % (3,946 → 4,469), one changed 13,186 → 70,782, inserted and
removed 21,367 → 211,632, 20 changed −21.7 %. Writing a slab of 1 and of 200 records −15.5 % and −35.2 %, reading
them −11.7 % and −46.6 %. One changed or inserted record with flags thus costs 2,300 to 13,000 instructions more, in
a commit of 58 million.

Nothing on this list allocates more than on main. Two rare operations of the change log do, counted again with the same
result: a slab of 200 inserts with one value far from all others (24,000 → 41,936 bytes) and the insert and removal of a flag row
outside part 0 (6,863 → 8,822 bytes); the [list of the part](CHANGE_LOG_ENCODING.md#what-remains) has both. Three other things
did, and are repaired:

| Operation | Main | Before | Now | Cause |
|---|---:|---:|---:|---|
| Reading the settings of a resource, bytes allocated | 16,411 | 23,936 | 11,272 | The file was parsed twice, once to look for another format version |
| Point read behind an empty cache (node-history kit, `ALTERNATING`), bytes allocated | 147,102 | 164,726 | 128,686 | the same |
| Decoding a parent page of 1,024 references with two older fragments each, bytes allocated | 217,560 | 250,328 | 184,792 | The checksum in each entry (M1); it now stands in the page that follows the fragment, and an entry holds a revision and a key |

### Small aggregate trees

A leaf of an index is stored again as a whole when its last whole image leaves the versioning window. In a small
aggregate tree the leaf that every publication touches also holds data that did not change. Narrow parts let such a
leaf hold more of it, so alone part 4 stored 13,050 → 22,212 bytes per publication at 1,500 rows and
373 → 444 kB for 24 commits at 20,000 rows. The numbers of this section are counted against main before #1692. Since then
main stores less for a small publication, so the difference is larger: 1,877 → 16,945 bytes in the change-log kit's store.

Parts 1 and 6 settle the second case: those 24 commits now store 46 kB. They do not fully settle the first. Mean
bytes per publication of one record, by hundreds of commits:

| Rows | Format | 1 to 100 | 101 to 200 | 201 to 300 | 301 to 400 | 401 to 500 | 501 to 600 | 601 to 1,600 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|
| 1,500 | main | 14,282 | 18,104 | 16,104 | 17,202 | 18,167 | 18,974 | 29,135 |
| | joined | **18,128** | 17,286 | **24,466** | **20,954** | 16,735 | 12,204 | 18,946 |
| | joined, leaves of at most 33,024 bytes | 9,378 | 13,836 | 14,856 | 17,513 | 14,314 | 10,715 | 12,381 |
| | joined, leaves of at most 16,512 bytes | 3,512 | 10,581 | 10,588 | 11,803 | 8,879 | 7,586 | 8,476 |
| 3,000 | main | 17,266 | 17,213 | 15,966 | 15,877 | 20,833 | 34,870 | 30,784 |
| | joined | 14,633 | **21,552** | **22,500** | **19,051** | 19,042 | 11,288 | 17,557 |
| | joined, leaves of at most 33,024 bytes | 3,944 | 11,471 | 15,397 | 16,195 | 15,992 | 12,178 | 13,484 |
| | joined, leaves of at most 16,512 bytes | 3,806 | 9,181 | 10,076 | 9,933 | 8,158 | 8,677 | 7,556 |

So a tree of 1,500 to 3,000 rows stores up to 1.5 × of main's bytes in some of its first 500 commits and about
two thirds afterwards. In the order log used here the commit of the record itself stores 76,000 bytes, 19,000 fewer
than on main, which covers the difference. Where the commit is small it does not: in the change-log kit's store of
2,000 records, after twelve commits of 200 records, commit and publication of one record store 13,053 → 23,075 bytes,
and a publication after a change that touches no aggregated value 1,456 → 16,678. A real store passes through this
range once while it grows, but one that stays small and changes rarely stays in it. The publication runs after the
commit has returned.

**A limit on the leaves of the aggregate tree removes it, and it is built in** (FMT-604): a leaf splits before its
slots take more than 10,320 bytes, five full chunks of a part (the first limit was 4,128 bytes, two chunks; the
count that moved it is at the end of this section). It is one line in the constructor of
`TemporalAggregateStorage`, the rule the change log already has, and a rule of the writer: no byte of any page gets
another meaning, a reader accepts every split, and it can also change after the format is frozen. Counted on 2026-12-30
on the final reader, for the publication of one changed record, instructions of all threads of the program:

| Publication of one record | Main | No limit | 4,128 | 8,256 |
|---|---:|---:|---:|---:|
| 1,500 rows, instructions | 3,932,852 | 5,513,405 | 4,263,517 | 4,411,636 |
| 1,500 rows, bytes stored | 15,402 | 22,978 | 6,117 | 6,328 |
| 20,000 rows, instructions | 6,872,315 | 11,153,532 | 6,771,672 | 8,437,284 |
| 20,000 rows, bytes stored | 35,194 | 25,802 | 11,050 | 12,182 |

Without a limit a publication takes 40 % and 62 % more instructions than main, because one small part rewrites a leaf
of up to 63,000 bytes. With 4,128 bytes it stores a third of main's bytes. At 1,500 rows its instructions stay at the
upper end of main's runs (3.93, 3.95 and 4.25 million): a smaller leaf is copied and filled in less work, but it
splits more often, and every split checks the changed parent against the outer leaves of its children, which the
index writer reads for it. That check guards every index against a malformed tree and is the same on main, so
8,256 and 4,128 bytes are level there and neither gets below main. A limit that holds only where publications write,
with older leaves filled up afterwards, would need a step of the writer that joins a closed leaf with its neighbour;
the writer has none, and the stored form would allow one later.

**What a small limit costs a query of all groups.** Such a query reads every leaf: with two chunks Supply History 1 Q8 read
262 pages cold where main read 47 on that day. The reader of the row form goes over the leaves in the order of their places and
fetches neighbours with one request (FMT-605). With that and with five chunks no query reads more pages cold than on main
([ROW_FORM_COUNTS.md](ROW_FORM_COUNTS.md#cold-reads)).

With two chunks the tree has 3.7 times as many leaves as without a limit, and is deeper. Instructions per read, the same
store without a limit and with 4,128 bytes, against main:

| Read | Main | No limit | 4,128 |
|---|---:|---:|---:|
| One part per group, extrema, point | 6,428 | 6,175 | 6,367 |
| SH1, extrema, first revision, point | 6,917 | 7,070 | 7,290 |
| Many deltas, sums, point | 30,376 | 30,359 | 29,564 |
| One part per group, sums, all groups | 6,728,946 | 7,023,455 | 6,645,801 |
| One part per group, sums, point | 4,466 | 4,112 | 4,374 |
| Many deltas, sums, all groups | 215,303 | 195,028 | 209,704 |
| Time of day, sums, point | 78,012 | 46,749 | 51,333 |
| SH1, sums, point | 9,431 | 5,519 | 6,458 |

One run each; two runs of the same code differ by up to 5 %. One read is above main with and without the limit, the
extrema of SH1 at the first revision. SH1 t100k grows by 0.1 % with the limit, the store of one part per group by 1.9 %.

**The limit is five chunks since 2026-12-31.** The counts above ran 200 publications after 600. Over a longer history
two chunks do not hold: the keys of a tree grow with the commits, a leaf that has split is seldom filled again, and
after 10,000 publications the two trees of a store of 1,500 records hold 19,127 and 19,968 leaves of 1.7 and 1.2
slots under roots of height 10 and 13, where main holds 3,815 and 1,258 leaves under roots of height 9 and 8. One
publication then reads 11 to 13 different leaves where main reads 7, and more nodes above them. Counted for one
publication of one changed record, with the checks of
[FMT-311](../spec/FMT-disk-format.md#fmt-311--what-a-hot-insert-checks-before-its-pages-enter-the-transaction-log),
after 200, 800, 2,000 and 10,000 publications (mean of 100 each; instructions of the publishing thread, read calls of
that thread, growth of the store for one commit and its publication between 2,000 and 10,000):

| Limit | Instructions against main | Read calls against main | Store growth |
|---|---|---|---:|
| main, no limit | 4.51, 3.16, 2.91, 2.69 million | 61.7, 78.5, 80.4, 81.4 | 116,457 |
| 2 chunks | −14.1 %, −5.6 %, +5.0 %, +3.6 % | +3.1 %, −10.3 %, +3.2 %, −0.5 % | 88,146 |
| 4 chunks | −4.8 %, −8.3 %, −9.7 %, −2.5 % | +4.1 %, −17.3 %, −13.3 %, −1.6 % | 89,194 |
| **5 chunks** | −12.8 %, −1.6 %, −10.9 %, −15.0 % | −4.5 %, −17.6 %, −17.7 %, −13.5 % | 89,194 |
| 6 chunks | −2.5 %, −1.9 %, −6.4 %, −13.8 % | +1.6 %, −20.1 %, −15.5 %, −9.5 % | 90,243 |
| 8 chunks | +3.8 %, −13.0 %, −4.1 %, −10.5 % | −0.2 %, −24.1 %, −18.5 %, −12.0 % | 90,243 |
| 16 chunks | +15.0 %, +33.1 %, +13.9 %, +22.5 % | −5.8 %, −22.8 %, −20.6 %, −16.2 % | 95,486 |
| no limit | +23.2 %, +30.7 %, +19.5 %, +37.0 % | −14.6 %, −30.7 %, −27.6 %, −21.7 % | 99,680 |

A larger leaf costs instructions, because it is copied and written as a whole, and a smaller one costs reads. Five
chunks is the smallest limit with instructions at or below main at all four marks and read calls at or below main at
the first; four chunks make 4.1 % more read calls after 200 publications. A second count of main gave 4.33, 3.12, 2.93
and 2.73 million instructions. With five chunks the two trees hold 5,762 and 3,952 leaves of 5.5 and 6.1 slots after 10,000 publications, under
roots of height 9 and 10. SH1 Q6 warm, the one query
that was said to cost more because of the small leaves, takes 11.93 to 12.00 million instructions with two chunks and
11.94 to 12.12 million on main (five processes each, 150 runs to warm up, 300 counted). The reads of the table above
were counted with two chunks and are timed again with five.

### Nodes that change together

Main's compression finds common ends of revision lists; the node-history page of part 5 stores one list for all nodes
that share the whole of it. Nodes that joined at different times and then change in the same commits share only the
end. The kit's store `SHARED`, 20,000 nodes, is made of such nodes, and a price list whose articles are added one by one
and whose prices change in the same, irregular commits has the shape too. No measured data set has it.

A list can therefore join a common list of its page now and say only what differs
([FMT-244](../spec/FMT-disk-format.md#fmt-244--joined-lists-of-a-node-history-page)):

Counted before M1, against main before #1692:

| Bytes | Main | Joined format without it | With it |
|---|---:|---:|---:|
| `SHARED`, commit of one change | 5,214 | 7,091 | 3,066 |
| `SHARED`, commit of 200 changes | 17,215 | 42,012 | 10,191 |
| Price list, a tenth of 1,000 commits common, node history | 1,167,696 | 1,307,200 | 675,289 |
| the same, all pages | 7,811,660 | 7,670,475 | 7,037,500 |
| Price list, half of the commits common, node history | 4,735,473 | 9,123,938 | 1,545,041 |
| the same, all pages | 11,814,732 | 15,988,098 | 8,406,631 |
| SH1 25k, all pages | 120,211,887 | 61,226,058 | 61,226,058 |

It adds no byte to a store without such nodes. A lookup of a long list there takes 1,563
instructions without it and 1,567 to 1,631 with it, against 1,737 to 1,770 on main. The writer looks at five lists of a page that has four or more long ones, 4 to 5 % of the instructions that write that
page; in whole commits the difference is smaller than that between two counts of the same code. Where nodes do change together,
a commit of 200 changes takes the processor time of main.

A lookup of such a node took 7,340 to 7,521 instructions at first, against 4,373 on main. It is
[repaired](NODE_HISTORY_LAYOUT_STUDY.md#the-lookup-was-repaired) without a change of the stored bytes: a loaded page
keeps its common lists decoded, within its size in the cache. Now it takes 2,106 to 2,245 instructions, against 4,463 to 4,509 on main in
the same count.

**Accepted** by the maintainer on 2026-12-26, if a lookup is no slower than on main. Without it the numbers of the middle column hold.
What it brings and costs is in [the study](NODE_HISTORY_LAYOUT_STUDY.md#joined-lists).

## Counting and timing it

```
bundles/sirix-benchmarks/scripts/format-integration-timing.sh <directory> [stage...]
```

It builds main and this branch once and runs the kits of the parts on these two builds: `build`, `count`, `warm`,
`cold`, `write`, or a phase and a kit such as `write-hot-leaf`. Its header lists the stages, how long each took,
and the variables. Start with `count`, which needs no quiet machine.

The timed processes of the change-log kit touch their heap before the first operation (`-XX:+AlwaysPreTouch`, both
builds). Without it a read that allocates into heap memory which no collection has freed yet takes one page fault
for every 4 KB it allocates and a third more time, until the first large young collection of the process, and where
that collection falls among the measured reads differs from build to build.

The checksums of [FMT-249](../spec/FMT-disk-format.md#fmt-249--which-references-carry-a-checksum) have a stage of
their own, `checksums`. Its arms are the commit that added them and its parent, so nothing else differs: the commits
behind it change the same reads. It decides whether they stay, and does not run unless it is named:

```
bundles/sirix-benchmarks/scripts/format-integration-timing.sh <directory> checksums
```

## Proof that nothing is lost

`io.sirix.durability` writes random histories and compares them with a model that lives outside the store. A step inserts,
updates (values up to 70,000 characters), deletes, moves, commits nothing, rolls back, reverts or truncates. After every commit
the store is opened with empty caches and *every* revision is read back whole: by the cursor, by key, and through each declared
index (name, path, three value indexes, valid time, projection, change log, aggregates, vectors), with the node histories and
the path summary. The first difference stops the run and prints its seed. `StoredHistoryPowerLossTest` cuts the power at every
write and sync of a commit, with the write in flight lost, applied and torn, for the resource and its derived resource; after
recovery it checks every revision, does one more step and checks again.

| Run | Seeds | Histories | Revisions checked last | Time |
|---|---|---:|---:|---:|
| JSON, default suite | 1 | 16 | 10 each | 17 s |
| JSON, long | 100 to 102, 200 to 202, 300 to 302 | 144 | up to 13 each | 105 s, 3 processes |
| JSON, 500 records | 1000 | 16 | 6 each | 79 s |
| XML, default suite | 1 | 16 | 10 each | 10 s |
| XML, long | 100 to 103, 200 to 203, 300 to 303 | 192 | about 10 each | 68 s, 3 processes |
| Power loss, default suite | 1 | 4 | 136 stores after a crash | 18 s |
| Power loss, long | 11, 21, 31 | 12 | 2,006 stores after a crash | 120 s, 3 processes |

Every run covers the four versioning types; the first five also cover the restore windows 1, 2, 3 and 8. All pass.

After the last change of what a commit writes (the ordered search of the entries that are carried forward), all of it ran again
on 2026-12-29 and passed: the default suites, JSON seeds 100, 200, 300 and 1000, seed 2000 with 300 records and 15 revisions,
XML seeds 1798525748, 1798525892 and 1798526030, power loss seeds 11, 21 and 31. That is 400 histories with every revision read
back after every commit, 16 more with 2,434 stores after a crash, 25 minutes beside other work.

The way a leaf is rebuilt from its fragments changed after that, so a third run followed on the same day, with the same JSON and
power loss seeds and the XML seeds 1798533145, 1798533250 and 1798533359: 368 histories and 12 with 2,299 stores after a crash,
17 minutes, all pass.

A fourth run followed the merge of main's #1727, with new seeds: JSON 4000 (300 records, 15 revisions), 5000 (500 records), 600,
700 and 800, XML 1798537439, 1798537552 and 1798537684, power loss 41, 51 and 61. Again 368 histories, and 12 with 2,368 stores
after a crash, 17 minutes, all pass.

A fifth run followed the last change of the code that puts node histories into a page under modification, with new seeds again:
JSON 6000 (300 records, 15 revisions), 7000 (500 records), 900, 910 and 920, XML 1798547073, 1798547176 and 1798547285, power
loss 71, 81 and 91. 368 histories, and 12 with 2,372 stores after a crash, 13 minutes, all pass.

A sixth run followed the last change of the code that reads a record (a branch that could never run went), with new seeds: JSON
6100 (300 records, 15 revisions), 7100 (500 records), 1010, 1020 and 1030, XML 1798555478, 1798555567 and 1798555672, power loss
101, 111 and 121. 368 histories, and 12 with 2,332 stores after a crash, 13 minutes beside the test suites, all pass.

A seventh run followed the move of the checksums of older fragments into the pages (2026-12-29), for its first and its last code: JSON 100, 200,
300, 400, 500 and 600, XML 100, 200, 400 and 500, power loss 100 to 700 for JSON and XML. That is 608 histories and 224 with 52,288 stores
after a crash; [every answer was right](FRAGMENT_CHECKSUMS.md#proof-that-nothing-is-lost). The same document lists 7,830 damaged and
replaced fragments, all refused.

`ExactOrRefusedTest` adds 51 values that only look like a time or are odd doubles: each is stored exactly or not in the narrow
form. `FormatDamageFuzz` damaged 1,700 places (seeds 11, 99, and 77 on a store with `FULL`): 1,053 were refused or declined, 647
changed no answer, none gave a wrong one. The commands are in [VERIFICATION.md](VERIFICATION.md).

## The flag of a repeated member name

[FMT-506](../spec/FMT-disk-format.md#fmt-506--the-flag-of-a-repeated-member-name) came after the seven parts, from the branch
`claude/sirixdb-1-0-faults-ssyveq`. It changes one bit.

**Which bytes change.** In a record of the path summary (record kind 16), the byte with the kind of the path node, in front of
the reference count. Its bit 7 was always 0. It is 1 for the class of a member name that an object has twice, so the byte is
`b4` and not `34`. No length changes, no other record, no page. A store without repeated names has the bytes that it had.

**The exact place.** `NodeKind.PATH` in
[NodeKind.java](../bundles/sirix-core/src/main/java/io/sirix/node/NodeKind.java): `serialize` writes the byte with
`sink.writeByte(node.getPathKind().getId())`, and `deserialize` reads it as the first byte behind the name keys. On the
storage base and on the integration branch these are the same two lines; the work of the storage base on the path summary
lies behind them (count, level, statistics). If both sides changed the record, take the other side and then these two
changes:

- `serialize`: `id | (isNameRepeated ? NodeKind.REPEATED_NAME_FLAG : 0)`;
- `deserialize`: the kind is `byte & ~REPEATED_NAME_FLAG`, and with the flag `PathNode.setNameRepeated()`, which refuses any
  kind but 52.

`RepeatedNameFlagConformanceTest` has the two images and fails if one of them is lost.

**What the integration branch has to take over.** A flag that is missing is a wrong answer without an error, so every way
that writes a member has to report it ([TXN-915](../spec/TXN-transactions-durability.md#txn-915--who-sets-the-flag-of-a-repeated-name)):

| Where | What |
|---|---|
| `JsonNodeTrxImpl` | `noteMemberAdded` behind each link of a named record: six inserts, `setObjectKeyName`, both moves; `memberRemoved` in `remove`, in `setObjectKeyName` and in the moves; `forgetMembers` at the end of `importRevision` |
| `PathSummaryWriter` | `remapStructuralSubtree` hands the flag of the old class to the new one |
| `BulkJsonTreeAssembler` | `resolveFieldPcr` calls `memberOfNewObject` on both of its ways, also with a remembered class |
| `FusedSliceAndScan`, `ParallelBulkJsonImporter` | `repeatedSteps` of a chunk, which the coordinator turns into flags; one step for two spellings of one name |
| `JsonReplayPaths` | the copy of a history takes the flag and compares it |
| a new way to import, such as `JsonImportedTree` of the integration branch | either `memberAdded` for each member or the same test as `BulkJsonTreeAssembler` |
| the corpus | the member `json-values` and the form `path-node:repeated-name` of `StoredForms`; write the fixture archives again |

`RepeatedNameFlagPropertyTest` runs all of these ways and compares the flags with a walk over the document. It is the test to
run after the merge; a new way of import belongs into its `Route`.

## Found on main as well

The random histories of `io.sirix.durability` found four faults that main `1162284379` has in the same way. Main
has since repaired one, and the storage base the other three, each with a postmortem; the table says what happened before.

One more fault of main loses nothing and is repaired here: the recovery of an interrupted commit cut the uncommitted
end of the data file before it read the newest revision root, so it changed a store that this version then refused
([postmortem](postmortems/2026-12-29-recovery-cut-before-the-root-was-read.md)).

A second one gave a wrong answer in the process that truncated, and is repaired here too: `truncateTo` left the names of
the removed revisions in memory, and the commit that took a freed revision number was answered with them
([postmortem](postmortems/names-cache-after-truncate.md)). The test over reverts and truncations of pull request 1673 had
cleared every cache to get past it.

| Fault | Smallest example | What happened | Cause | Repair |
|---|---|---|---|---|
| **Half a surrogate pair is stored as `?`** (JSON) | `setStringValue("\uD800")`, commit, read | The commit succeeds and the text reads back as `?`. The same holds for inserted strings, for record names and for names in loaded JSON, so two different names can become one. XML refuses such a text. | The text is encoded with `getBytes(UTF_8)`, which replaces what it cannot encode. | Such a text or name is refused ([postmortem](postmortems/half-surrogate-pair.md)). |
| **Two siblings get the same Dewey ID** (JSON and XML, `useDeweyIDs(true)`) | An array with one number; insert at positions 0, 0, 1, 2; remove the item at 1; insert at 1 | The commit succeeds. Items 0 and 1 both have the ID `1.17.5`, so an order by Dewey ID is wrong. A later insert between them fails. | `SirixDeweyID.newBetween("1.17.5", "1.17.8.17")` returns `1.17.5`: the middle of 5 and 8 is 6, and making it odd subtracts 1. It has to add 1 when the left number is odd and the right one is 3 higher. | On main already; `SirixDeweyIDSiblingOrderPropertyTest`. |
| **A compressed XML text of about 1,550 bytes or more cannot be read** (`useTextCompression(true)`, off by default) | Insert a text of 1,600 random letters, commit, read with empty caches | The commit succeeds. Every read fails with `incorrect header check`; the plain text is still in the file. The same holds for comments and processing instructions. | `NodeKind.serialize` writes the mark "compressed" and then calls `getRawValue()`, which returns the plain bytes. | [Postmortem](postmortems/compressed-text.md). |
| **An XML move fails after a commit** (`useDeweyIDs(true)`) | Two elements, the second with an attribute or a text; commit; move the second to the front with the same writer | `NullPointerException`; nothing is stored. A new writer can do it. | `XmlDeweyIDManager` keeps the storage writer of the first transaction. | [Postmortem](postmortems/deweyids-after-move.md). |

The XML histories draw Dewey IDs and text compression by their seed; Dewey IDs must ascend in document order in every
revision. The histories draw no half surrogate pairs, because the store refuses them.

## Left for a pull request

* Pull request 1673 (history after a revert) is part of this branch: its last pushed state `7e63d3ada`, the three
  repairs made after it (`dcbc62e10`: a history read ends at the revision that created the node, `jn:last-existing` asks
  the newest revision first), and the repairs of the two findings its review had left open (`459a340d3`: the all-time
  axis of the query functions starts at the creating revision; a prepared reader keeps the histories that need no pruned
  revision). Two repairs of cost that its review had made later are here as well: a history read asks the session, not
  the settings, whether the resource stores node histories, so that `sdb:item-history` of an XML resource created with
  `storeNodeHistory(true)` opens no reader for each revert; and a walk over the reverts keeps those it knows when its
  bound grows ([VER-208](../spec/VER-versioning-bitemporal.md)). VER-104, VER-207 and TXN-406 are still `proposed`.
* `jn:load` tests of the query module fail when `io.sirix.query.function.jn.diff.DiffTest` runs before them in the
  same process, on main too.
* The fail-before evidence of parts 1 and 5 cannot be recorded by the script on this branch. The script puts every test
  that the change touches on main, and the tests of the other parts do not compile there, so it reports `no-result`
  ([CONV-308](../spec/CONV-conventions.md#conv-308--mechanical-fail-before-proof)). For such a change CONV-308 asks
  for the failing runs in prose, which is the table below. The 4 entries of part 1 are on main in
  `.github/evidence/hot-unchanged-pages.json`, and the check does not ask for them again. The manifest of part 5 (13
  entries, recorded on `0eadfd1f5` of pull request 1673) is not part of this branch: the check of
  [CONV-307](../spec/CONV-conventions.md#conv-307--evidence-manifest-and-its-freshness-check) would call each entry
  stale, because 692 files differ from that commit.
  The runs were made by hand instead, with the result of the parts' own entries in every class. "Main" is
  `0f01d501e` with only these 11 classes and the test classes they use; for the HOT classes both are taken from the
  last commit of part 1, because here their helpers name classes of part 2:

  | Test class | Failed here | Failed on main |
  |---|---:|---:|
  | `HOTUnchangedPageCommitTest` | 0 of 28 | 28 of 28 |
  | `HOTUnchangedPageEdgeCaseTest` | 0 of 327 | 234 of 327 |
  | `HOTUnchangedPagePropertyTest` | 0 of 1 | 1 of 1 |
  | `HOTStoredNodeSpliceTest` | 0 of 88 | 42 of 88 |
  | `NodeHistoryAfterRevertTest` | 0 of 2 | 2 of 2 |
  | `NodeHistoryAcrossRevertsConformanceTest` | 0 of 31 | 30 of 31 |
  | `TemporalAxesAcrossRevertsConformanceTest` | 0 of 10 | 9 of 10 |
  | `HistoryCopyLastRevertConformanceTest` | 0 of 6 | 5 of 6 |
  | `NodeHistoryAcrossRevertsPropertyTest` | 0 of 1 | 1 of 1 |
  | `HistoryAfterRevertQueryTest` (1 skipped) | 0 of 8 | 5 of 8 |
  | `TemporalNavigationTest` | 0 of 828 | 39 of 828 |

  The tests that the repairs of 2026-12-29 added failed before their repairs too: `RevertLineageTest` (asked twice
  instead of once), `NodeHistoryReadWorkBudgetTest` (opened the revisions 1 to 9 instead of 8 and 9),
  `NodeHistoryAcrossRevertsConformanceTest` (0 bytes bound instead of 20) and `NamesReissuedRevisionTest` (expected
  `second`, was empty). Parts that go to main one by one can prove their entries with the script.
* An error of main, found by the write stage, which another branch repairs: **a commit fails when batches of records are
  inserted again and again at the front of an array with a projection**, with `projection structural-order spread
  exceeded 8 descents`. Each batch is spread evenly over the gap before the first label and leaves the next one only
  the part of that gap before its own first label; the rebalancing moves at most 512 siblings on a side. On the kit's
  store of 20,000 records 30 commits of 200 changes succeed and 35 do not, on main and here alike; with 10,000 records
  the 65th commit failed. 2,500 commits of one record succeed. `ProjectionStructuralOrderDirectory` is the same file on both. The
  kit therefore times commits of 200 records with 25 commits per process.
