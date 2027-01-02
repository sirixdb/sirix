# Bug: an import stores path records and open pages again at every flush

- Fix / issue: [TXN-314](../../spec/TXN-transactions-durability.md#txn-314--what-a-flush-writes-before-the-commit)
- Symptom: a store written by an import with asynchronous flushes is a third to two fifths larger
  than what its revision needs. The surplus is read by nobody: no reference of any revision names
  it. Beside it, every path record of the committed revision lies on an overflow page of its own,
  so that a cold read of the path summary reads one page per path.
- Trigger: `KEEP_OPEN_ASYNC_FLUSH` (the import mode of the query store) and enough flushes: 4,000
  objects of 100 fields show it. The overflow half needs no flush: 1,000 records changed 60 times in
  one plain transaction leave 974 records of the document on overflow pages.
- Root cause: two causes add up.
  1. The heap of a record page only grows at its end. A record that is written again leaves its
     former bytes behind, and the page counts them as occupied. A page whose records change again and
     again reaches 256 KiB with a few KiB of live records. From then on it stores every changed
     record on an overflow page, at every flush, until the transaction ends, and the commit keeps
     them there. A flush changes the reference count of every path the epoch met.
  2. A flush writes every record page of the log, also the pages the next records go to. The page is
     read from the frozen half, copied, changed and written again at the next flush: the pages of the
     path summary and of the names, the page of the root array, the last page of the document and
     the last page of the record revisions.
- Why tests missed it: the tests of the flush compare what a revision holds. No test counted what the
  file holds beside it, and the budget of the import bounds visits of the log, not bytes.
- Regression test: `FlushWrittenPagesTest` (the pages an import leaves in the file, JSON and XML,
  every versioning type) and `RecordPageHeapReuseTest` (records written again and again against a
  model). The 13 of them that state the requirement fail on main at `b04b516` and pass with
  the repair; the other two guard faults found in the repair:
  `./gradlew :sirix-core:test --tests '*FlushWrittenPagesTest' --tests '*RecordPageHeapReuseTest'`.
- Lesson: count what a file holds that no revision reaches, and do not count bytes a page no longer
  needs when it decides what fits; see [LESSONS.md](../LESSONS.md).

## A fault of the repair, found before it was published

A first form of the repair also removed garbage where a record is copied into the page for a change.
`setStringValue` prepares its record, then the ancestors whose hashes change, and goes on with the
node it holds. When the copy of an ancestor moved the records, that node read other bytes: its
parent key came back as -1, and an index could have taken the wrong value. 3,000 random histories and
17,725 crash states had passed, because the move needs the largest frame to be full at that very
call. It was found by a build in which every such call moves the records, under the existing tests of
the transactions. `aNodeTheWriterHoldsKeepsItsValuesWhileOthersAreCopiedIntoAFullPage` in
`RecordPageHeapReuseTest` fails on that form. Garbage is now removed only while a flush or the commit
places the records of a page.

`OverflowSlotSidecarVersioningTest` filled a page with replaced records to push a record out of line,
which TXN-314 no longer allows. It now fills the page with live records and passes on main and with
the repair.

The core suite in one process with the heap the build sets by default ends in
`HOTFormalVerificationTest#scaleAscending200K` without page frames on a machine of 16 GB, on main as
well: 12 GB of heap leave 512 MB for the frames. With `-PtestHeapMin=1g -PtestHeapMax=4g` and the
lanes of the CI it runs to its end.

## Counts on main

`StoredPageCensus` (test sources of the core) decodes every frame of a data file and marks the pages
the stored revision roots reach. A page is *dead* when no revision reaches it.

4,000 rows of 100 fields, one commit, 78 flushes, sliding snapshot. 100 path records come to an
overflow page at each of the last 43 flushes.

| Pages without a reader | JSON | XML |
|---|---|---|
| overflow pages of path records | 4,327 / 241,960 B | 3,698 / 207,088 B |
| path summary leaves | 34 / 100,992 B | 34 / 66,360 B |
| name leaves | 78 / 76,496 B | 71 / 72,608 B |
| leaves of the record revisions | 78 / 17,472 B | none (an XML resource keeps no such list) |
| document leaves | 230 / 697 KB | 213 / 577 KB |
| share of the file | 37.3 % | 23.5 % |
| path records of the revision out of line | 100 of 100 | 101 of 101 |

The four versioning types differ by 0.1 percentage points: one transaction writes one image chain.

| Route | JSON | XML |
|---|---|---|
| import, asynchronous flush, from the shredder or call by call | 37.3 % | 23.5 % |
| parallel bulk import | 0.2 % (one document page) | none |
| import with auto-commit, blocking or asynchronous | 0 | 0 |
| plain transaction, from the shredder or call by call | 0 | 0 |
| plain transaction with storage epochs | 0 in the store; 100 of 100 path records out of line | |

The REST service opens its transactions plain or with auto-commit; it was not run for this table.

| Import, 131,072 nodes to a flush | dead overflow pages | dead leaves (path, name, revisions, document) | dead / all |
|---|---|---|---|
| GitHub events, 60,000 | 804,946 / 39.4 MB | 0.4 / 1.3 / 0.2 / 22.3 MB | 63.6 / 157.8 MB (40.3 %) |
| ClickBench, 100,000 rows | 377,768 / 14.5 MB | 0.1 / 1.0 / 0.5 / 17.0 MB | 33.1 / 81.2 MB (40.8 %) |
| JSONBench, 500,000 posts | 158,280 / 7.9 MB | 0.2 / 2.3 / 0.3 / 48.7 MB | 59.5 / 183.8 MB (32.4 %) |

With the repair, counted the same way:

| Import, 131,072 nodes to a flush | dead overflow pages | dead leaves (path, name, revisions, document) | dead / all |
|---|---|---|---|
| GitHub events, 60,000 | 0 | 0.258 / 0.004 / 0 / 0.018 MB | 0.280 / 94.4 MB (0.3 %) |
| ClickBench, 100,000 rows | 0 | 0.003 / 0.002 / 0 / 0.004 MB | 0.009 / 48.0 MB |
| JSONBench, 500,000 posts | 0 | 0.002 / 0.001 / 0 / 0.017 MB | 0.020 / 124.3 MB |
| 4,000 rows of 100 fields, JSON | 0 | 3 pages / 8,296 B | 0.4 % |
| 4,000 rows of 100 fields, XML | 0 | 3 pages / 7,024 B | 0.2 % |

No path record of these revisions lies out of line any more.

Other pages on main, 20,000 rows of 20 fields with two CAS indexes, a path, a name and a projection index
that the import maintains: 41 CAS leaves (449 KB), 17 name index leaves (575 KB), 2 projection leaves
(8 KB) and one node of a HOT trie are dead; no indirect page of the record trie is. HOT pages are
written ahead of the commit to bound the memory the log pins, by a rule of their own; see the note
of TXN-314. The dead share of that import falls from 35 % to 21.5 %, and what is left are HOT pages.

The same fault was found a second time, on the branch for overtaken changes, by the size of the data file after an import of 200 MB. Its rule for the pages to hold was another one; this one
stays, and its test does, too: `ImportPageRewriteWorkBudgetTest` compares the record pages an import writes with those it makes.

## Loss proof

| Check | Histories | Result |
|---|---|---|
| random histories against a model outside the store (`FlushHistory`: JSON and XML, all four versioning types, flushes at random places, paths that appear and disappear, renames, more paths than a page holds, abort, reopen); every revision and its path summary, computed from the document, after a reopen | 2,000, and 100 in every test run | pass |
| the same with a power loss at every write and every sync: of the writes no sync covers none, all, half, or all with the last one torn (`FlushPowerLossSimulationTest`) | 128 with 16,788 crash states | pass |
| a build in which every record a flush or commit places moves the records of its page, over the tests of the node transactions, shredders, path summary and flushes | 1,710 tests, 4.7 million moves; each asserts that all records are expanded and that the live bytes are the counted ones | pass |

Mutation lane on the changed lines: 119 mutants, 116 killed, 3 found by the time limit, none survived, none
without coverage, no disposition.

The branch with the row form merged locally with this one (`9a330075`): the tests of TXN-314 and the first two
checks of the table pass on the result as well.

## Counts against main

Bytes, forced writes and reads are counted at the channels of the store, allocation over all threads.
Sliding snapshot unless said otherwise.

Import, 1,500 rows, compiled without the top tier so that the figures repeat:

| Import | bytes written, main → repair | allocated, main → repair |
|---|---|---|
| JSON, 100 fields, flush at 16,384 nodes | 1,574,816 → 1,077,800 | 44.48 → 40.62 MB |
| JSON, 100 fields, flush at 4,096 nodes | 1,700,104 → 1,077,800 | 46.61 → 40.82 MB |
| JSON, 10 fields, flush at 16,384 nodes | 161,976 → 127,032 | 11.13 → 11.00 MB |
| XML, 100 fields, flush at 16,384 nodes | 1,435,128 → 1,142,248 | 453.4 → 451.3 MB |
| XML, 100 fields, flush at 4,096 nodes | 2,074,744 → 1,142,248 | 463.8 → 455.1 MB |
| XML, 10 fields, flush at 16,384 nodes | 133,368 → 114,688 | 53.03 → 52.95 MB |

Two forced writes and 20 to 24 reads in every one of them, as on main.

One change and a commit, mean of 200, JSON; plain transaction, and one that flushes:

| Versioning | writes, bytes, forces, reads of an update | allocated, update | allocated, insert |
|---|---|---|---|
| full | equal: 6, 17,828, 2.06, 18.0 | 220,762 → 220,756 B | 359,151 → 359,113 B |
| incremental | equal: 6, 14,808, 2.06, 17.5 | 246,501 → 246,542 B | 387,038 → 386,691 B |
| differential | equal: 6, 13,466, 2.06, 18.0 | 242,072 → 242,091 B | 367,850 → 367,871 B |
| sliding snapshot | equal: 6, 13,771, 2.06, 17.3 | 256,896 → 256,862 B | 399,559 → 399,157 B |

The transaction that flushes, the inserts and XML write equal bytes as well; the allocation of two
runs of the same build differs by up to 2 KB for a commit.

| Other operations | main | repair |
|---|---|---|
| cold scan of the first, a middle and the last revision, reads and bytes per 1,000 nodes | 2.10 / 6,774, 3.33 / 11,941, 3.60 / 10,889 | equal |
| one more update of a record that was updated 50 times | 391.7 B allocated | 391.7 B |
| choice of the pages a flush holds, 48 pages | | 0 B (`HeldRecordPagesAllocationBudgetTest`) |
| commit after 60 updates of 1,000 records, bytes | 186,552 | 41,400 |
| the same, allocated | 2.61 MB | 1.61 MB |
| the same, processor time of all threads, compiled, median of 60 | 19.9 ms | 19.1 ms |
| the same, interpreted, median of 12 | 321 ms | 475 ms |
| commit after one update of each of 1,000 records, compiled / interpreted | 10.1 / 257 ms | 8.7 / 322 ms |
| processor time of the whole import, interpreted, JSON / XML | 8.32 / 20.3 s | 8.19 / 19.5 s |

Interpreted, the commit after many updates takes longer: the records are encoded with their page,
where main copied most of them to overflow pages. Compiled there is no difference to see. These times
come from a machine that did other work and are a hint, not a measurement. Hardware counters are not
available there, so instructions and cache lines are not counted.

Memory: up to 16 pages stay in the log over a flush, at most 8 MB with both halves of each at the
largest frame. The flushes come at the same places as on main.

## For a branch that merges this one

The stored form does not change, so no corpus and no golden file does. What the code around it has to keep:

- `KeyValueLeafPage.reclaimFullHeap` stands before every place where a flush or the commit puts a record on a
  page: the copy of the preserved slots in `addReferences` and the loop of `processEntries`. A new place of that
  kind needs it as well, or its records go to overflow pages again.
- `reclaimHeap` moves every record that the slot directory names and nothing else. A page in a form without a
  directory must not reach it, and whatever else is stored in the heap has to be moved there too.
- Offsets into the heap that are kept outside the page are not valid after `addReferences`. That was so for a page
  that grows; now it is also so for a page in its largest frame.
- `heapUsed` has to be the sum of the lengths in the directory. The move asserts it, and a page that counts too
  much is moved too late.
- `NodeStorageEngineWriter.resolvePageForRead` does not cache a page the last flush held. A new path that hands
  a page of the log to a change calls `TransactionIntentLog.noteRecordPageChanged`, or the flush after next writes
  the page although it goes on changing. No data depends on it.
- `asyncFlush` stages the overflow pages of the pages it writes (`forEachRecordPageToWrite`), not of those it
  holds. Those get theirs with the flush or the commit that writes them.
- A test that fills a page with replaced records to force a record out of line has to fill it with live ones.
