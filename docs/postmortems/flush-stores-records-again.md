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
  model). All 13 tests of the two classes fail on main at `b04b516` and pass with the repair:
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
| GitHub events, 60,000 | 0 | 0.20 / 0.004 / 0 / 0.11 MB | 0.31 / 94.5 MB (0.3 %) |
| ClickBench, 100,000 rows | 0 | 0.003 / 0.002 / 0 / 0.10 MB | 0.10 / 48.1 MB (0.2 %) |
| JSONBench, 500,000 posts | 0 | 0.002 / 0.001 / 0 / 1.12 MB | 1.12 / 125.4 MB (0.9 %) |
| 4,000 rows of 100 fields, JSON | 0 | | 0.4 % |
| 4,000 rows of 100 fields, XML | 0 | | 0.2 % |

No path record of these revisions lies out of line any more.

Other pages on main, 20,000 rows of 20 fields with two CAS indexes, a path, a name and a projection index
that the import maintains: 41 CAS leaves (449 KB), 17 name index leaves (575 KB), 2 projection leaves
(8 KB) and one node of a HOT trie are dead; no indirect page of the record trie is. HOT pages are
written ahead of the commit to bound the memory the log pins, by a rule of their own; see the note
of TXN-314. The dead share of that import falls from 35 % to 20.5 %, and what is left are HOT pages.

## Loss proof

| Check | Histories | Result |
|---|---|---|
| random histories against a model outside the store (`FlushHistory`: JSON and XML, all four versioning types, flushes at random places, paths that appear and disappear, renames, more paths than a page holds, abort, reopen); every revision and its path summary, computed from the document, after a reopen | 2,000, and 100 in every test run | pass |
| the same with a power loss at every write and every sync: of the writes no sync covers none, all, half, or all with the last one torn (`FlushPowerLossSimulationTest`) | 128 with 17,824 crash states | pass |
| a build in which every record a flush or commit places moves the records of its page, over the tests of the node transactions, shredders, path summary and flushes | 1,710 tests, 4.7 million moves | pass |
