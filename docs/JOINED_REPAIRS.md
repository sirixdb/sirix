# The repairs for 1.0 joined

Five finished branches on the [storage base](STORAGE_BASE.md) at `0e82d80411` are one line of commits now. This page says how they were joined,
which way stayed where two of them solved one problem, what was found while they met, what the result costs, and which commits belong to which
older pull request. Nothing changes on disk. Everything is counted; no time was measured.

## Branches

Each is one merge commit, in this order.

| Merge | Branch and head | Content |
|---|---|---|
| `baab23e8e` | `claude/sirixdb-reader-page-safety-6mwuwa`, `2b091d7174` | Five faults of page release and of readers beside a closing session |
| `7c5722be3` | `claude/sirixdb-storage-faults-257151`, `ee87b99980` | Wrong answers after a name took the key of another, from an unreadable page, and of vector searches (#1711, #1726, #1728) |
| `c5832920a` | `claude/sirixdb-1-0-release-f23mw8`, `414df4a317` | Backup, truncation under readers, path summary route, API manifest, export and import (#1675, #1677, #1687, #1710, #1725) |
| `d81e6c94e` | `claude/sirixdb-writer-faults-xetkco`, `579f1228a3` | Commit, locks and truncation (#1701, #1724, #1677) |
| `a363c7f4a` | `claude/sirixdb-1-0-faults-ssyveq`, `57fc607921` | Queries, indexes and the memory of an import and of a removal |

Two of the branches went on after their merge. These heads are in:

| Merge | Branch and head | What it adds |
|---|---|---|
| `8e5e40259` | `claude/sirixdb-writer-faults-xetkco`, `7f1250f090` | Two test classes |
| `199cb42a0` | the same, `d4b62079cb` | Tests, dispositions and counts of its last round |
| `d0f412256` | `claude/sirixdb-1-0-faults-ssyveq`, `ccba3360e4` | `where` in the vectorized route (QRY-208), creation of an index in bounded memory (TXN-711), page lists of one revision (QRY-209) |

## Where two branches met

| Place | What stays | What went, and why |
|---|---|---|
| Kept entries of removed names in a copied history (FMT-503) | #1725: the entries of every revision come from the source and are checked | #1711 added the entries in front of each name it bound. Both give the same entries, but an import from a file has no open source to ask. The property test of #1711 stays and holds the copy |
| Truncation while a reader holds a removed revision (#1677, TXN-404) | The fence, which both sides had; the list of steps, the three outcomes and the cache identity of the writer branch | One step after the other, where a failure skipped the rest |
| Backup (#1675, #1701) | A backup of pinned revisions. The refusal of a truncation names a running backup | `copyResource` and `admitWriter`, which held the writer still |
| Lock of a bulk load (TXN-506, TXN-309) | `runBulkLoad` holds it for the whole load | The change that the first branch put around the two loaders: the same lock a second time |
| Load of a revision root | The reader of the writer branch, through the cache; it names an unreadable page as #1726 asks | The older load |
| Failure handler of the REST server (REST-209) | A pruned revision answers 410 and an unreadable page 500 | Nothing; each branch knew one of them |
| Pages that a scan leaves out (QRY-209, TXN-404) | The lists of several revisions, bounded in number, of the query branch; as key the incarnation of the resource, of #1677 | The commit time as key: a caller can choose it. A resource made again with the same time answered 33 instead of 785 (`VectorizedAnswersAfterTruncateTest`). The one list for each field of #1677: queries of two revisions in turn scanned all pages each time |
| Creation of a resource whose files cannot be forced, wait for a commit in progress | The tests of the writer branch | The repairs made here in the meantime |
| Windows of `TruncatedHistoryReadPropertyTest` | 1, 3 and 8 for all versioning types | The writer branch had left out 1 for two types |

**Renumbered.** TXN-911 had clauses 5 and 6 more than once. Clause 5 is about indexes after a rename, clause 6 about the names a path node needs
(#1711), clauses 7 and 8 about the loads of a path summary (#1687). No requirement number was used twice.

## Found while they met

- **A timed commit after a truncation made the resource unreadable** (TXN-404, [write-up](postmortems/2026-12-timed-commit-after-truncate.md)).
  No branch had it in its tests; the test of the locks below showed it. Repaired in a commit of its own.
- **A close could fail with "unreadable page" when the owner moved its cursor beside it** (TXN-506 clause 8,
  [write-up](postmortems/2026-12-close-moves-the-cursor.md)). No page was damaged. `SessionCloseDuringLongChangeTest` failed with it in 11 of 75 runs on the
  merges 2 to 4. Repaired in a commit of its own.
- **An import refused a name whose key a revert had given to another one** (FMT-503). Only the join had this: the check of #1711 stood in front of the case
  that #1725 allows. The check is one again.
- **A damaged path summary had two messages.** A path node that does not exist is "the path summary is damaged", one on an unreadable page "cannot be
  read", as #1726 has it.
- **A writer with a short commit timer could not always be opened** (TXN-105 clause 6, [write-up](postmortems/2026-12-timer-before-the-writer-is-open.md)). The timer started
  inside the constructor. The storage base has the same code; the test of the locks met it.
- **Each commit took 488 bytes more than on the base.** See [allocation](#allocation).
- **Two tests depended on which thread was first.** The cases of `FailedWriteConformanceTest` with a derived resource counted a commit more or less, as its worker or the pause
  of the test came first; with that order forced the base fails too. Its cases of a creation did not know the refusal of TXN-705 clause 5; the head of the writer branch
  failed the same two.
- **`check-models.sh` did not read one message of TLC.** Three models that end in the expected violation were reported as unexpected.
- **Two tests asked for what the other side had changed.** `ReaderOpenWorkBudgetTest` expects the failure of a page as the cause of the named failure
  (FMT-248).

- **A compiled query failed after its session had closed** (QRY-208). It may outlive the session it first ran on, as #1677 has it; the new question for arrays asked that session.
  The executor takes the answer when it is made. `TruncatedHistoryQueryConformanceTest#aCompiledQueryOverAProjectionCanBeRepeated` failed.
- **The lists of tests had come apart.** A merge by lines had mixed eleven entries of the mutation associations, and one wrong entry voids the whole file. Seven work
  budgets of three branches were missing from the inventory, and the change scope of the CI did not know the module of the API manifest. The branches, too, lacked the budgets; the tests of the
  scripts find all of it now.

## The locks

The first branch gave a transaction one lock, taken at the start of a change; the fourth has locks of its own. A close, a commit and a truncation take
them in one order: the lock of the transaction, the slot of the commit in the background, the history lock of the derived indexes, the commit lock.
The background part of a commit takes only what it can always get, so whoever waits for it ends. TXN-506 clause 7 states this.

- `CloseTruncateCommitInterlockTest` stops the background part at each of its steps and lets a close and a truncation meet it in both orders, for
  JSON and XML; it does the same with a background part that stands still; and it closes at a random moment while a writer commits in the background, or its timer
  commits, and truncates.
- The model [GateOrder](model-checking/reader-page-safety/README.md) finds no deadlock in 9,436 states, and each call ends in 5,912. Taken out one at a time, each of three
  rules gives a counterexample.

## Counts

Against `0e82d80411`, with [count.sh](model-checking/cost/README.md). The store holds an array of 4,000 objects with two members each, sliding snapshot, a path summary and the default hashes.

### Allocation

Bytes of the calling thread for one operation, the least of several, with the simple compiler alone; two processes each. No operation takes a byte more
than on the base.

| Operation | Base | Joined |
|---|---:|---:|
| 1,000 ordinary inserts | 95,440 | 95,440 |
| Commit of 1 record | 387,944 and 387,280 | 386,904 and 386,776 |
| Commit of 200 records | 1,289,032 and 1,289,368 | 1,288,792 and 1,288,920 |
| Open and close a storage reader | 2,016 | 2,016 |
| Open and close a node reader | 2,816 | 2,816 |
| Open a node reader, empty caches | 79,248 | 79,176 |
| 1,000 point reads | 172,592 | 172,592 |
| Scan of all nodes | 3,488 | 3,488 |
| 1,000 steps to the right sibling | 552 | 552 |
| Scan of all nodes, empty caches | 213,048 and 213,016 | 212,992 and 212,928 |

The first count found 488 bytes more in each commit. Every commit makes a new writer, and since TXN-709 and TXN-710 it came with a buffer for the
open containers of a subtree and a set of parked index leaves. Both are made with the first subtree and the first parked leaf now, and
`WriterStateAllocationBudgetTest` holds that. A new transaction log takes 7,120 bytes and new hash maintenance 1,904, on the base 7,104 and 1,904; the merge had 7,168 and 2,328.

### Instructions

Counted with callgrind on the calling thread, the least of the runs. A commit differs by up to 80 % from one to the next, so its rows compare the least of
3 and of 14 commits in the same place of the history.

| Operation | Compiler | Base | Joined | Difference |
|---|---|---:|---:|---:|
| 1,000 ordinary inserts | Simple | 31,692,208 | 31,792,398 | +0.32 % |
| Commit of 1 record | Simple | 44,417,919 | 44,356,256 | −0.14 % |
| Commit of 200 records | Simple | 77,956,060 | 77,876,574 | −0.10 % |
| Open and close a storage reader | Simple | 87,283 | 50,830 | not steady on the base |
| Open and close a node reader | Simple | 46,596 | 44,659 | −4.2 % |
| Open a node reader, empty caches | Simple | 30,770,592 | 30,827,925 | +0.19 % |
| 1,000 point reads | Optimizing | 1,470,598 | 1,470,769 | +0.01 % |
| 1,000 point reads | Simple | 6,177,925 | 6,266,191 | **+1.43 %** |
| Scan of all nodes | Optimizing | 10,248,410 | 10,152,428 | −0.94 % |
| 1,000 steps to the right sibling | Optimizing | 528,753 | 526,751 | −0.38 % |
| Scan of all nodes, empty caches | Simple | 305,237,420 | 303,927,513 | −0.43 % |

**A point read is above one percent in code of the simple compiler only.** A read of another page puts the guard of that page in place with one atomic
exchange, once in the cursor and once in the storage reader. That is the repair of a session that closes beside a reader
([write-up](postmortems/session-close-lost-page-guards.md)); the model finds the fault again without the exchange (`MC_hunt_close_steal`). The simple compiler
turns the exchange into some 40 instructions, the optimizing one into a single instruction. A thread runs the simple code only until
the method is hot.

The JVM ends in a crash under Valgrind with optimized code, because it takes a read of null from the fault that the processor reports and Valgrind reports
it late. With `--vex-iropt-register-updates=allregs-at-mem-access` it runs. The switches of these counts were `-Xbatch -XX:-TieredCompilation` for the
optimizing compiler and `-XX:TieredStopAtLevel=1` for the simple one.

### Work

What the methods of `io.sirix` execute in all threads, through `FILE_CHANNEL`; the numbers for `MEMORY_MAPPED` differ in the channel calls and move in the same way.

| operation | bytecodes | volatile accesses | atomic calls | monitor enters | allocations | channel forces | channel writes | channel reads | bytes written |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1000 ordinary inserts | 8,851,580 → 8,928,623 | 35,092 → 36,092 | 15,106 → 19,114 | 0 | 3,029 | 0 | 0 | 0 | 0 |
| commit of 1 records | 6,543,861 → 6,544,440 | 20,871 → 20,923 | 3,994 → 4,109 | 27 | 1,006 → 1,007 | 4 | 12 | 38 | 21,968 |
| commit of 200 records | 12,477,393 → 12,477,334 | 37,723 → 41,954 | 42,322 → 47,209 | 27 | 12,176 → 12,177 | 4 | 12 | 38 | 22,128 |
| open and close a storage reader | 3,258 → 3,213 | 67 → 70 | 11 | 4 | 31 → 30 | 0 | 0 | 0 | 0 |
| open and close a node reader | 5,445 → 5,312 | 88 → 89 | 26 → 27 | 5 | 40 → 39 | 0 | 0 | 0 | 0 |
| open a node reader, cold caches | 5,919,465 → 5,919,400 | 5,988 → 5,989 | 22,906 → 22,909 | 7 | 223 → 222 | 0 | 0 | 9 | 0 |
| 1000 point reads | 2,060,294 → 2,052,833 | 3,814 → 5,690 | 16,008 → 17,886 | 0 | 4,690 | 0 | 0 | 0 | 0 |
| scan of all nodes | 13,538,693 → 13,538,506 | 64,148 → 64,184 | 16,319 → 16,353 | 0 | 91 | 0 | 0 | 0 | 0 |
| 1000 steps to the right sibling | 558,258 → 558,234 | 4,019 → 4,025 | 1,051 → 1,057 | 0 | 15 | 0 | 0 | 0 | 0 |
| scan of all nodes, cold caches | 71,696,800 → 71,697,690 | 82,194 → 82,232 | 274,945 → 275,024 | 17 | 882 → 881 | 0 | 0 | 44 | 0 |

- An ordinary insert takes the lock of the transaction: one volatile access, four atomic calls and 77 bytecodes more (+0.9 %).
- The atomic calls of a commit of 200 records are the exchanges of the page guard and the lock for each of its changes.
- Forces, channel calls and written bytes are the same.

## Tests

The result of the whole suites on this state comes with the next commit.

## Commits of the older pull requests

| Pull request | Commits |
|---|---|
| #1675, backup | `ca2c62c8d`, `8ba381757`, `ba695639c`; it is built on #1677 |
| #1677, truncation under open readers | `156a073d6`, `4f76db460`, `cd3b0f118`, `d57ecc476`; on the writer branch `b0e5a9e80` |
| #1687, path summary route | `bd557f580`, `6a87467d4`, `99464ebd8` |
| #1701, a waiting writer holds up nobody | `78ad41f73` |
| #1710, API manifest | `c2d8dfae2` |
| #1711, path summary after a name key is reused | `f43ca0a4e` |
| #1724, derived maintenance yields to commits | `f662793d5` |
| #1725, export and import | `f6780483e`, `0ab4231c9`, `9cb27b23e`, `c388e531f` |
| #1726, unreadable pages | `8dfae3897`, `e6aae0a30`, `824d9358a` |
| #1728, vector search | `07cb4225a`, `5c625f404` |

## Choices a maintainer may decide otherwise

The choices inside a part stand in its document: [release features](RELEASE_FEATURES.md#choices-a-maintainer-may-decide-otherwise),
[models of the commit](model-checking/README.md#decisions), [unreadable pages](postmortems/unreadable-page-read-as-absent.md),
[vectors](postmortems/2026-12-vectors-after-deletions.md). These came with the join:

| Choice | Price of the other way |
|---|---|
| After `truncateTo` the transaction refuses every change and every commit until its rollback or close | `truncateTo` rolls back itself: one call less, but the cursor moves, which its documentation excludes, and a close or a coordinator that needs no new writer pays for one |
| A second `truncateTo` needs no rollback in between | Refusing it as well is one rule more to explain, and `TransactionImpl` takes back several commits |
| A close that discards changes does not make the transaction ready again; a move beside it may fail | Every move takes the lock of the transaction: two atomic operations for each step of a scan by a writer |
| The key of a page list is the incarnation of the resource, not the commit time (QRY-209) | The time saves a field in the executor and gives a wrong answer where a caller chooses the times |
| The order of the locks is a clause of TXN-506 | A comment in the code: no test or model is bound to it |

## Open

- **Time** was not measured; a quiet machine has to do that.
- **XML bodies that are not well-formed** answer 500 at the REST server, and a second root element is dropped ([release features](RELEASE_FEATURES.md#found-on-the-way)).
- **Segment dictionaries with a restore window** cannot be read back ([storage base](STORAGE_BASE.md#segment-dictionaries-with-a-restore-window)); off by default.
- **A timed commit and a cursor that moves.** The timer's commit comes from another thread and puts the cursor back where it stood. If the owner moves it meanwhile outside
  `runLocked`, the move is undone or fails; without a close beside it, 25 of 40 timed writers of the base failed so and 1 of 40 here, and no value came to a wrong place. `beginNodeTrx` and
  [JAPI-104](../spec/JAPI-java-api.md) say so now. A repair is a lock in every move or a commit by the thread of the owner.
- **`JsonDBCollectionAutomaticNamesTest` for `jn:load`** fails now and then: the documents are registered in the order in which the loaders end. The base does the same.
- **`DocumentRootHeapEncodingTest#repeatedEncodingReusesScratch…`** counts 5,320 bytes in some runs after other tests in the same JVM: 5 of 8 on the base, 1 of 8 here. The bound stays.
- **A compiled query that runs for the first time after its session has closed** still fails with "session is already closed", with and without the last merge. Only what it has asked before is kept.
- **`jn:load` with three arguments depends on which class is loaded first.** Brackit has a function of the same name and number of arguments, whose last one is a boolean, and the first that is
  registered answers. Where a program uses Brackit's JSON parser before the first `SirixCompileChain`, a list of sources fails with XPTY0004. The base does the same; `LoadSourceAcquisitionTest` shows it in
  some orders of the test classes. The repair belongs to Brackit, which has no way to replace a function.
