# Modeling brief: the commit protocol and recovery

This is phase 1 of a search with [Specular](https://github.com/specula-org/specula) (version 1.7.1,
commit `947d7414`; method in the [paper](https://arxiv.org/abs/2607.25333)). Its phase instructions
were carried out by hand, with its tools (SANY, TLC 1.8.0, trace validation). The later phases are
in [README.md](README.md). The code analysed is that of the storage base, `97f5938e`, and again after its merge of main, `3352d165`.

A property comes from the specification first
([TXN](../../spec/TXN-transactions-durability.md), [MEM](../../spec/MEM-memory-pool.md),
[VER](../../spec/VER-versioning-bitemporal.md)); every invariant below names its requirement.

## System

One writer per resource (TXN-102), any number of readers, one owning process (TXN-101). The failures
that matter are a stop of the machine at any write or force, a failed force and a dead thread. In
Specular's terms this is a category A system: disk input and output, milliseconds, one trace file.

| Step of a commit | Code | What it changes |
|---|---|---|
| marker | `NodeStorageEngineWriter.commitWritePages` | creates `log/.commit`; its directory entry is not forced (TXN-602) |
| pages | `FileChannelWriter.flushBuffer` | cached writes at the logical frontier, which is the end of the last durable revision |
| record | `FileChannelWriter.writePageReference` | cached write of the 32-byte record; a copy goes into the ring in memory; the revision enters the shared `RevisionIndexHolder` |
| ring eviction | `FileChannelWriter.stageTailLogEntry` | forces `sirix.revisions` before a ring slot is used again |
| catalogue | `NodeStorageEngineWriter.serializeIndexDefinitions` | forced before the beacons, only if changed |
| ring to slots | `FileChannelWriter.persistTailLogToSlots` | cached write into the pad of both beacon slots |
| barrier | `FileChannelWriter.writeUberPageReference` | one force of the data file |
| beacons | the same | SECONDARY, then PRIMARY, both cached, one force; its return is the commit point |
| cleanup | `NodeStorageEngineWriter.hardenCommit` | deletes the marker |
| publication | `AbstractResourceSession.setLastCommittedUberPage` | readers see the revision |

`KEEP_OPEN_ASYNC_COMMIT` runs the steps from the catalogue on in a task of the common pool
(`AbstractNodeTrxImpl.asyncCommitInternal`) while the writer goes on with the next revision. One
permit makes the pipeline one deep.

## Scenarios

| Model | Scenario | Properties |
|---|---|---|
| `commit` | explicit commit; crash at every write and force; a second crash in recovery; a failed force that kept or lost its bytes; the two beacons; ring eviction; a lost marker | TXN-204, 302, 303, 304, 604, 705 |
| `pipeline` | asynchronous commit: submission that fails before or after the task was queued, a dead pool thread, the next writer, close | TXN-307, 504, 703, 705; progress |
| `publication` | readers that open the newest or an older revision, or a point in time, while a commit publishes; a session that closes; a second process | TXN-101, 201, 202, 203, 205, 206, 501 |
| `truncate` | truncation and revert against readers, caches and the writer itself | TXN-204, 403, 404; VER-101 |
| `flush` | the background flush: coordinator, serializers, foreground, rollback, close | TXN-504, 702; progress |

## Fault model

- A crash keeps every byte that a completed force covered. Of the later writes each may be there, be
  missing or be cut short, independently of the others.
- A failed force leaves its bytes in the cache, and a power failure may or may not lose them.
- A thread may die of an `OutOfMemoryError` at its start. `Executor.execute` may throw *before* or
  *after* it has queued the task.
- Not modelled: damaged bytes under an intact checksum, a device that ignores a force, and two beacons
  torn by the same power failure. The last is excluded because the bytes of a beacon lie in one
  512-byte sector.

## Defect ledger

Hypotheses from reading the code. A hypothesis is not a finding: that takes a test that fails on the
unchanged code. Known gaps that the specification already names are kept apart.

| Id | Hypothesis | Model |
|---|---|---|
| H1 | `ForkJoinPool.execute` can throw *after* it queued the task: `push` stores the task, then `signalWork` calls `createWorker`, and `deregisterWorker` rethrows the error of `Thread.start`. `asyncCommitInternal` then hardens in the foreground, and the queued task hardens the same revision again later. By then the writer is closed, so the second run fails and fences a healthy resource. `NodeStorageEngineWriter.startAsyncFlushOwned` guards against exactly this, the commit does not | `pipeline` |
| H2 | If the pool thread dies before it takes the task, `awaitPendingAsyncCommit` waits without a limit and holds the lock of the transaction. This is the known fault that the model has to find | `pipeline` |
| H3 | The coordinator of a flush joins its serializer tasks without a limit. After a dead pool thread the foreground stops waiting, but rollback and close refuse for good and the permit of the writer never returns | `flush` |
| H4 | The successor of an unhardened revision N takes its frontier from revision N - 1. A page that it writes before N is hardened lands on the pages of N. `awaitPendingAsyncCommit` guards the projection paths; the staging of overflow pages has no guard of its own | `pipeline` |
| H5 | `ParallelBulkJsonImporter` keeps the storage writer it started with. After an intermediate asynchronous commit it hands pages to the writer that is being hardened | `pipeline` |
| H6 | After a successful `truncateTo` the writer stays `RUNNING` on the revision that was cut away. Its documentation asks the caller to close or roll back; nothing enforces it | `truncate` |
| H7 | `revertTo` has no failure path: when the new storage writer cannot be created, the old one is closed and the state is still `RUNNING` | `truncate` |
| H8 | `setLastCommittedUberPage` checks the fence and then publishes | `publication` |

What became of each one is in the [bug report](bug-report.md#hypotheses-of-the-brief-that-are-no-findings).
The models found four more that reading had not: the commit after an interrupted truncation, the
truncation with one whole beacon, the records of a failed force, and the late reader whose page is stored.

Known gaps, not reported again: readers of removed revisions are not fenced against a truncation, and
the cases of `FailedTruncationConformanceTest.OPEN_FAULT_TXN_404` (TXN-404); the second beacon stays
stale after a lost marker outside the preallocated profile (TXN-604); a writer is `RUNNING` again after
a late failure before the commit point (TXN-305).
