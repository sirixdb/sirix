# Model checking the commit protocol

Five small TLA+ models of the commit protocol and of recovery, written from the code, checked against
executions of the real code and then searched with TLC. The method is that of
[Specular](https://github.com/specula-org/specula) ([paper](https://arxiv.org/abs/2607.25333)): a counterexample
counts only when a test of the product fails.

| Document | Holds |
|---|---|
| [modeling-brief.md](modeling-brief.md) | the system, the scenarios, the fault model, the hypotheses |
| [harness/trace-coverage.md](harness/trace-coverage.md) | how the models were validated against the code |
| [bug-report.md](bug-report.md), [findings.json](findings.json) | the findings: scenario, test, requirement, harm, proposed repair |
| [changelog.md](changelog.md) | what changed in the models and why |

## Result

Seven faults and the one that was known; all are on `main` (`266721b0`) too. Findings 2 and 6 and the known hang are
repaired on this branch and their tests run by default ([below](#repaired)). The others are open.

| | Finding | Harm | Requirement |
|---|---|---|---|
| 1 | A reader that is late for a truncation makes the next commit store removed records | acknowledged data lost, wrong answers, both silent | TXN-404, 302 |
| 2, repaired | A second hardening takes an acknowledged revision back | acknowledged data lost, silent | TXN-703, 204 |
| 3 | Process stop in a truncation, a commit, a power failure | resource cannot be opened | TXN-604 |
| 4 | A failed force of the revisions file loses records | resource cannot be opened | TXN-705 |
| 5 | A truncation with one whole beacon | resource cannot be opened, or a third history | TXN-604, 404 |
| 6, repaired | A lost serializer thread keeps the writer for ever | no writer until the process ends | TXN-504 |
| 7 | A parallel bulk import with automatic commits | always fails with an internal error | TXN-302 |
| known, repaired | A background commit waits for ever for a lost thread | hang; the model finds it, and a second trigger | TXN-703 |

## Scenarios and states

- `commit`: Explicit commit, crash at every write and force, a second crash in recovery, failed force, truncation.
- `flush`: Background flush of one writer, threads that are lost or stand still, rollback and close.
- `pipeline`: Background commit, a pool thread that fails to start, is lost or stands still, the next writer.
- `publication`: Readers at every step of a commit, closing session, second process.
- `truncate`: Truncation and revert against readers and caches.

`MC` is the code without the faults that break it, `MC_hunt_*` and `MC_live_*` look for one violation in the code before
its repair, and `MC_repaired*` hold the repairs. For `pipeline` and `flush` those are the present code.

| Configuration | Verdict | States generated | Distinct | Depth |
|---|---|---|---|---|
| `commit/MC_hunt_failed_force` | HistoryKept violated | 2,139,102 | 505,138 | 53 |
| `commit/MC_hunt_truncate_kill` | FoundIsReadable violated | 67,403 | 22,823 | 28 |
| `commit/MC_hunt_truncate` | FrontierSafe violated | 23,246 | 7,753 | 21 |
| `commit/MC_repaired_failed_force` | no violation | 2,086,132 | 498,617 | 74 |
| `commit/MC_repaired_wide` | no violation | 340,030,666 | 27,498,343 | 93 |
| `commit/MC_repaired` | no violation | 6,015,934 | 1,376,343 | 75 |
| `commit/MC_wide` | no violation | 1,573,992 | 342,169 | 73 |
| `commit/MC` | no violation | 173,793 | 64,285 | 68 |
| `flush/MC` | no violation | 148 | 113 | 27 |
| `flush/MC_live_serializer_dies` | Ends violated | 33 | 33 | 8 |
| `flush/MC_repaired` | no violation | 435 | 318 | 23 |
| `flush/MC_repaired_stands` | no violation | 2,003 | 1,227 | 27 |
| `flush/MC_repaired_stands_goes_on` | no violation | 2,003 | 1,227 | 27 |
| `flush/MC_serializer_dies_safety` | no violation | 485 | 381 | 31 |
| `pipeline/MC` | no violation | 175 | 113 | 38 |
| `pipeline/MC_hunt_kept_handle` | RowsKept violated | 86 | 58 | 25 |
| `pipeline/MC_hunt_start_fails` | HardenedOnce violated | 46 | 33 | 9 |
| `pipeline/MC_hunt_start_fails_harm` | KnownStaysKnown violated | 131 | 83 | 14 |
| `pipeline/MC_hunt_start_fails_head` | HeadMonotonic violated | 302 | 179 | 38 |
| `pipeline/MC_live_start_fails` | Ends violated | 123 | 86 | 15 |
| `pipeline/MC_live_worker_dies` | Ends violated | 126 | 83 | 9 |
| `pipeline/MC_live_worker_dies_other_work` | no violation | 249 | 157 | 40 |
| `pipeline/MC_repaired` | no violation | 427 | 268 | 40 |
| `pipeline/MC_repaired_lost_inside` | no violation | 6,397 | 3,412 | 47 |
| `pipeline/MC_repaired_lost_inside_goes_on` | no violation | 6,397 | 3,412 | 47 |
| `pipeline/MC_repaired_waits` | no violation | 1,077 | 578 | 42 |
| `pipeline/MC_repaired_waits_other_work` | no violation | 2,535 | 1,263 | 44 |
| `publication/MC_live` | no violation | 24,855 | 10,806 | 28 |
| `publication/MC` | no violation | 5,139,477 | 1,543,560 | 36 |
| `truncate/MC_hunt_caches` | CachesAreCurrent violated | 17,394 | 7,023 | 10 |
| `truncate/MC_hunt_kept` | KeptIsReadable violated | 85,971 | 32,411 | 13 |
| `truncate/MC_hunt_reissued` | AnswerIsRight violated | 15,996 | 6,563 | 11 |
| `truncate/MC_hunt_revert` | RevertCopies violated | 23,948 | 9,629 | 14 |
| `truncate/MC_hunt_same_writer` | Continues violated | 344 | 194 | 7 |
| `truncate/MC_hunt_stored` | CommitBuilds violated | 16,737 | 6,950 | 13 |
| `truncate/MC_repaired` | no violation | 1,135,359 | 358,371 | 35 |
| `truncate/MC` | no violation | 327,041 | 76,556 | 28 |

Every run without "violated" searched all states within its bounds. A violated run stops at the first
counterexample. The bounds are in the configurations: at most three revisions, five attempts, three crashes, one
failed operation, two truncations, two readers and two processes.
`commit/MC_repaired_wide` took 40 minutes with four workers and a heap of 7 GB; the script runs it only with `WIDE=1`.

The properties and their requirements are named in the last section of each model. Progress ("nothing waits
for ever") is checked in `pipeline`, `flush`, `truncate` and `publication`.

## Repaired

| | What the code does now | Tests | In the model |
|---|---|---|---|
| 2 | whoever hardens claims the background part first with a compare-and-set, once (`BackgroundCommit.claim`, [TXN-707](../../spec/TXN-transactions-durability.md#txn-707--a-commit-in-the-background-ends-in-bounded-time) clause 1) | `CommitThreadLossTest.aLateHardeningDoesNotTakeAnAcknowledgedRevisionBack` | `Claimed` |
| known, both triggers | a call that waits claims a part that no thread has taken and runs it; it gives up on a thread that has ended or stands still (clauses 2 and 3) | `CommitThreadLossTest.aCommitAfterAFailedSubmissionEnds`, `BackgroundCommitTest`, `BackgroundCommitFailureConformanceTest` | `Helped`, `CanStand`, `CanDieInside` |
| 6 | the thread that writes the flush encodes every page that no serializer has taken, and gives up on one that stands still ([TXN-708](../../spec/TXN-transactions-durability.md#txn-708--a-background-flush-depends-on-no-serializer-thread)) | `CommitThreadLossTest.aDeadSerializerDoesNotKeepTheWriter`, `FlushSerializerLossTest` | `BoundedJoin`, `CanStand` |

The two models did not have a thread that is lost inside its work. That case was added, since the repairs give up
on such a thread: `MC_repaired_lost_inside*` and `MC_repaired_stands*` have no violation. Taking out the fence of a
given-up hardening violates `GivenUpStaysAway`, and letting the close free the pages while a serializer is inside violates
`FreedAfterWorkers`. The executions of the two models were recorded again on the repaired code, three of a thread that stands still among
them; all 13 are explained.

## What `truncateTo` does now

For the repairs of findings 1, 3, 4 and 5. `NodeStorageEngineWriter.truncateTo(revision)`, with the commit lock held,
after the pending flush has ended and the history was retired:

1. It refuses an unsupported backend and a target it cannot read. Nothing has changed.
2. It publishes a fresh incarnation id, durably. The history is still the old one.
3. It writes both beacons for the target with the ordinary protocol (`writeTruncatedFrontier`). If any part of that fails, the
   history is in doubt: the resource is fenced until it is reopened, and the recovery marker is left. No marker exists
   *before* the first beacon write, so a process that dies there leaves none (finding 3), and the two
   beacon writes and what lies between them are unchanged (finding 5).
4. When that write has returned, the truncation has happened. `endRemovedRevisions` then runs each of its steps whatever
   became of the others: publish the head, forget the revision roots and index catalogues after the target, shorten the
   files, clear the page caches of the resource, the record snapshot, spilled writes, durable read pages, path-class
   records, decoded projections and page-skip marks, remove diff files, truncate the derived indexes.
   `FileChannelWriter.truncateTo` forgets what it knows of removed revision records even if a file operation fails.
5. A step that fails is logged and leaves the marker, so that the next admitted writer removes what is left; the call returns.
   An `Error` still propagates, after all steps have run.

Not changed: a reader that is open or being opened at a removed revision is neither refused nor waited for, so it can
still fill the caches after step 4 (finding 1). The records of the revisions file are written as before (finding 4).

## Not covered

- Two beacons torn by the same power failure, damaged bytes under an intact checksum, a device that ignores a force.
- More than one failed operation in one history, and a tail log with more than two entries in the search. The
  recorded executions use the real 16.
- Storage backends other than `FILE_CHANNEL` with the preallocated profile.
- Overflow pages that the successor of an unhardened revision writes early (hypothesis H4), and a `revertTo` that fails
  half way (H7).
- The index catalogue, difference files, post-commit hooks and the derived indexes; removal, rename and
  replacement of a resource; history pruning.
- Traces of a thread that dies inside its work. The models have the case; on the code side it is tested by
  `BackgroundCommitTest`, `BackgroundCommitFailureConformanceTest` and `FlushSerializerLossTest`.

## Decisions

- **The tests of the findings are off by default** (`SIRIX_OPEN_FAULTS=true` runs them, and they fail as plain
  tests of the requirement). The price: no lane runs them, the specification trace shows them as not run, and a repair
  has to remove the annotation. The other way is that of `FailedTruncationConformanceTest.OPEN_FAULT_TXN_404`:
  a test in the default lane that asserts the wrong behaviour and turns red when it is repaired. Its price is a green test that
  states the opposite of the specification.
- **Two beacons torn at once are excluded.** The price: a device that tears two sectors in one power failure
  is not covered by any result here.
- **Finding 1 is reported although TXN-404 names the missing fence of readers.** The gap says that readers are
  not refused; it does not say that the store then keeps wrong content. The other way would be a line in the gap.
- **No lesson, postmortem or changelog entry for an open finding.** They belong to each repair, which knows the cause it removed.
- **The faulty configurations stay** (`MC_hunt_start_fails*`, `MC_live_*`). They show that the models still find the
  repaired faults. The price: they describe code that no longer exists.

## Run it again

The tools are `tla2tools.jar` and `CommunityModules-deps.jar`, for example from the `lib` directory of
Specular 1.7.1, in the directory `TLA2TOOLS`.

```bash
docs/model-checking/harness/check-models.sh           # all models, a few minutes, at most 6 GB
docs/model-checking/harness/check-traces.sh           # the recorded executions

SIRIX_MODEL_TRACES="$(mktemp -d)" ./gradlew :sirix-core:test --tests '*ModelTraceTest'
SIRIX_OPEN_FAULTS=true ./gradlew :sirix-core:test --tests '*TruncationAgainstOpeningReaderTest' \
  --tests '*InterruptedTruncationFrontierTest' \
  --tests '*RevisionRecordsAfterFailedForceTest' --tests '*ParallelBulkImportAutoCommitTest'
```
