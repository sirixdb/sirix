# Model checking the commit protocol

Five small TLA+ models of the commit protocol and of recovery, written from the code, checked against
executions of the real code and then searched with TLC. The method is that of
[Specula](https://github.com/specula-org/specula) ([paper](https://arxiv.org/abs/2607.25333)): a counterexample
counts only when a test of the product fails.

| Document | Holds |
|---|---|
| [modeling-brief.md](modeling-brief.md) | the system, the scenarios, the fault model, the hypotheses |
| [harness/trace-coverage.md](harness/trace-coverage.md) | how the models were validated against the code |
| [bug-report.md](bug-report.md), [findings.json](findings.json) | the findings: scenario, test, requirement, harm, proposed repair |
| [changelog.md](changelog.md) | what changed in the models and why |

## Result

Twelve faults, the one that was known, and a guard with a gap. The first seven and the known one are on `main` (`266721b0`) too; findings 8
and 9 were suspicions from reading, were confirmed later on this branch and not run on `main`. Finding 10 was reported by
the work on the path summary and has the cause of finding 1. All are repaired on this branch, and every test that
replays one runs in the default build.

| | Finding | Harm | Requirement |
|---|---|---|---|
| 1 | A reader that is late for a truncation makes the next commit store removed records | acknowledged data lost, wrong answers, both silent | TXN-404, 302 |
| 2 | A second hardening takes an acknowledged revision back | acknowledged data lost, silent | TXN-703, 204 |
| 3 | Process stop in a truncation, a commit, a power failure | resource cannot be opened | TXN-604 |
| 4 | A failed force of the revisions file loses records | resource cannot be opened | TXN-705 |
| 5 | A truncation with one whole beacon | resource cannot be opened, or a third history | TXN-604, 404 |
| 6 | A lost serializer thread keeps the writer for ever | no writer until the process ends | TXN-504 |
| 7 | A parallel bulk import with automatic commits | always failed with an internal error | TXN-302 |
| 8 | Early overflow pages of the successor lie on a revision that is still hardened | the hardened revision cannot be read | TXN-703 |
| 9 | A `revertTo` that fails half way leaves a writer that mixes two revisions | the next commit fails with an `AssertionError` | TXN-403 |
| 10 | The path summary of a revision whose number was issued again counts the removed one | wrong counts and paths until the caches go; the store is right | TXN-404 |
| 11 | A background part that has just finished is taken for one whose thread has died | the writer ends after a durable commit, its later changes are lost with an error | TXN-707 |
| 12 | A background part that finishes or goes on as its stall time runs out is given up | the same; or the resource is fenced although the commit succeeds | TXN-707 |
| 13 | A page that is handed over before the commit is taken although the hardening of the revision before it has failed | none today: every caller waits for the hardening first | TXN-703 |
| known | A background commit waits for ever for a lost thread | hang; the model finds it, and a second trigger | TXN-703 |

## Scenarios and states

- `commit`: Explicit commit, crash at every write and force, a second crash in recovery, failed force, truncation.
- `flush`: Background flush of one writer, threads that are lost or stand still, rollback and close.
- `pipeline`: Background commit, a pool thread that fails to start, is lost or stands still, the next writer.
- `publication`: Readers at every step of a commit, closing session, second process.
- `truncate`: Truncation and revert against readers and caches.

`MC` is the code without the faults that break it, `MC_hunt_*` and `MC_live_*` look for one violation in the code before
its repair, and `MC_repaired*` are the present code, with every repair.

| Configuration | Verdict | States generated | Distinct | Depth |
|---|---|---|---|---|
| `commit/MC` | no violation | 173,793 | 64,285 | 68 |
| `commit/MC_hunt_failed_force` | HistoryKept violated | 2,137,087 | 504,785 | 53 |
| `commit/MC_hunt_truncate` | FrontierSafe violated | 23,609 | 7,840 | 21 |
| `commit/MC_hunt_truncate_kill` | FoundIsReadable violated | 68,222 | 23,385 | 28 |
| `commit/MC_repaired` | no violation | 6,458,466 | 1,601,083 | 76 |
| `commit/MC_repaired_failed_force` | no violation | 1,973,690 | 575,086 | 77 |
| `commit/MC_repaired_wide` | no violation | 444,342,944 | 31,943,076 | 101 |
| `commit/MC_wide` | no violation | 1,573,992 | 342,169 | 73 |
| `flush/MC` | no violation | 154 | 116 | 27 |
| `flush/MC_live_serializer_dies` | Ends violated | 33 | 33 | 27 |
| `flush/MC_live_writer_dies` | Ends violated | 33 | 30 | - |
| `flush/MC_repaired` | no violation | 1,222 | 781 | 25 |
| `flush/MC_repaired_stands` | no violation | 5,792 | 3,094 | 29 |
| `flush/MC_repaired_stands_goes_on` | no violation | 5,792 | 3,094 | 29 |
| `flush/MC_serializer_dies_safety` | no violation | 503 | 390 | 31 |
| `pipeline/MC_hunt_early_after_failure` | NoPageOver violated | 518 | 329 | 12 |
| `pipeline/MC_hunt_early_pages` | NoPageOver violated | 120 | 83 | 10 |
| `pipeline/MC_hunt_finished_given_up` | FinishedIsNotGivenUp violated | 1,687 | 983 | 19 |
| `pipeline/MC_hunt_kept_handle` | RowsKept violated | 117 | 77 | 31 |
| `pipeline/MC_hunt_late_given_up` | FinishedIsNotGivenUp violated | 3,141 | 1,676 | 20 |
| `pipeline/MC_hunt_next_step_given_up` | StepHasItsTime violated | 1,300 | 735 | 15 |
| `pipeline/MC_hunt_start_fails_harm` | KnownStaysKnown violated | 202 | 129 | 16 |
| `pipeline/MC_hunt_start_fails_head` | HeadMonotonic violated | 591 | 345 | 23 |
| `pipeline/MC_hunt_start_fails` | HardenedOnce violated | 38 | 28 | 9 |
| `pipeline/MC_live_start_fails` | Ends violated | 171 | 116 | 49 |
| `pipeline/MC_live_worker_dies_other_work` | no violation | 339 | 211 | 49 |
| `pipeline/MC_live_worker_dies` | Ends violated | 171 | 110 | 47 |
| `pipeline/MC_repaired_look_once` | no violation | 18,628 | 9,698 | 54 |
| `pipeline/MC_repaired_lost_inside_goes_on` | no violation | 42,982 | 21,438 | 59 |
| `pipeline/MC_repaired_lost_inside` | no violation | 42,982 | 21,438 | 59 |
| `pipeline/MC_repaired_waits_other_work` | no violation | 12,694 | 6,385 | 54 |
| `pipeline/MC_repaired_waits` | no violation | 4,905 | 2,639 | 52 |
| `pipeline/MC_repaired` | no violation | 781 | 480 | 49 |
| `pipeline/MC` | no violation | 313 | 203 | 47 |
| `publication/MC` | no violation | 5,139,477 | 1,543,560 | 36 |
| `publication/MC_live` | no violation | 24,855 | 10,806 | 28 |
| `truncate/MC` | no violation | 1,476,629 | 302,166 | 30 |
| `truncate/MC_hunt_caches` | CachesAreCurrent violated | 55,388 | 21,633 | 10 |
| `truncate/MC_hunt_fence_off` | AnswerIsRight violated | 226,306 | 79,978 | 13 |
| `truncate/MC_hunt_kept` | KeptIsReadable violated | 444,855 | 151,285 | 13 |
| `truncate/MC_hunt_keys_off` | CachesAreCurrent violated | 63,309 | 28,033 | 11 |
| `truncate/MC_hunt_reissued` | AnswerIsRight violated | 68,740 | 26,286 | 10 |
| `truncate/MC_hunt_revert` | RevertCopies violated | 70,709 | 25,553 | 15 |
| `truncate/MC_hunt_same_writer` | Continues violated | 349 | 221 | 7 |
| `truncate/MC_hunt_stored` | CommitBuilds violated | 43,315 | 16,699 | 13 |
| `truncate/MC_repaired` | no violation | 30,475,310 | 7,064,264 | 39 |
| `truncate/MC_repaired_progress` | no violation | 376,177 | 141,256 | 30 |
| `truncate/MC_repaired_wide` | no violation | 363,816,252 | 91,394,446 | 44 |

Every run without "violated" searched all states within its bounds. A violated run stops at the first
counterexample. The bounds are in the configurations: at most three revisions, five attempts, three crashes, one
failed operation, two truncations (one in `truncate/MC_repaired`), two readers and two processes.
`commit/MC_repaired_wide` took 65 minutes with two workers and a heap of 4 GB, and `truncate/MC_repaired_wide` 25 minutes
with 5 GB. The script runs both only with `WIDE=1`.

The properties and their requirements are named in the last section of each model. Progress ("nothing waits
for ever") is checked in `pipeline`, `flush`, `truncate` and `publication`.

## Repaired

| | What the code does now | Tests | Taken out in |
|---|---|---|---|
| 1 | a truncation refuses while a user reader is open above its target; no reader is admitted there until it ends; the resource gets a new cache identity, so that a page that is loaded late is stored where nobody looks ([TXN-404](../../spec/TXN-transactions-durability.md)) | `TruncationAgainstOpeningReaderTest`, `TruncateReaderFenceConformanceTest` | `truncate/MC_hunt_fence_off`, `truncate/MC_hunt_keys_off` |
| 2 | whoever hardens claims the background part first with a compare-and-set, once (`BackgroundCommit.claim`, [TXN-707](../../spec/TXN-transactions-durability.md#txn-707--a-commit-in-the-background-ends-in-bounded-time) clause 1) | `CommitThreadLossTest.aLateHardeningDoesNotTakeAnAcknowledgedRevisionBack` | `pipeline/MC_hunt_start_fails*` |
| 3, 5 | a truncation leaves the recovery marker before its first beacon and copies the one good beacon first (`writeTruncatedFrontier`) | `InterruptedTruncationFrontierTest` | `commit/MC_hunt_truncate_kill`, `commit/MC_hunt_truncate` |
| 4 | a recovery writes every record that a tail log names again and forces them, before a beacon and before the resource accepts a commit (`rewriteUnprovenRecords`) | `RevisionRecordsAfterFailedForceTest`, `FailedRecoveryConformanceTest` | `commit/MC_hunt_failed_force` |
| known, both triggers | a call that waits claims a part that no thread has taken and runs it; it gives up on a thread that has ended or stands still (clauses 2 and 3) | `CommitThreadLossTest.aCommitAfterAFailedSubmissionEnds`, `BackgroundCommitTest`, `BackgroundCommitFailureConformanceTest` | `pipeline/MC_live_*` |
| 6 | the thread that writes the flush encodes every page that no serializer has taken, and gives up on one that stands still ([TXN-708](../../spec/TXN-transactions-durability.md#txn-708--a-background-flush-depends-on-no-serializer-thread)) | `CommitThreadLossTest.aDeadSerializerDoesNotKeepTheWriter`, `FlushSerializerLossTest` | `flush/MC_live_serializer_dies` |
| the thread that writes a flush is lost before it starts | the call that waits for the flush writes it (TXN-708 clause 4) | `FlushWriterThreadLossTest` | `flush/MC_live_writer_dies` |
| lost flushes of idle writers hold every place of the queue | a writer that gets no place writes its flush itself (TXN-708 clause 4) | `FlushWriterThreadLossTest.aWriterDoesNotFailForThePlacesOfLostFlushes` | none: the model has one writer |
| 7 | a bulk load holds the automatic commit back until its last record (`JsonNodeTrxImpl.runBulkLoad`, TXN-309) | `ParallelBulkImportAutoCommitTest` | `pipeline/MC_hunt_kept_handle` |
| 8 | an early page stays in memory while the predecessor is hardened (`isPredecessorUnpublished`, asked once per revision) | `SuccessorOfHardeningCommitTest` | `pipeline/MC_hunt_early_pages` |
| 11 | a call that waits asks one question, whether the thread ended inside the part (`BackgroundCommit.isAbandoned`, TXN-707 clause 3) | `BackgroundCommitTest` | `pipeline/MC_hunt_finished_given_up` |
| 12 | giving up names the step whose time has run out and does nothing if the part has left it (`BackgroundCommit.giveUp`) | `BackgroundCommitTest.aPartThatGoesOnAsItsTimeRunsOutIsNotGivenUp` | `pipeline/MC_hunt_late_given_up`, `pipeline/MC_hunt_next_step_given_up` |
| 13 | an early page waits until the revision before it is published, not only until its hardening has ended | `SuccessorOfHardeningCommitTest.aPageHandedOverAfterAFailedHardeningStaysInMemory` | `pipeline/MC_hunt_early_after_failure` |
| 9 | a `revertTo` that fails leaves a writer that can only be rolled back | `FailedRevertConformanceTest` | not modelled |
| 10 | a truncation drops the path summaries of the resource, and one that is loaded late is stored under the ended cache identity | `PathSummaryAfterTruncationPropertyTest`, `TruncationAgainstOpeningReaderTest` | the caches of `truncate` stand for all: `MC_hunt_keys_off` |

A `revertTo` that copies removed content, the third suspicion, is the violation of `truncate/MC_hunt_revert`. Repair 1 closes
it: `TruncationAgainstOpeningReaderTest.aRevertCopiesTheReissuedRevision`.

What the repairs cost is counted in [cost](cost/README.md): reads and commits do no more than before.

`pipeline` and `flush` did not have a thread that is lost inside its work. That case was added, since the repairs give up
on such a thread: `MC_repaired_lost_inside*` and `MC_repaired_stands*` have no violation. Taking out the fence of a
given-up hardening violates `GivenUpStaysAway`, and letting the close free the pages while a serializer is inside violates
`FreedAfterWorkers`. The executions of all models were recorded again on the repaired code; all 53 are explained.

## Steps of the commit pipeline

Findings 11 and 12 were hidden because `pipeline` made one step of two. Every place where it did was compared with the
code. Split were those where another thread can look or act in between:

| One step before | Steps now | What the finer model shows |
|---|---|---|
| a part ends and gives its slot back | `Finish`, `Release` | finding 11 |
| a waiting call sees that a thread is lost and gives it up, for good | `LookFinished`, `LookLost` or `LookLate`, `GiveUp`, `ReportFailure` | findings 11 and 12 |
| the beacons are forced and the revision counts as durable | `Harden`, `CommitPoint` | nothing: a part that was given up in between publishes nothing |
| the revision is published and its pending root goes | `Publish`, `ClearRoot` | finding 13 |
| a hardening fails: fence, recovery marker, end of the writer | `Harden`, `ClearRoot`, `CloseWriter`, `Marker`, `Record`, `FenceUnknown` | finding 13 |

Left as one step, because nobody can look in between:

- `Submit` stores the task and starts its thread: the task is visible from the first moment, and a start that fails is a case.
- `Take` and `Help` claim the part: that is one compare-and-set; who loses it does nothing.
- `Phase1` writes the pages, makes the pending root known and begins the next revision, all in the thread that holds the
  lock of the transaction, before there is a part.
- `Acquire`: the code takes the slot, gives it back and takes it again. Only calls of the same transaction want it, and
  they need its lock.
- `ReportFailure` for a thread that has died: root, storage writer, slot and fence. The other thread is gone, and the lock is held.
- `CloseTrx` and `NewWriter`: who becomes the next writer is the subject of `truncate`.
- `Harden` is the whole protocol of the files: that is the model `commit`.

## What `truncateTo` does now

`NodeStorageEngineWriter.truncateTo(revision)`, after the pending flush has ended and the history was retired:

1. It refuses an unsupported backend, a target it cannot read, and a user reader that is open above the target. Nothing has
   changed. From the last check on no reader opens a removed revision until the truncation ends.
2. It publishes a fresh incarnation id, durably. The history is still the old one.
3. It leaves the recovery marker, copies the one good beacon over the other if they differ, and writes both beacons for the
   target with the ordinary protocol. If any part of that fails, the history is in doubt: the resource is fenced until it
   is reopened, and the marker stays.
4. When that write has returned, the truncation has happened. `endRemovedRevisions` then runs each of its steps whatever
   became of the others: publish the head, forget the index catalogues after the target, shorten the files, clear the page
   caches, wait for a root that is still being loaded and remove it, start a new cache identity, clear the record snapshot, spilled writes,
   durable read pages, path-class records, decoded projections and page-skip marks, remove diff files, truncate the derived indexes.
5. If all steps ran, the marker is removed. A step that fails is logged and leaves it, so that the next admitted writer
   removes what is left; the call returns. An `Error` still propagates, after all steps have run.

## Not covered

- Two beacons torn by the same power failure, damaged bytes under an intact checksum, a device that ignores a force.
- More than one failed operation in one history, and a tail log with more than two entries in the search. The
  recorded executions use the real 16.
- Storage backends other than `FILE_CHANNEL` with the preallocated profile. Tests of the repairs run on `MEMORY_MAPPED` too.
- A `revertTo` that fails half way (finding 9): tested, not modelled.
- The index catalogue, difference files, post-commit hooks and the derived indexes; removal, rename and
  replacement of a resource; history pruning.
- Traces of a thread that dies inside its work. The models have the case; on the code side it is tested by
  `BackgroundCommitTest`, `BackgroundCommitFailureConformanceTest` and `FlushSerializerLossTest`.

## Decisions

- **Two beacons torn at once are excluded.** The price: a device that tears two sectors in one power failure
  is not covered by any result here.
- **A truncation refuses open readers above its target.** The other way is to wait for them; its price is that a reader
  that is never closed blocks the truncation for ever.
- **The marker's directory entry is not forced in a truncation.** A power failure may lose it. That is safe, because then the forced beacons
  decide. Forcing it would cost a truncation one more sync.
- **An early page waits in memory while the predecessor is hardened** (finding 8). The price is that memory, for as long as
  the sync runs. The other way, to wait for the sync, would make the writer stand still.
- **A bulk load does not commit in between** (finding 7), also with `KEEP_OPEN_ASYNC_COMMIT`. The price: a load is one revision, and
  a crash loses it whole. Its pages go to the disk on the way, in storage epochs. The other way, durable parts, would publish
  documents whose open containers have no links to their children.
- **A failed bulk load or `revertTo` leaves a writer that can only be rolled back.** The other way, to undo the half step in
  memory, needs a copy of the state before every such call.
- **Recovery forces the records once more** (finding 4), only if the frontier is unsettled. The other way is to
  remember on disk which records were forced; that would be a new byte.
- **The faulty configurations stay** (`MC_hunt_start_fails*`, `MC_live_*`). They show that the models still find the
  repaired faults, each with its repair taken out. The price: they describe code that no longer exists.

## Run it again

The tools are `tla2tools.jar` and `CommunityModules-deps.jar`, for example from the `lib` directory of
Specula 1.7.1, in the directory `TLA2TOOLS`.

```bash
docs/model-checking/harness/check-models.sh           # all models, about ten minutes, at most 6 GB
docs/model-checking/harness/check-traces.sh           # the recorded executions

SIRIX_MODEL_TRACES="$(mktemp -d)" ./gradlew :sirix-core:test --tests '*ModelTraceTest'
```
