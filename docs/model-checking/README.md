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

Seven faults and the one that was known. None is repaired here; all are on `main` (`266721b0`) too.

| | Finding | Harm | Requirement |
|---|---|---|---|
| 1 | A reader that is late for a truncation makes the next commit store removed records | acknowledged data lost, wrong answers, both silent | TXN-404, 302 |
| 2 | A second hardening takes an acknowledged revision back | acknowledged data lost, silent | TXN-703, 204 |
| 3 | Process stop in a truncation, a commit, a power failure | resource cannot be opened | TXN-604 |
| 4 | A failed force of the revisions file loses records | resource cannot be opened | TXN-705 |
| 5 | A truncation with one whole beacon | resource cannot be opened, or a third history | TXN-604, 404 |
| 6 | A lost serializer thread keeps the writer for ever | no writer until the process ends | TXN-504 |
| 7 | A parallel bulk import with automatic commits | always fails with an internal error | TXN-302 |
| known | A background commit waits for ever for a lost thread | hang; the model finds it, and a second trigger | TXN-703 |

## Scenarios and states

- `commit`: Explicit commit, crash at every write and force, a second crash in recovery, failed force, truncation.
- `flush`: Background flush of one writer, lost threads, rollback and close.
- `pipeline`: Background commit, failed or lost pool thread, the next writer.
- `publication`: Readers at every step of a commit, closing session, second process.
- `truncate`: Truncation and revert against readers and caches.

`MC` is the present code without the faults that break it, `MC_hunt_*` and `MC_live_*` look for one violation, and
`MC_repaired*` hold the proposed repairs.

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
| `flush/MC_live_serializer_dies` | Ends violated | 33 | 33 | 27 |
| `flush/MC_repaired` | no violation | 435 | 318 | 23 |
| `flush/MC_serializer_dies_safety` | no violation | 485 | 381 | 31 |
| `flush/MC` | no violation | 148 | 113 | 27 |
| `pipeline/MC_hunt_kept_handle` | RowsKept violated | 76 | 52 | 23 |
| `pipeline/MC_hunt_start_fails_harm` | KnownStaysKnown violated | 95 | 64 | 16 |
| `pipeline/MC_hunt_start_fails_head` | HeadMonotonic violated | 254 | 153 | 35 |
| `pipeline/MC_hunt_start_fails` | HardenedOnce violated | 54 | 38 | 12 |
| `pipeline/MC_live_start_fails` | Ends violated | 107 | 76 | 37 |
| `pipeline/MC_live_worker_dies_other_work` | no violation | 219 | 139 | 37 |
| `pipeline/MC_live_worker_dies` | Ends violated | 111 | 74 | 35 |
| `pipeline/MC_repaired_waits_other_work` | no violation | 2,360 | 1,170 | 41 |
| `pipeline/MC_repaired_waits` | no violation | 1,005 | 537 | 39 |
| `pipeline/MC_repaired` | no violation | 390 | 246 | 37 |
| `pipeline/MC` | no violation | 160 | 104 | 35 |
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

## Not covered

- Two beacons torn by the same power failure, damaged bytes under an intact checksum, a device that ignores a force.
- More than one failed operation in one history, and a tail log with more than two entries in the search. The
  recorded executions use the real 16.
- Storage backends other than `FILE_CHANNEL` with the preallocated profile.
- Overflow pages that the successor of an unhardened revision writes early (hypothesis H4), and a `revertTo` that fails
  half way (H7).
- The index catalogue, difference files, post-commit hooks and the derived indexes; removal, rename and
  replacement of a resource; history pruning.
- A thread that dies in the middle of a hardening or of a serialization. The models lose a thread before it takes its task.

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
- **No lesson, postmortem or changelog entry.** They belong to each repair, which knows the cause it removed.

No product code changed, so no allocation, work or format budget is affected.

## Run it again

The tools are `tla2tools.jar` and `CommunityModules-deps.jar`, for example from the `lib` directory of
Specular 1.7.1, in the directory `TLA2TOOLS`.

```bash
docs/model-checking/harness/check-models.sh           # all models, a few minutes, at most 6 GB
docs/model-checking/harness/check-traces.sh           # the recorded executions

SIRIX_MODEL_TRACES="$(mktemp -d)" ./gradlew :sirix-core:test --tests '*ModelTraceTest'
SIRIX_OPEN_FAULTS=true ./gradlew :sirix-core:test --tests '*TruncationAgainstOpeningReaderTest' \
  --tests '*CommitThreadLossTest' --tests '*InterruptedTruncationFrontierTest' \
  --tests '*RevisionRecordsAfterFailedForceTest' --tests '*ParallelBulkImportAutoCommitTest'
```
