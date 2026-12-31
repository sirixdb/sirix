# Model checking: readers against the removal of pages from memory

Eleven small TLA+ models of the page caches, guards, frames and closes, checked with TLC, compared with
traces of the real classes. Five faults were found and reproduced by tests on the unchanged code. Three
are repaired; two are open, and their tests fail in this branch.

- [bug-report.md](bug-report.md), [findings.json](findings.json): the findings, in the order of their harm
- [modeling-brief.md](modeling-brief.md): scenarios, properties and the requirements they state
- [spec/](spec): the models (`*.tla`), their configurations (`MC_*`) and the trace specs (`Trace_*`)
- [harness/](harness), [traces/](traces), [trace-coverage.md](trace-coverage.md): real traces and what they cover
- [changelog.md](changelog.md): what traces and counterexamples changed in the models

## Results

| Scenario | Configuration | Distinct states | Result |
|---|---|---|---|
| Guards of a record page | `MC_guards_record` | 18,171,403 | no error |
| | `MC_guards_record_live` | 35,083 | progress holds |
| Guards of a HOT leaf | `MC_hunt_guards_hot_evict` | 1,137 until the error | **violated: F3**, the code before the repair |
| | `MC_hunt_guards_hot_retire` | 1,137 until the error | **violated: F3**, the code before the repair |
| | `MC_guards_hot_repaired` | 15,674,559 | no error, the code now |
| | `MC_guards_hot_repaired_live` | 31,837 | progress holds |
| Read without a guard | `MC_stamp` | 514,425 | no error |
| Frame slots, two classes | `MC_slots` | 2,181,051 | no error |
| Frame slots and shutdown | `MC_slots_shutdown` | 3,251,303 | no error |
| Waiting for a slot | `MC_slots_live` | 1,873 | progress holds |
| One cache key: load, eviction, take-over, clear | `MC_cache_no_sweep` | 3,674,651 | no error |
| | `MC_cache_live` | 147,839 | progress holds |
| The same with a resource sweep | `MC_hunt_cache_sweep` | 328 until the error | **violated: F1**, the code before the repair |
| | `MC_cache_sweep_repaired` | 3,674,651 | no error, the code now |
| Combining fragments, two pages | `MC_fragments` | 6,685 | no error |
| Combining fragments, one page | `MC_fragments_same_key` | 843 | no error |
| | `MC_fragments_live` | 1,482 | progress holds |
| Budget of overflow values | `MC_overflow` | 24,811,478 | no error |
| Closing a session during a read | `MC_close` | 27,471 | no error, the code now |
| | `MC_close_live` | 6,591 | progress holds |
| | `MC_hunt_close_steal` | 547 until the error | **violated: F2**, without the exchange |
| | `MC_hunt_close_leak` | 293 until the error | **violated: F2**, without the look at the latch |
| | `MC_hunt_close_null` | 225 until the error | **violated: F2**, without the exchange: the close fails |
| Removing a database under readers | `MC_removal` | 131,281 | no error |
| | `MC_removal_live` | 5,170 | progress holds |
| | `MC_hunt_removal_id` | 57 until the error | violated on purpose: only fresh database ids protect |
| Closing a session during a change | `MC_hunt_writer_foreign` | 131 until the error | **violated: F4**, open |
| | `MC_hunt_writer_neighbour` | 308 until the error | **violated: F4**, open |
| | `MC_writer_commit` | 3,028 | no error: a commit is not torn |
| | `MC_writer_locked` | 4,168 | no error with the proposed repair |
| | `MC_writer_locked_live` | 781 | progress holds with it |
| `HOTMiniPageCache` | `MC_hunt_mini_sweep` | 650 until the error | **violated: F5**, open |
| | `MC_mini_code` | 270,612 | no other error in the code now |
| | `MC_mini` | 246,375 | no error with the proposed repair |
| | `MC_mini_live` | 1,701 | progress holds with it |
| | `MC_hunt_mini_generation` | 68 until the error | violated on purpose: the generation is needed |
| `HOTLookupCache` | `MC_lookup` | 232,871 | no error |
| | `MC_lookup_quiet` | 14,551 | no error, no old answer served when no lookup overlaps the truncation |
| | `MC_hunt_lookup_fence` | 2,382 until the error | violated on purpose: the fence is needed (store buffers are modelled) |
| | `MC_hunt_lookup_again` | 2,397 until the error | violated on purpose: the second look is needed |

`Databases.shutdown` closes every session as in `SessionClose` and frees no page: the caches stay warm.

Every run without an error covered all states within its bounds; the bounds are in the configurations.
`MC_*_never` must be violated: they show that the premise of a property is reached.

## Not covered

- The hardware memory model. TLC interleaves sequentially consistent steps; that the fences of the
  stamps are enough on x86 and Arm is an assumption.
- More threads, pages and operations than the bounds; two cache keys that share a load lock; the FIFO
  and the clock over many pages.
- Traces: 74 % of the operations, see [trace-coverage.md](trace-coverage.md). The transfer of a frame
  beside an optimistic read, shutdown and a refused release are checked in the models only.
- `DatabaseRemoval` takes the close of one session as one step; `SessionClose` has its steps. A copy of the
  files of a removed database, opened later in the same process, is not modelled.
- `WriterClose` has one writer, one other owner of frames and two frames. A writer whose changes run on
  other threads (bulk import, asynchronous commit) is not modelled.
- `HOTMiniPageCache`: promotion and the clock are in the model, its byte limits are not. `HOTLookupCache`:
  one key and two slots.
- The loss of index entries by a commit (F3) was shown with a pause in a copy of the class, not by the
  race alone.
- Commit and recovery: the target of another session.

## Decisions

| Decision | Price of the other choice |
|---|---|
| The two tests of F4 and F5 are enabled, so the build of this branch is red until they are repaired; the branch with the repairs of F1 to F3 does not have them | disabled tests keep it green, and the faults are easily forgotten |
| The hunt for a wrong answer after a session close runs 2,000 closes by default and more with `-Dsirix.sessionClose.rounds` | about 40 seconds in every build for a consequence of a fault that a faster test already shows |
| The search for damage in another database (F4) runs only with `-Dsirix.sessionClose.neighbourSeconds` | minutes in every build for a consequence that `SessionCloseDuringWriteTest` shows the cause of in a second |
| The harness lives here, not among the tests | it would be compiled with them, but would have to run and be maintained in every build |
| Write-ups in `docs/postmortems` and lessons come with the repairs, so F4 and F5 have none yet | one now would describe a repair that nobody has chosen |

## Run it

```bash
export TLA_TOOLS=/path/with/tla2tools.jar-and-CommunityModules-deps.jar   # TLC 1.8.0
cd docs/model-checking/reader-page-safety
HEAP=4g ./run_tlc.sh MC_stamp MC_hunt_cache_sweep   # any MC_* configurations
./validate_traces.sh traces                         # the committed traces
harness/run.sh "$SIRIX_CORE_TEST_CLASSPATH" /tmp/new-traces 100 7   # new ones: traces per file, seed
```

`MC_overflow`, `MC_guards_record` and `MC_guards_hot_repaired` take several minutes and 3 to 5 GB; the
scripts delete TLC's state files.
