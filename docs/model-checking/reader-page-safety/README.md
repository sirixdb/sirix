# Model checking: readers against the removal of pages from memory

Twelve small TLA+ models of the page caches, guards, frames and closes, checked with TLC, compared with
traces of the real classes. Five faults were found and reproduced by tests on the unchanged code. All
five are repaired in this branch, and their tests are regression tests now.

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
| Closing a session during a change | `MC_hunt_writer_foreign` | 131 until the error | **violated: F4**, the code before the repair |
| | `MC_hunt_writer_neighbour` | 308 until the error | **violated: F4**, the code before the repair |
| | `MC_writer_commit` | 3,028 | no error: a commit is not torn |
| | `MC_writer_locked` | 4,168 | no error with a lock around each change |
| | `MC_writer_locked_live` | 781 | progress holds with it |
| Every writer has the lock: single changes, loads, commits, background commits, a timed commit, a load whose input stalls, a close that is refused or times out and is repeated | `MC_gate` | 4,712,221 | no error, the code now |
| | `MC_gate_live` | 802,978 | the close ends, also beside a writer that never stops or an input that stalls for good |
| | `MC_hunt_gate_change` | 910 until the error | **violated: F4**, without the lock |
| | `MC_hunt_gate_load` | 902 until the error | violated on purpose: a load needs the lock too |
| | `MC_hunt_gate_depth` | 4,478 until the error | violated on purpose: what a change calls must not end it |
| | `MC_hunt_gate_background` | 4,205 until the error | violated on purpose: the close has to wait for the pages of a background commit |
| | `MC_hunt_gate_starve` | 32,410 until the error | violated on purpose: without a turn for the waiting thread the close may never end |
| | `MC_hunt_gate_stall` | 24,563 until the error | violated on purpose: a load that keeps the lock while its input stalls holds up the close for good |
| | `MC_hunt_gate_half` | 3,213 until the error | violated on purpose: if the load gave the lock to anybody, a timed commit would store half a subtree |
| The locks of a close, a truncation, a commit, its background part and the maintainer of derived indexes, in their order | `MC_order` | 9,436 | no error, the code now |
| | `MC_order_live` | 5,912 | each call ends, also if a background part is never started or stands still |
| | `MC_hunt_order_part_gate` | 2,641 until the error | violated on purpose: if the background part took the lock of the transaction, a close would wait for ever |
| | `MC_hunt_order_claim` | 3,473 until the error | violated on purpose: a part that no thread starts has to be run by the thread that waits for it |
| | `MC_hunt_order_give_up` | 4,982 until the error | violated on purpose: a part that stands still has to be given up |
| `HOTMiniPageCache` | `MC_hunt_mini_sweep` | 650 until the error | **violated: F5**, the code before the repair |
| | `MC_mini_code` | 270,612 | no other error in the code before the repair |
| | `MC_mini` | 246,375 | no error, the code now |
| | `MC_mini_live` | 1,701 | progress holds |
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
- Traces: 72 % of the operations, see [trace-coverage.md](trace-coverage.md). The transfer of a frame
  beside an optimistic read, shutdown and a refused release are checked in the models only.
- `DatabaseRemoval` takes the close of one session as one step; `SessionClose` has its steps. A copy of the
  files of a removed database, opened later in the same process, is not modelled.
- `WriterGate` has one writer, one other owner of frames, two frames, loads of two records and one timeout.
  The threads of the parallel bulk import are not in it: they parse and write no page of the transaction.
  Its `Await` stands for the wait for the workers of a background commit, not for their steps.
- `GateOrder` takes each lock in one step and has no traces of its own; `CloseTruncateCommitInterlockTest`
  holds the code in each step of the background part instead.
- Code that writes through the `StorageEngineWriter` of a transaction without `runLocked`: no lock sees it.
- `HOTMiniPageCache`: promotion and the clock are in the model, its byte limits are not. `HOTLookupCache`:
  one key and two slots.
- The loss of index entries by a commit (F3) was shown with a pause in a copy of the class, not by the
  race alone.
- Commit and recovery: the target of another session.

## Decisions

| Decision | Price of the other choice |
|---|---|
| A close waits for the change in progress at most for the close timeout and then fails (TXN-506) | without a limit a shutdown would hang behind a long import |
| A thread that waits for the lock looks again after 5 µs to 1 ms, instead of being woken | waking needs a second atomic instruction at the end of every change |
| A load gives way only between two records and only if somebody waits; a subtree insertion does not | a close would have to wait for a whole import, and timed commits too |
| While JSON from a URI makes a load wait, a close can go first and a commit cannot | a stalled connection would hold up the close; a commit would store half a subtree |
| `WriterClose` stays as the model of the code before the repair, `WriterGate` is the code now | one model with more switches, harder to read |
| The hunt for a wrong answer after a session close runs 2,000 closes by default and more with `-Dsirix.sessionClose.rounds` | about 40 seconds in every build for a consequence of a fault that a faster test already shows |
| The search for damage in another database (F4) runs only with `-Dsirix.sessionClose.neighbourSeconds` | minutes in every build for a consequence that `SessionCloseDuringWriteTest` shows the cause of in a second |
| The harness lives here, not among the tests | it would be compiled with them, but would have to run and be maintained in every build |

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
