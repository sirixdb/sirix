# Model checking: readers against the removal of pages from memory

Seven small TLA+ models of the page caches, guards and frames, checked with TLC, compared with traces of
the real classes. Three faults were found and reproduced by tests on the unchanged code.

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
| Guards of a HOT leaf | `MC_hunt_guards_hot_evict` | 1,137 until the error | **violated: F3** |
| | `MC_hunt_guards_hot_retire` | 1,137 until the error | **violated: F3** |
| | `MC_guards_hot_repaired` | 15,674,559 | no error with the proposed repair |
| | `MC_guards_hot_repaired_live` | 31,837 | progress holds with the repair |
| Read without a guard | `MC_stamp` | 514,425 | no error |
| Frame slots, two classes | `MC_slots` | 2,181,051 | no error |
| Frame slots and shutdown | `MC_slots_shutdown` | 3,251,303 | no error |
| Waiting for a slot | `MC_slots_live` | 1,873 | progress holds |
| One cache key: load, eviction, take-over, clear | `MC_cache_no_sweep` | 3,674,651 | no error |
| | `MC_cache_live` | 147,839 | progress holds |
| The same with a resource sweep | `MC_hunt_cache_sweep` | 328 until the error | **violated: F1** |
| | `MC_cache_sweep_repaired` | 3,674,651 | no error with the proposed repair |
| Combining fragments, two pages | `MC_fragments` | 6,685 | no error |
| Combining fragments, one page | `MC_fragments_same_key` | 843 | no error |
| | `MC_fragments_live` | 1,482 | progress holds |
| Budget of overflow values | `MC_overflow` | 24,811,478 | no error |
| Closing a session during a read | `MC_hunt_close_steal` | 355 until the error | **violated: F2** |
| | `MC_hunt_close_leak` | 333 until the error | **violated: F2** |
| | `MC_close_coordinated` | 1,757 | no error when the close waits for the running move |

Every run without an error covered all states within its bounds; the bounds are in the configurations.
`MC_*_never` must be violated: they show that the premise of a property is reached.

## Not covered

- The hardware memory model. TLC interleaves sequentially consistent steps; that the fences of the
  stamps are enough on x86 and Arm is an assumption.
- More threads, pages and operations than the bounds; two cache keys that share a load lock; the FIFO
  and the clock over many pages.
- Traces: 77 % of the operations, see [trace-coverage.md](trace-coverage.md). The transfer of a frame
  beside an optimistic read, shutdown and a refused release are checked in the models only.
- `Databases.shutdown` and the removal of a whole database while readers run; the close of a session
  beside a writer; the close of a session has no progress property, because it waits for nobody.
- `HOTMiniPageCache` and `HOTLookupCache`: read, not modelled.
- The path by which F3 could write a wrong index entry to disk was read, not reproduced.
- Commit and recovery: the target of another session.

## Decisions

| Decision | Price of the other choice |
|---|---|
| The failing tests are enabled, so the build is red until the repairs | disabled tests keep it green, and the faults are easily forgotten |
| The hunt for a wrong answer after a session close runs 2,000 closes by default and more with `-Dsirix.sessionClose.rounds` | about 40 seconds in every build for a consequence of a fault that a faster test already shows |
| The harness lives here, not among the tests | it would be compiled with them, but would have to run and be maintained in every build |
| Write-ups in `docs/postmortems` and lessons come with the repairs | one now would describe a repair that nobody has chosen |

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
