# What changed in the models, and why

The [README](README.md) has the results. Verdicts are those of TLC on the version after the change.

| Model | Change | Because of | Effect on the results |
|---|---|---|---|
| `commit` | a write that is cut short changes nothing where the new bytes equal the old | a first counterexample that no disk can produce | removed a false finding |
| `commit` | loading the revision index restores records that only the tail log holds | reading `FileChannelReader` | none |
| `commit` | two beacons torn by one power failure are excluded | a decision, see the [brief](modeling-brief.md) | without it every commit is at risk; the fault model of the project tears one write for each crash |
| `commit` | record before pages, recovery after an ordinary failure, the length of a cut file, forces at close, a rollback that removes the marker | 28 [recorded executions](harness/trace-coverage.md) | same verdicts, more states |
| `pipeline` | a queue that still holds a task gets no new thread | the source of `ForkJoinPool` and the test that hung | found the second trigger of the known hang |
| `pipeline` | the repair `Helped` | `Claimed` alone leaves the hang | the pair ends every wait in the model |
| `truncate` | a commit fills the caches and builds on the page that the cache holds | recorded executions | found that removed content is stored for good |
| `pipeline`, `flush` | a thread stands still or dies inside its work and is given up (`CanStand`, `CanDieInside`); the hardening has a first step whose failure is known | TXN-707 clause 3 and TXN-708 clause 3 promise an outcome for it | no violation; without the fence, or with a close that does not wait, one |
| `pipeline` | a waiting call may run the part in a trace; a failed hardening may be visible before its event | executions of the repaired code | explained |
| `pipeline` | in a trace the pool drops a task whose part the writer has taken over; no code reports that step | the execution `stands-before` | all 13 executions of `pipeline` and `flush` explained |
| `flush` | the coordinator may claim the task although the submission failed | reading `cancelEnqueuedAsyncSnapshotWrite` | none |
| `commit` | recovery writes the records of the ring again and forces them before a beacon; a truncation leaves the marker and copies the good beacon first | repairs of findings 3, 4 and 5 | no violation; taking one out brings its finding back |
| `commit` | recovery with an empty ring forces no record | executions of the repaired code: a truncation leaves no ring | none; the model had been too kind |
| `truncate` | admission, registration and refusal are separate steps; the cache identity is part of the keys; one truncation in `MC_repaired`, two in `MC_repaired_wide`, progress in a run of its own | repair of finding 1 | no violation; without the fence or without the identity, one |
| `pipeline` | pages that a writer writes before its commit (`EarlyPages`, `EarlyWaits`) | hypothesis H4 | found finding 8 |
| `flush` | a writer learns of a failed flush at its next insert, before the permit is back | the execution `write-fails`, recorded again | none |
| `flush` | the thread that writes the flush dies before it takes the task (`MaxCoordDeath`); the waiting foreground takes it over (`TakeOver`) | TXN-708 clause 4 | no violation; without the takeover the writer never ends |
| `flush` | in a trace the thread that writes the flush may be lost; a writer without a place in the queue writes its flush itself, which is a `Claim` that comes at once | the executions `coordinator-dies` and `no-place` of the repaired code | all 8 executions explained, by TLC and by `FlushTraceTest`; the model itself is unchanged |
| `pipeline` | the end of a part, the return of its slot, each look of a waiting call, giving up, and the steps after a hardening are steps of their own (`LookOnce`, `GiveUpChecks`, `EarlyPublished`); an early page counts as harm for a revision that the beacons may name | case 16 of the [loss search](../../LOSS-SEARCH.md), which the model could not show; see [the list](README.md#steps-of-the-commit-pipeline) | found findings 12 and 13; with the old rule finding 11 |
| `pipeline` | a thread may be lost between the end of its part and the return of its slot (`SlotLost`) | the finer steps allow it | no violation: the calls fail after the stall time and the close releases the writer |
| `pipeline` | the end of a part is an event; two executions in which the part goes on while a call gives it up | findings 11 and 12 | all 9 executions explained |

Configurations: `MC` is the code without the faults that break it; `MC_hunt_*` and `MC_live_*`
each look for one violation, with the repair taken out; `MC_repaired*` are the present code and have to be free of violations.
