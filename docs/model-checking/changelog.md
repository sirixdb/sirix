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
| `flush` | the coordinator may claim the task although the submission failed | reading `cancelEnqueuedAsyncSnapshotWrite` | none |

Configurations: `MC` is the present code without the faults that break it; `MC_hunt_*` and `MC_live_*`
each look for one violation; `MC_repaired*` hold the proposed repairs and have to be free of violations.
