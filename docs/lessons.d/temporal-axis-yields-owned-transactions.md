---
kind: row
---
| `VersionedDocWorkloadBenchmark.w4FieldHistoryAxis` dropped the transactions `AllTimeAxis` handed it, 5,001 per call, so the session's 65,536 revision-epoch slots ran out on the fourteenth call and the benchmark never finished a trial; no smoke ran it more than once. | A temporal axis's transactions belong to its caller: close each one it yields. Smoke-run a benchmark for more calls than the session's per-call resources (epoch slots, file handles, pinned frames) can cover, not once. | [Field-history benchmark](postmortems/2026-12-09-field-history-benchmark-open-transactions.md), `NightlyReadBenchmarksSmoke` |
