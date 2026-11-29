## Requirement-to-test table addendum

Prepared for the outer executor to include in the PR body.

| Requirement / invariant / error case | Test or acceptance check | Result |
| --- | --- | --- |
| TXN-908: bulk import spans at least eight storage epochs; JSON/XML ROLLING must improve under CONV-302/303 | `DescendantCountWriteBenchmark.bulkImport`, baseline arm, `model=JSON,XML`, `variant=rolling`, 1,500,000 items; `txn908_gate.py` retains all required cases and verdicts | **Planned / pending baseline arm.** On current main, both models exhaust the fixed 256 MiB `FrameSlotAllocator` during post-import hash reconstruction: exit 1, no measurement. JSON also fails with record-page / fragment caches reduced to 8 MiB / 4 MiB. Tracked as a [separate baseline bug](../../docs/postmortems/2026-11-txn908-baseline-memory.md). Later 2 GiB smoke runs completed, but do not establish CONV-302/303 acceptance. The eight-epoch workload and gate definition are unchanged; no timed run is recorded. |
