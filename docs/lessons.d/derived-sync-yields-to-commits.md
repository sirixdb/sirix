---
kind: row
---
| A background worker synced its file whenever its work was ready and met the sync of a user's commit. | Work that can wait gives way to work a user waits for. Let commits announce themselves in constant work, and let the worker wait for the commits it finds and for no later one, so that it cannot starve and needs no clock. Assert the order with held syncs, and name every caller that must end the wait. | [Derived sync write-up](postmortems/2026-12-derived-sync-meets-commit-sync.md), `DerivedMaintenanceYieldTest`, `CommitsInProgressPropertyTest` |
