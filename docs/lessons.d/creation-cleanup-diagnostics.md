---
kind: row
---
| Cancellation broke the barriers needed for creation cleanup, and store translation dropped rollback failures attached to wrapper exceptions. | Temporarily clear cancellation during rollback and restore it on every exit; test combined primary and cleanup failures at each public creation boundary. | [Creation cleanup diagnostics](postmortems/2026-12-29-creation-cleanup-diagnostics.md), `DatabaseCreationFailureTest`, `StoreCreationFailureTest` |
