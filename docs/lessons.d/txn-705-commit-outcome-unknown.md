---
kind: row
---
| A failed commit force re-armed "dirty" so that close, the next pooled writer and a retried commit forced the file again, and the caller was told that the commit had failed. | Treat a failed durability barrier as a state of the file: record it where every later force must pass, refuse those forces, and report "unknown" instead of "failed". Test by failing each barrier, counting the barriers issued afterwards, and comparing a reopened store with what the caller was told, both after a process crash and after a power failure that empties the page cache. | [Commit force retried](postmortems/2026-12-commit-force-failure-retried.md), `UnknownCommitOutcomeConformanceTest`, `UnknownCommitOutcomeRecoveryTest` |
