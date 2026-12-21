---
kind: row
---
| A coordinator compensated a failed commit but returned the same success value as a complete commit; a cleanup exception also left it pending for shutdown. | Assert both what survives on disk and what the caller learns. Inject secondary cleanup faults, retry shutdown, and use publication-phase evidence before claiming compensation. | [Silent commit failure](postmortems/2026-12-transaction-commit-silent-failure.md), `TransactionImplTest`, `TransactionFailureConformanceTest` |
