---
kind: row
---
| A truncation left the recovery marker only when its beacon write failed. A killed process reports no failure. | Say what must be recovered before the first write that makes it necessary, never in the handler of its failure: a killed process runs no handler. Test crash sequences with two events, the second one in what follows the first. | [Truncation of a killed process](postmortems/2026-12-truncation-frontier-not-settled.md), `InterruptedTruncationFrontierTest` |
