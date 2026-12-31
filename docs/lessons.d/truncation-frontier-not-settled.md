---
kind: row
---
| A truncation left the recovery marker when its beacon write failed, and trusted both beacon copies to be whole when it began. A killed process reports no failure, and a power failure before it had damaged one copy. | Say what must be recovered before the first write that makes it necessary, never in the handler of its failure: a killed process runs no handler. Before you overwrite one of two copies, make sure that the other one is good. Test crash sequences with two events, the second one in what follows the first. | [Interrupted truncation](postmortems/2026-12-truncation-frontier-not-settled.md), `InterruptedTruncationFrontierTest` |
