---
kind: row
---
| A shortcut trusted an order-insensitive aggregate (equal node hash, skip the subtree) whose inputs did not all carry a position, and its equivalence tests never generated a move or a rename. | Test every "equal summary means equal content" shortcut against the slow path for each operation kind of the write API, and specify which fields the summary covers before relying on it. | [Rolling hash](postmortems/rolling-hash-position-blind-own-hashes.md), `HashedDiffEditSequenceTest` |
