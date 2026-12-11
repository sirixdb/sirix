---
kind: row
---
| A shortcut trusted an order-insensitive aggregate (equal node hash, skip the subtree) whose inputs did not all carry a position, and its equivalence tests never generated a move or a rename. Namespace renames also added a delta to a lazily recomputed hash after overflow decoding. | Test every "equal summary means equal content" shortcut against the slow path for each operation kind of the write API, including inline and overflow records after reopening; specify which fields the summary covers and distinguish stored from lazily computed hashes before applying a delta. | [Rolling hash](postmortems/rolling-hash-position-blind-own-hashes.md), `HashedDiffEditSequenceTest`, `XmlHashedDiffSubtreeAggregateTest` |
