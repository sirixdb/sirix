---
kind: row
---
| A seek placed an absent key by the bits of sibling first keys. A multi-entry leaf can hold keys on both sides of the bit the seek decided by, so a sibling's first key did not say where its other keys lie, and stored keys were skipped. The oracle's writer-built tries had too few leaves to show it. | A reader relies only on invariants the writer keeps and the structural validator checks. An assumption about bits needs a requirement the writer is tested against. Compare seeks with a sorted reference on trees built by every writer path, with enough leaves, for every absent key. | [HOT bound and straddling leaves](postmortems/2026-12-hot-bound-straddling-leaf.md), `HOTTrieReaderStraddlingLeafBoundTest` |
