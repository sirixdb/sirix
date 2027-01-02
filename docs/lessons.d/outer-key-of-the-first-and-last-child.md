---
kind: row
---
| A check of an insert judged each child by its two edges, the pairs of a last key and the next first key. The first child has no edge in front and the last none behind, so their outer keys were never judged, and a last child whose last key the node led elsewhere was taken. | A rule about every element that is checked pair by pair leaves the two ends out. Write the test of the first and of the last element from the rule itself, with a case that is wrong only there, and run the mutation analysis of new checking code before the push, not after it. | [Outer key of the first and last child](postmortems/outer-key-of-the-first-and-last-child.md), `HOTKeptChildComparisonTest` |
