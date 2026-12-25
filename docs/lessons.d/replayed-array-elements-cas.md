---
kind: row
---
| A replayed revision left the elements of a renamed array under their old path in a CAS index over all paths, because only the array's record had changed. | A delta names the records that changed, not every key derived from them. For each derived key list the records it reads, and test a change of each one that leaves the others alone. | [Array elements in a replayed CAS index](postmortems/replayed-array-elements-lost-in-cas-index.md), `JsonIdentityReclassifiedValueTest`, `HistoryTransferPropertyTest` |
