---
kind: row
---
| Imports began to move nodes that they had removed and inserted before, and met a move that forgot the index entry of a value at the document root. The comparison of index and scan joined all entries into one set and did not see that a node had two. | When a caller changes to another operation, test that operation against a full scan at every place the caller can reach, the document root included. Compare the number of index entries, not only the set of nodes. | [JSON root value move](postmortems/json-root-value-move-index.md), `JsonMoveIndexTest` |
