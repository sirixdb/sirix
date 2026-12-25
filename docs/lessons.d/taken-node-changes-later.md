---
kind: row
---
| `getNode()` of a write transaction returned the object an edit had left under the cursor, which the next edit of that kind bound to another record. | What a cursor hands to a caller is a copy no edit can reach. Compare a taken node with a model of all its fields after further edits, with released page frames wiped. | [Taken node](postmortems/taken-node-changes-later.md), `CursorDeweyIdPropertyTest` |
