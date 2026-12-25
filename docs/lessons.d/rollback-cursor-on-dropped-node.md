---
kind: row
---
| A rollback ignored that its cursor could not return to a node that no longer existed, so the cursor stayed on a released page. | When a transaction changes its storage engine, no reader may stay bound to the old one: either the move succeeds or the cursor goes to the document node. | [Rollback cursor](postmortems/rollback-cursor-on-dropped-node.md), `CursorDeweyIdTest` |
