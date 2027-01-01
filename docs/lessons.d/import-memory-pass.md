---
kind: row
---
| The bound of the intent log was checked where a record is inserted. A pass that changes all pages again without an insert kept them all in memory. | Whoever changes pages in a loop over a document asks for a flush in that loop. Count what is held at the end of each step of an operation, for two sizes, and not only during its main loop. | [Import](postmortems/import-memory-pass.md), `ImportMemoryBoundTest` |
| A walk in postorder read each child again to add up its parent; on a written page every read decodes the page. | Carry the sums of visited children upwards, one entry per level. | same |
