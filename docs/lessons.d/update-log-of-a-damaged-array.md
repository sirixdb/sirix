---
kind: row
---
| A loop over siblings ignored that the move to the next one had failed, and used up all memory. The walk up the ancestors ignored it too, and reported an index of the level the cursor never left. | Use the result of a cursor move as the condition, for every direction the same code walks, and ask the move itself rather than a getter that moves and discards the answer. After repairing a loss of data, use a resource that has already lost some: read, export and change it. | [Update log of a damaged array](postmortems/2026-12-25-update-log-of-a-damaged-array.md), `JsonDiffSerializerArrayPositionTest` |
