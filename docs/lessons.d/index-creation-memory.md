---
kind: row
---
| A bound on the pages of the intent log did not hold for a new index, because the build kept all its leaves to itself until the last one was made. A test compared store sizes by the length of a file that grows in steps of 8 MiB. | Hand work over in parts while it is made; a bound sees only what has been handed over. Measure memory at the peak, not after the operation, and sizes in the unit that can change. | [Index creation](postmortems/index-creation-memory.md), `IndexCreationMemoryBoundTest` |
