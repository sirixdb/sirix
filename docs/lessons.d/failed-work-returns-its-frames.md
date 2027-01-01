---
kind: row
---
| A failed parallel import and a commit repeated after a late failure each kept page frames until the process ended ([write-up](postmortems/failed-work-keeps-page-frames.md)). The tests of both failures asked for answers and revisions, never for memory. | A page has one owner at every moment, also between its creation and the hand-over; whoever creates it returns it when the hand-over does not happen. A test of a failed operation ends with empty caches and the count of frames it started with. | `HeldFrames`, used by `FailedImportMemoryTest` and `FailedPageWriteRetryTest` |
