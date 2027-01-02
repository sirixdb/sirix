---
kind: row
---
| The cursor of a writer reads a record in place. A change made the page grow, or the flush encoded the page in place, and the cursor read memory that held something else. Each place that read after a write was expected to move the cursor again; three walks did not. | Whoever gives memory back tells those who still read from it. A rule that every caller has to remember is broken by the next caller: two earlier faults had been repaired at the caller. To look for more of them, overwrite memory when it is given back and check the binding at each read, instead of comparing results. | [Growing page](postmortems/cursor-in-a-growing-page.md), [flushed page](postmortems/cursor-on-a-flushed-page.md), `WriterCursorInAGrowingPageTest` |
