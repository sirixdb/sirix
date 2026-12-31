---
kind: row
---
| A library call hid a fork and a join: a parallel sort inside a commit waited forever for a lost pool thread, after the visible parallel stream had been repaired ([write-up](postmortems/bulk-index-sort-without-a-thread.md)). | Look for all calls that wait for a pool from the operation that must end, over the call graph and through the libraries, not over the text of the file with the first fault. | Run the operation with a common pool whose threads die with the task they have taken. |
