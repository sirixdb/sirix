---
kind: row
---
| Vector indexes lost what a later commit inserted: their root page was not copied into the log, and the test asked only for a value of the first commit. | A test of a versioned index inserts in several commits and asks in each revision for the newest value and for the number of values. Every index page goes through the one function that copies it for a commit. | [Vectors of later commits](postmortems/vectors-of-later-commits.md), `VectorIndexLaterCommitTest`, `WholeFormatHistoryDifferentialTest` |
