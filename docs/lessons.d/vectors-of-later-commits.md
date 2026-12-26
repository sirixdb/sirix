---
kind: row
---
| Vector indexes lost what a later commit inserted or deleted: their root page was not copied into the log, and the test asked only for a value of the first commit. | A test of a versioned index changes it in several commits and asks in each revision for the newest value and for the number of values. Every index page goes through the one function that copies it for a commit. Values written by position are counted up to the highest position, and a test uses numbers with gaps. | [Vectors of later commits](postmortems/2026-12-vectors-of-later-commits.md), `VectorIndexLaterCommitTest` |
