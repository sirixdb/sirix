---
kind: row
---
| The sorted view of a projection read the old place of a record from the revision before, by a reader, in the middle of a transaction; with a background commit that revision is not published yet. | "The revision before" has two meanings in a pipeline: the one this transaction is based on, and the newest that a reader may open. Each place that opens the first needs the wait, also the one that usually runs at the commit, where the wait has been done. | [Write-up](postmortems/sorted-view-behind-background-commit.md), `SortedViewBehindPipelinedCommitTest` |
