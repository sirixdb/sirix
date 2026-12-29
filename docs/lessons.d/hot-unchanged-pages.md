---
kind: row
---
| A writer copied pages into the transaction log on its way to a decision, and the commit took "is in the log" for "has changed"; the serializer then took "no changed entry" for "store everything". Every result was right, so no test saw it. | Decide on the stored pages and copy what the operation changes. Where a state means two things ("no dirty entry": new, or untouched), assert away the one that must not occur, and keep the harmless reading for the users who run without assertions. Assert which pages a commit writes, computed without the writer, next to what a reader gets. | [Unchanged HOT pages](postmortems/2026-12-hot-unchanged-pages-stored.md), `HOTUnchangedPageCommitTest`, `HOTUnchangedPagePropertyTest` |
