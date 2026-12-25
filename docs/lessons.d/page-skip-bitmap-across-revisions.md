---
kind: row
---
| A bitmap of the pages that hold a field was reused while the page count stayed the same, so a query missed records that a commit had added to an existing page. | A size, count or time is no proof that content is unchanged. Tie derived state to the incarnation and revision it was built from, and test it by asking, committing and asking again in one process. | [Page-skip write-up](postmortems/page-skip-bitmap-across-revisions.md), `PageSkipRevisionPropertyTest` |
