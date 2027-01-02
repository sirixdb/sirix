---
kind: row
---
| A freshly loaded page was named in the reference that all transactions share before its loader held it, and a write transaction put its private pages there too. Whoever found a page without a cache entry retired it, so a reader was told that a stored path does not exist. | Publish a page only when it has an owner and a guard. Ask of each `setPage` who frees the page and who can see it from that moment on. | [A path summary page with two owners](postmortems/path-summary-page-of-two-owners.md), `RecordPageGuardOwnershipTest` |
