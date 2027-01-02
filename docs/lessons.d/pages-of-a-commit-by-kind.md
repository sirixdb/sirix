---
kind: row
---
| A lookup of a name in a write transaction put the name page into the log, so commits wrote it unchanged. The budgets bounded totals, and a total hides one small page. | Bound the pages that a commit writes by kind, for a change of each sort and for a commit that changes none of it. A lookup in a write transaction must not take the path that prepares a page for a change. | [name-lookup-wrote-a-name-page](postmortems/name-lookup-wrote-a-name-page.md) |
