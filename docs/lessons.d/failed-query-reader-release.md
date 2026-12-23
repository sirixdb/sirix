---
kind: row
---
| A failed shell query left its read transactions open, because its items owned them and nothing owned the items. Closing all of them would also have closed the executor's cursor, which changes no answer but silently drops later queries to the slow route. | Separate what a failed unit of work opened for itself from what it opened for its successors. Assert that successors keep their route, not only their results. | [Shell query failure recovery](postmortems/shell-query-failure-recovery.md#follow-up-read-transactions-of-a-failed-query), `FailedQueryReaderReleaseTest` |
