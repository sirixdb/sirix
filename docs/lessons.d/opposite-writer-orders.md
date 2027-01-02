---
kind: row
---
| Each update took its writer when it was applied, so two queries that named the same resources in opposite orders waited for each other until a timeout ended it. | Where the set of locks is known before, take all of them first and in one order that every caller derives alike; an order only one path keeps does not help against the others. Test it without a clock: hold the first lock, wait until the other thread waits, and check that it holds no later one. | [Write-up](postmortems/2027-01-opposite-writer-orders.md), `WriterOrderTest` |
