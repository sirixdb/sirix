---
kind: row
---
| The memory of a transaction was bounded by the entries of its log, but index leaves were kept outside that count, and one long operation asked for a flush only once. | A bound counts everything that is held, whoever holds it. Test it with the operation that changes stored pages, not only with the one that creates new ones, and inside one long operation. | [Large removal](postmortems/removal-memory.md), `RemovalMemoryBoundTest` |
