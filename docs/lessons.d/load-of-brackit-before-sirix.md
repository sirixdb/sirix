---
kind: row
---
| Brackit and Sirix both register a `jn:load` with three arguments in one table, and the first one is called. Which one came first depended on the class that the process used first. | Where static initialization fills a shared table, the order of the entries is an accident. Put them in order once all are there, by a rule that is written down. Test it in processes of their own, each with another beginning. | [Write-up](postmortems/load-of-brackit-before-sirix.md), `FunctionPrecedenceTest` |
