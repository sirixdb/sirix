---
kind: row
---
| A loader that failed behind its first node left that node in the writer of its caller, who could commit it. The rule against it stood in the convenient entry `insertSubtreeAs...` and, for the loaders, in one special case only. | A rule about what may be committed belongs to everything that writes. List all callers of the writer and give each the rule. In a test of a failure, call `commit()` afterwards and compare what is stored; the exception alone proves nothing. | [Half a load](postmortems/2027-01-half-a-load-could-be-committed.md), `FailedLoadTest`, `XmlTopLevelHistoryPropertyTest` |
