---
kind: row
---
| An index whose build failed stayed in the catalogue; the next commit stored it, and no transaction that writes could be opened after that. The tests of refused definitions ended at the exception. | A test of a refusal goes on: commit, open a new transaction, write, and do the same after a new start. What a failed operation left behind shows only there. | [Write-up](postmortems/index-that-could-not-be-created.md), `FailedIndexCreationTest` |
