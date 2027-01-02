---
kind: row
---
| Fields for long lists were added to the object that every index lookup creates, and short lookups allocated four times as much. The budget tests covered only the lists that had changed. | Keep the state of a rare case in an object of its own that the rare case creates, and give the common case beside a changed one a budget test too. | [Write-up](postmortems/lookup-of-a-short-list-paid-for-long-ones.md), `LongPostingListAllocationBudgetTest.lookupsOfShortListsPayNothingForLongOnes` |
