---
kind: row
---
| A loop over keys called a method that takes `long...` with one key at a time. Whether the array for each key was really made depended on what the compiler inlined, so an unrelated change brought it back. | On a hot path call the method for a single value. Do not rely on the compiler to remove an object; count allocation once with and once without escape analysis, because each hides what the other shows. | [Write-up](postmortems/an-array-for-each-key-of-a-scan.md), `LongPostingListAllocationBudgetTest` |
