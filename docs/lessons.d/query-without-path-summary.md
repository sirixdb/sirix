---
kind: row
---
| The optimizer asked the path summary of a resource that has none, and every path through an array failed with an error. The 2 tests of this setting used paths without a step after an array. | A setting that takes a structure away is tested with the whole set of queries, not with one: run the same queries with and without it and compare. And follow the calls to the structure to their last caller, not to the first. A search that draws the settings at random finds it in minutes. | [Write-up](postmortems/query-without-path-summary.md), `PathSummaryOffTest` |
