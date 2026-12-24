---
kind: row
---
| A loader followed stored links with a cursor whose `moveTo` answers `false` for an unreadable record, and ignored that answer: the cursor stayed where it was, so a node became its own neighbour (an endless load) or the whole summary was taken for empty and cached. | A link that is stored must resolve; while loading a structure, treat an unanswered link as a storage failure, never as the end of the structure, and publish to a cache only after the load finished. Test a load with each link kind damaged in turn, both as an absent record and as a failing read. | [Path-summary load write-up](postmortems/path-summary-load-failure.md), `PathSummaryLoadFailureTest` |
