---
kind: row
---
| The history copy replays commits without calling `revertTo`, so the last-revert revision, added to the commit path later, never reached a copy. | When a commit gains metadata, list every path that produces commits (writer, replay, copy, restore, import) and compare that metadata between source and result in a test of each. When a copy starts in the middle of a history, name the older states by the revision that first shows them, never all by one number. | [History copy and the last-revert revision](postmortems/2026-12-history-copy-drops-last-revert.md), `HistoryCopyLastRevertConformanceTest` |
