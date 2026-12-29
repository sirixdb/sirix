---
kind: row
---
| `xn:open` at a future point kept answering the revision of its first call after a commit. | Resolve a point in time to the revision it selects and cache by that, instead of caching by the point: re-checking a hit replaces the entry, and whatever the entry owns leaks. Test every point-in-time read twice on one store with a commit in between. | [XML point-in-time view](postmortems/2026-12-xml-open-future-point.md), `XmlCollectionQueryRegressionTest.aTimestampLookupFollowsLaterCommits`, `...aLookupByTimeCostsTheReadersOfALookupByRevisionNumber` |
