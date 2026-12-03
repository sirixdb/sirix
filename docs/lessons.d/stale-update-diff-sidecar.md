---
kind: row
---
| A cache file was named after revision numbers and carried nothing else, while `truncateTo` reissues those numbers over different content; the suites for the cache and for the truncate never crossed. | A cache keyed by reissuable identifiers must store the identity of the epoch that produced it, and the reader must refuse a foreign one and recompute. When one operation redraws an epoch identifier, enumerate every file and cache derived from the old epoch in the same change. Cross the two suites: assert what a reader serves after the destructive operation, not only what the operation removed. | [Stale update-diff sidecar](postmortems/stale-update-diff-sidecar.md), `JsonDiffSidecarIdentityTest`, `JsonDiffSidecarIdentityWorkBudgetTest` |
