---
kind: row
---
| A sweep looked a cached page up, retired it and removed its key; a page loaded in between was unmapped and never freed. The same fault had been repaired in two other places before. | Unmap and retire in one step (`removeAndGet`, then `retire`). When a race is repaired, search for the same call sequence everywhere before closing it. | [The sweep that lost a loaded page](postmortems/cache-sweep-lost-a-loaded-page.md), `ResourceSweepRacingLoadTest` |
