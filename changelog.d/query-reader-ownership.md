---
section: Fixed
---
- **Queries no longer leave readers open or close a session other threads use.** `jn:valid-at` and
  `jn:open-bitemporal` kept a reader open when they refused a resource without valid time, groupings
  served from the valid-time index or a temporal aggregate kept some on every call, and
  `sdb:item-history` and vectorized filters kept them when they failed or matched nothing. So did
  `jn:first`, `jn:previous`, `jn:next`, `jn:last`, `jn:first-existing` and `jn:last-existing` when
  they could not read the node.
  The planner's statistics and a failing vectorized filter closed the shared resource session with
  every transaction on it. Each now closes exactly the readers it opened and does not
  return ([write-up](docs/postmortems/2026-12-24-query-reader-ownership.md), #1650).
