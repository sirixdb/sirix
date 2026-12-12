---
section: Fixed
---
- **A page load that the allocator refused could lose its cache entry or hang** — the loader ran
  inside the page cache's hash map, and relieving the refused allocation evicted from that same map
  on the same thread. The loaded page could then be missing from the cache while still counted in
  its weight, which kept its memory committed until the cache was cleared, and the loading thread
  could deadlock with a thread that was evicting. Loads now run under a per-key lock outside the map
  ([write-up](docs/postmortems/cache-load-relief-reentrancy.md)).
