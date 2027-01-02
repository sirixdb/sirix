---
section: Fixed
---
- **Clearing the index caches of a resource no longer leaves entries from before the sweep.** A lookup
  that ran beside the sweep could put them back into the cache for small index results. No wrong answer
  from this is known: the entries belong to pages that never change under their key
  ([write-up](docs/postmortems/mini-page-sweep-kept-old-entries.md)).
