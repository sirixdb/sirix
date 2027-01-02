---
section: Fixed
---
- **A commit no longer walks the whole cache of index leaves for a leaf that a split made.** Before a
  write transaction frees the memory of an index leaf it asks the leaf cache whether the cache still
  holds that leaf. The answer was fast only for a leaf that is cached; for the halves of a split,
  which were never cached, the cache visited every entry to find that out. An index leaf now records
  that a cache admitted it, and a leaf without that record gets its answer at once. In the
  publication of 200 changed records into temporal aggregates over 20,000 rows the walk was 38 of
  475 million instructions
  ([MEM-205](spec/MEM-memory-pool.md#mem-205--a-page-that-no-cache-admitted-is-not-searched-for);
  [write-up](docs/postmortems/leaf-cache-walk-for-fresh-leaves.md)).
