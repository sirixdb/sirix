---
section: Fixed
---
- **Stores with string projections are much smaller.** Loading a projection over a string column with
  many distinct values wrote the lookup index of its dictionary again at every flush and left the old
  copies in the file. The index is now written once per load, and once per transaction on an existing
  projection. A load of one million JSONBench documents takes 319 MB instead of 479 MB, and a load of
  500,000 ClickBench rows 261 MB instead of 705 MB. The storage format and all answers are
  unchanged; a store loaded before keeps its size until it is loaded again
  ([write-up](docs/postmortems/dictionary-lookup-index-rewritten-per-flush.md), #1658).
