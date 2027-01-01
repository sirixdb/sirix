---
section: Fixed
---
- **A commit into a HOT index no longer reads the more pages the more leaves the index has.** An
  insert which made a node had every child of every node on its route read again and compared, and
  read every sibling of those nodes for the height of the node it made. A commit of one record into
  a store with temporal aggregates read 58, 94 and 166 pages after 200, 800 and 2,000 commits; it
  reads 51, 51 and 65, which follows the height of the tree. With the larger leaves which the
  aggregate trees have now it reads 43, 47 and 50, and the checks before read 43, 62 and 58. The insert now judges the nodes it made
  and the children it changed against their two neighbours, and proves in memory that every child it
  did not change is still there once, under the same reference, in the same order and with a partial
  key that says the same. The exhaustive checks stay behind `hot.validate.structural.exhaustive`,
  which the property, stress and power-loss tests turn on
  ([FMT-311](spec/FMT-disk-format.md#fmt-311--what-a-hot-insert-checks-before-its-pages-enter-the-transaction-log),
  [write-up](docs/postmortems/2026-12-31-hot-insert-checks-read-every-sibling.md)).
