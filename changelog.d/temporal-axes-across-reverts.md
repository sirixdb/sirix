---
section: Changed
---
- **Temporal axes and `jn:past`, `jn:future`, `jn:all-times` follow a node across a revert.** They
  ended at the first revision without the node, as
  [TEMPORAL_FUNCTIONS_SPEC.md](docs/TEMPORAL_FUNCTIONS_SPEC.md) said, so a node that a revert
  brought back was reported only up to its removal, and `jn:all-times` of an item read after the
  revert left out the item's own revision. They now yield every revision of their range that holds
  the node, with and without prefetching, for JSON and XML
  ([VER-208](spec/VER-versioning-bitemporal.md#ver-208--temporal-axes-across-reverts), decided on
  2026-12-24; it replaces the rule of 2026-11-16). A query
  that relied on the stop gets more items after a revert; a resource that never published a revert
  answers as before and opens the same revisions.
