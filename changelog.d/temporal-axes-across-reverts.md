---
section: Fixed
---
- **Temporal axes follow a node across a revert.** The all-time, future and past axes, with and
  without prefetching, ended at the first revision without the node, so a node that a revert
  brought back was reported only up to its removal (`jn:all-times`, `jn:future`, `jn:past` and the
  XML temporal axes). They now yield every revision of their range that holds the node
  ([VER-208](spec/VER-versioning-bitemporal.md#ver-208--temporal-axes-across-reverts)). A resource
  that never published a revert opens the same revisions as before.
