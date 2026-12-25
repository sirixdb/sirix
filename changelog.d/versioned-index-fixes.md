---
section: Fixed
---
- Vectors inserted after the commit that created a vector index are stored; they were lost.
- A query over a projection no longer returns values of a revision that `truncateTo` removed.
- With a restore window of 1, INCREMENTAL and SLIDING_SNAPSHOT list no older fragment
  ([VER-305](spec/VER-versioning-bitemporal.md#ver-305--fragment-chain-rules)).
