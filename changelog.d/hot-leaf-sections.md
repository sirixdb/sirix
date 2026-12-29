---
section: Changed
---
- **HOT index leaves are stored as columns and read in place.** Every index leaf now holds a key
  section and a value section instead of a slot directory with length-prefixed slots: keys as the bits
  that cover the differences between the keys of the leaf (or as suffix bytes where that is smaller), postings as one
  packed ordinal column per leaf, values of the other indexes as bytes without a length each
  ([FMT-233 to FMT-236](spec/FMT-disk-format.md#fmt-233--hot-leaf-sections)). A lookup searches the
  packed keys, and a loaded leaf is never expanded. This replaces the earlier leaf form: **stores
  written before are not read any more** and must be loaded again.
  A commit that rewrites index leaves goes through old and new entries side by side instead of
  searching each key, and copies their keys into one buffer. Rebuilding a leaf from its fragments does the
  same and allocates 6,624 bytes for a usual leaf, 21,648 before.
