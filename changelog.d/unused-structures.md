---
section: Changed
---
- **The on-disk format drops two structures nothing used.** The tree of changed nodes and the number of arrays in the
  name page were written with every revision and never filled. Their identifiers are retired (FMT-224).
