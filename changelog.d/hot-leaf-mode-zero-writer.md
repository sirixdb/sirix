---
section: Changed
---
- **HOT index leaves are written in mode zero, with a 16-bit slot directory.** The 1.0 writer emits
  every kind-12 leaf with ordinary slots and no packed body, as
  [FMT-217](spec/FMT-disk-format.md#fmt-217--hot-and-projection-writer-conformance) requires. The
  narrower directory alone keeps index leaves smaller than the former 32-bit layout, and costs
  nothing to read. Readers still accept the packed modes that
  [FMT-210](spec/FMT-disk-format.md#fmt-210--hot-leaf-envelope-and-page-local-modes) defines: one-byte
  lengths and frame-of-reference postings. A packed leaf is expanded once, when it enters the leaf
  page cache, so cached lookups always use the ordinary slot reader. Body-mode bits `0x04` (shared
  values) and `0x08` (grouped key prefixes) are unassigned, and frames that set them are refused at
  the envelope.
