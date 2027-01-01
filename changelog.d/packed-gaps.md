---
section: Changed
---
- **Long posting lists and the keys of live names are stored as packed gaps.** An index list of more than 64 node keys was the internal form
  of a RoaringBitmap class, which no document describes. It is now a directory and blocks of 128 gaps, or a bitmap where that is
  shorter (FMT-269); a name page stores the keys of its live names in the same way (FMT-270). Lists take a sixth of the
  bytes in the stores of the format corpus, and a change of a list copies all blocks but the one it falls into. Stores of older development builds
  cannot be read.
