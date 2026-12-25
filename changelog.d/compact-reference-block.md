---
section: Changed
---
- **Candidate on-disk format change, not decided: parent pages store their child references as one
  compact block.** Every page that holds child references (indirect pages, the revision root, the
  index and name pages, HOT indirect pages) stored each reference at a fixed width: 18 bytes, plus
  12 for every older fragment a reader needs. They now store one block per page: head keys as
  distances to the largest head key, fragment keys and revisions as distances to the entry before
  them, in variable-length integers; a checksum keeps its eight bytes. The decoded page is the same,
  so no read path changes and no page is read that was not read before. The reader accepts only the
  image the writer emits. There is one format: the fixed-width reader is gone, and a store written
  before this change is not readable. Whether 1.0 freezes this form or the fixed-width one is
  decided by a paired cold and warm timing
  ([requirements, counted bytes, timing plan and open choices](docs/COMPACT_REFERENCE_BLOCK.md);
  [FMT-228](spec/FMT-disk-format.md#fmt-228--compact-reference-block)).
