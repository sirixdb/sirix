---
section: Changed
---
- **Node history is stored as runs.** A leaf page of the record-to-revisions index has a page kind of
  its own (21) and stores each distinct revision list once and the first node of every run of
  neighbours that share it, instead of a slot bitmap and one record per node. It stays encoded in
  memory and is read in place. Stores written before are not read any more: a record page (kind 1)
  that carries index type 3 is refused. Counts and choices are in
  `docs/NODE_HISTORY_LAYOUT_STUDY.md`, the layout is FMT-241 to FMT-243.
