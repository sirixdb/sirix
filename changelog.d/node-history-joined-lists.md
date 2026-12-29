---
section: Changed
---
- **Nodes that change together share their node history.** On a page of the record-to-revisions index,
  long revision lists that have most of their revisions in common keep them once, and each node adds its
  first revision and what differs. A loaded page decodes a common list once and keeps it within its cache size. A page
  without such nodes has the same bytes as before. The layout is
  FMT-244; counts are in `docs/NODE_HISTORY_LAYOUT_STUDY.md`.
