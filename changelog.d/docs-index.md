---
section: Changed
---
- **`docs/README.md` now lists every document under `docs/`.** The index groups the documents by
  what they answer and gives each one a status, so a current guide can be told apart from an
  archival design note, and the postmortems and lesson fragments are reachable from it. A
  `DocsIndex` check (`python3 .github/scripts/docs_index.py check`, also `just docs-index`) fails
  when a markdown document is added without an entry in the index or under a directory it lists,
  and when an index link points at a document that no longer exists.
