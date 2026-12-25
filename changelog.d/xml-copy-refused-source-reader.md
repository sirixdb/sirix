---
section: Fixed
---
- **A refused XML subtree copy no longer leaves a read transaction open.** `copySubtreeAsFirstChild`,
  `copySubtreeAsLeftSibling` and `copySubtreeAsRightSibling` with a source on an attribute or a
  namespace kept one read transaction open on the source's session per refused call, until the
  session closed. The copy now closes its reader on every exit
  ([write-up](docs/postmortems/2026-12-24-xml-copy-refused-source-reader.md)).
