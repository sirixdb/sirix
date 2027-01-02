---
section: Added
---
- **Projection indexes on XML resources can be created, found and dropped from a query.**
  `xn:create-projection-index`, `xn:find-projection-index` and `xn:drop-projection-index` take the same
  arguments as the `jn:` functions, with XML paths whose prefixes are those of the query. `BasicXmlDBStore`
  builds such an index while it loads a document (QRY-911).
