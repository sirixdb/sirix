---
section: Fixed
---
- **Updates of documents with an index.** `rename json` of a member and `insert json` into an array work with an index
  as without one. Renaming a member that no record has does nothing; it ended with an internal error.
