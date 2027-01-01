---
section: Fixed
---
- **Small documents.** `org.sirix.xquery.optimize.min.node.number` now also governs an equality with a whole number
  over all elements of an array (`D[][?$$.id eq 7]`), which read the index whatever the size of the document.
