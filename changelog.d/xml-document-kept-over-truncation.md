---
section: Fixed
---
- **An XML collection no longer answers a query with a document from a removed revision.** After
  `truncateTo` and a new commit, `xn:doc('c','r',3)`, `xn:open` with an instant and
  `XmlDBCollection.getDocument` could still answer from the removed revision while the store
  stayed open. A kept document now belongs to the revision and resource incarnation that it was
  opened for. Stored data was never affected (QRY-805).
