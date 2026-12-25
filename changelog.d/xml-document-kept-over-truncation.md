---
section: Fixed
---
- **An XML collection no longer answers a query with a document that its revision or instant does not
  name any more.** After `truncateTo` and a new commit, `xn:doc('c','r',3)`, `xn:open` with an instant
  and `XmlDBCollection.getDocument` answered from the removed revision for as long as the store was
  open. An instant after the last commit kept answering the revision that was the last one at the first
  call, also without a truncation, and a document whose reader had been closed was answered again and
  could not be read. Stored data was never affected (QRY-805)
