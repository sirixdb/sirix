---
section: Fixed
---
- **Moving an XML subtree keeps DeweyIDs right.** On a resource created with `useDeweyIDs(true)`, a
  move after a commit of the same transaction failed with `Transaction is already closed!`, and a
  moved element with several namespaces could end with two nodes of the same DeweyID
  ([JAPI-114](spec/JAPI-java-api.md#japi-114--deweyid-of-a-cursor-position)).
