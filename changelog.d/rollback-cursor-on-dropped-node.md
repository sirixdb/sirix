---
section: Fixed
---
- **A rollback no longer leaves the cursor on a node it dropped.** The cursor returns to its node if
  the revision the transaction continues from has it, and goes to the document node otherwise
  ([JAPI-114](spec/JAPI-java-api.md#japi-114--deweyid-of-a-cursor-position)).
