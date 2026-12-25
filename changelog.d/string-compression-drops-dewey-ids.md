---
section: Fixed
---
- **A commit keeps the DeweyIDs of the strings it compresses.** On a JSON resource with stored
  DeweyIDs and FSST string compression, compressed strings had no DeweyID after the commit, and an
  insert beside one failed. DeweyIDs dropped by an earlier version are not restored
  ([JAPI-114](spec/JAPI-java-api.md#japi-114--deweyid-of-a-cursor-position)).
