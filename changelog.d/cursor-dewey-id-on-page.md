---
section: Fixed
---
- **A cursor move no longer copies a DeweyID nobody reads.** On a resource created with
  `useDeweyIDs(true)`, XML or JSON, every move of a cursor, and every record a write transaction
  prepared for modification, copied the DeweyID out of the page. It is now read from the page when
  `getDeweyID()`, a node taken from the cursor or an edit needs it, so a scan allocates the same
  bytes with and without stored DeweyIDs. The values returned are unchanged
  ([JAPI-114](spec/JAPI-java-api.md#japi-114--deweyid-of-a-cursor-position), #1655).
