---
section: Fixed
---
- **Imported XML stands where the call puts it.** Content that starts with a comment, a processing
  instruction or a text went below the neighbour when a sibling position was asked for, and
  `XmlDBNode.append` with a parser put an element beside an element without children. The calls of
  `XmlDBNode` that take a parser return the first new node
  ([JAPI-315](spec/JAPI-java-api.md#japi-315--the-content-of-an-xml-import-stands-at-the-asked-place),
  [write-up](docs/postmortems/xml-import-place.md)).
