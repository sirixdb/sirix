---
section: Fixed
---
- **A node taken from a write transaction no longer changes.** `getNode()`, and `getNameNode()` and
  `getValueNode()` of XML, could return the object the next edit used for another node, so its node
  key, DeweyID and value changed later. They now return a copy in a write transaction. `getKind()` of
  the node taken from a JSON object returned `ARRAY` and from the JSON document node `XML_DOCUMENT`;
  both are right now ([JAPI-114](spec/JAPI-java-api.md#japi-114--deweyid-of-a-cursor-position)).
