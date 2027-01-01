---
section: Fixed
---
- **An XML update without `nodeId` acts on the root element.** With a comment or a processing instruction before the
  root element, `POST /{database}/{resource}` addressed that node: `replace` was answered 400 and `asFirstChild` 500.
  `nodeId=0` had the same fault (REST-223).
