---
section: Fixed
---
- **Positions on the axes that go back.** From a node of a stored XML document, `ancestor::*[1]` gave the root element and
  not the parent, and `preceding::p[1]` the first `p` of the document and not the nearest one before the context node.
