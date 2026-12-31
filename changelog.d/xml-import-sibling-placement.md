---
section: Fixed
---
- **An XML import beside a node puts all its nodes there.** A comment or processing instruction before
  the root element, and with it the element, was stored below the node the import was asked to stand
  beside. This held for `insertSubtreeAsLeftSibling`, `insertSubtreeAsRightSibling`,
  `replaceNode(XMLEventReader)` and the REST update with a sibling position. A reader that already
  stood on such a node lost it.
