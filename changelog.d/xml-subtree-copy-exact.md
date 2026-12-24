---
section: Fixed
---
- **Copies of XML subtrees are exact.** `copySubtreeAsFirstChild`, `copySubtreeAsLeftSibling`, `copySubtreeAsRightSibling`, `replaceNode` with a node of a transaction, and `XmlDBNode.replaceWith` with a stored node trimmed every text, dropped texts that held only white space and empty comments, and changed the order of attributes. The copy now equals its source node by node. Importing a document trims as before.
