---
kind: row
---
| The check for a second XML root element asked whether the insertion point lies below the document node, not whether the document has a root element. It refused the replacement of a root element that has a comment beside it, and let a second root element in as first child. | Let a check ask for the invariant itself, from the state it protects, and give an operation that inserts before it removes a way to name the node that goes. Test both directions, what must be refused and what must be allowed, over every arrangement of the neighbours and by every route. | [XML root element](postmortems/2026-12-xml-root-element-beside-comments.md), `XmlRootElementTest`, `XmlRootReplacementPropertyTest` |
