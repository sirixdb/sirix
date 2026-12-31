---
kind: row
---
| An XML import beside a node put a leading comment, and the element behind it, below that node. A test knew it: it was written to pass "wherever" the nodes land, and the counting code had a second walk for the wrong place. | A test that has to say "whatever the result is, we do not assert it" has found a defect. Record it as one, in an issue or as a gap of the requirement, before any other code is built around it. | [Place of an XML import](postmortems/xml-import-sibling-placement.md), `XmlImportPositionTest` |
