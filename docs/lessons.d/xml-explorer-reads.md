---
kind: row
---
| A read chose the XML or JSON pipeline from `Accept` alone, so `*/*` opened an XML database as JSON. The XML depth limit was tested on one document where every branch ended in an element. | Test each route with the headers real clients send (`*/*`, none, a browser's list) on every resource type. Check a traversal limit against an oracle computed from the document alone, over generated documents with every node kind in last position. | [XML explorer reads](postmortems/2026-12-xml-explorer-reads.md), `GetHandlerFormatTest`, `XmlLimitedReadProperty` |
