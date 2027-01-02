---
section: Fixed
---
- **An XML replacement exchanges exactly the node it is called for.** A replaced text no longer stays in
  front of the new one, new nodes stand between the texts around the old node instead of behind them,
  `XmlDBNode.replaceWith` with a node kind no longer removes another node or the new attribute, and
  content that breaks off can no longer be committed in part: the transaction asks for a rollback.
  Attributes and namespaces are replaced only by their own kind
  ([JAPI-314](spec/JAPI-java-api.md#japi-314--an-xml-replacement-is-one-change),
  [write-up](docs/postmortems/xml-replacement.md)).
