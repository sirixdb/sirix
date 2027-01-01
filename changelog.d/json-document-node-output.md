---
section: Fixed
---
- **A JSON document node in a query result is printed.** The shell, `xn:serialize` and MCP refused
  `sdb:select-item($doc, 0)` with "Serialization of item type 'json-item()' not implemented yet.", and REST
  and the CLI did so inside a constructed object or array. It is now written as the value the document
  holds, `null` for an empty document
  ([QRY-811](spec/QRY-query-execution.md#qry-811--a-json-document-node-is-printed-as-its-value),
  [write-up](docs/postmortems/2027-01-json-document-node-output.md)).
