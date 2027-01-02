---
section: Fixed
---
- **`following::` and `preceding::` from an attribute answer as XPath says.** Both steps selected nothing.
  `following::` now gives the content of the attribute's element and then what follows the element,
  `preceding::` what precedes the element
  ([QRY-810](spec/QRY-query-execution.md#qry-810--following-and-preceding-from-an-attribute),
  [write-up](docs/postmortems/2027-01-axes-from-an-attribute.md)).
