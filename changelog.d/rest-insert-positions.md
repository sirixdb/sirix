---
section: Fixed
---
- **REST updates answer 400 for a position that the addressed node does not have.** `insert=asFirstChild` at
  a comment, a processing instruction or a text, any sibling or `replace` at an empty XML document, and every
  JSON position that cannot take the body answered 500 without a reason. Nothing was changed then, and nothing
  is now; the answer names the mode, the node, its kind and the reason
  ([REST-228](spec/REST-api.md#rest-228--the-insert-positions-of-an-update),
  [write-up](docs/postmortems/2027-01-rest-insert-positions.md)).
- `JsonNodeTrx.insertSubtreeAs...` refuses a position with a `SirixUsageException`, as the other inserts do.
  It was an `IllegalStateException`.
