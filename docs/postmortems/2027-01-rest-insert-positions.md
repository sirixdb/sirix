# Bug: a REST update at an impossible position answered 500

- **Fix/issue:** no public issue. Requirement:
  [REST-228](../../spec/REST-api.md#rest-228--the-insert-positions-of-an-update).
- **Symptom:** `POST /db/res?nodeId=7&insert=asFirstChild` with an XML body answered 500 "Internal server error" when
  node 7 is a comment, a processing instruction or a text. So did the sibling modes and `replace` at an empty XML
  document, and every JSON mode at a node that cannot take the body, such as `asRightSibling` at an object member.
  Nothing was written.
- **Trigger:** An update whose position the addressed node does not have.
- **Root cause:** The engine refuses these calls with a `SirixUsageException`, and the load of a JSON subtree with an
  `IllegalStateException`. The error handler of the server knows neither as a fault of the request. Attributes and second
  root elements had been given their own 400 when they were found.
- **Why tests missed it:** The tests covered the combinations that had been reported, not all of them.
- **Fix:** Staging the change and committing it are separate steps in both formats. A `SirixUsageException` of the first
  step is answered 400, with the mode, the node, its kind and the reason of the engine; one from the commit stays a 500.
  The JSON load uses the same exception as the other inserts.
- **Regression test:** `UpdateInsertPositionTest`, 10 of its first 15 cases failed before; `RefusedMutationTest` for the engine.
- **Lesson:** Test the whole table of positions and node kinds.
