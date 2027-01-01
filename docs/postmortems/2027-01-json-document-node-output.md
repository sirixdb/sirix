# Bug: a JSON document node could not be printed

- **Fix/issue:** no public issue. Requirement:
  [QRY-811](../../spec/QRY-query-execution.md#qry-811--a-json-document-node-is-printed-as-its-value).
- **Symptom:** `sdb:select-item($doc, 0)` ended in the shell with "Serialization of item type 'json-item()' not
  implemented yet.". REST and the CLI printed it, but not as a member: `{"k": sdb:select-item($doc, 0)}` failed there too.
- **Trigger:** A JSON document node in a query result.
- **Root cause:** The printer of the query library knows objects, arrays and atomic values. The document node is none of
  them. `JsonDBSerializer` had a case of its own for it at the top level and gave constructed values to that printer.
- **Why tests missed it:** `JsonDBDocumentTest` covered the one serializer that had the case, at the top level.
- **Fix:** Every serializer gives the printer the value of the document instead of its node. Constructed objects, arrays
  and sequences are shown to it through a view that does the same for their members; nothing is copied.
- **Cost:** A constructed value is printed through one view for each depth, which all values of a result share. Stored
  values and the rows of the column writer do not go through a view.
- **Regression test:** `JsonDocumentNodeOutputTest` compares the output with that of the value itself, for every
  serializer; `ShellCommandLineTest` and `JsonDocumentNodeQueryTest` go through the shell and both query routes.
- **Lesson:** Test a kind of item in every serializer, alone and nested.
