# Bug: `sirix-shell -f` could not load a JSON document

- **Fix/issue:** no public issue. Requirement: [QRY-807](../../spec/QRY-query-execution.md#qry-807--the-shell-loads-its-default-document-as-the-type-the-caller-names).
- **Symptom:** `sirix-shell -fType json -f data.json` reported "Content is not allowed in prolog". The same
  call with an XML document worked, but only with a URI: a path with a blank was "illegal", and a relative
  path was refused as "URI is not absolute".
- **Trigger:** every use of `-fType json`.
- **Root cause:** The type was read from the option `-f`, the document's own one, so it was `json` only for a
  document named `json`. The JSON branch was therefore never run. It had two more faults of its own: it did
  not accept a URI, and it used the whole path as the name of the database, which put the database in the
  place of the file it was read from. The XML branch had the last fault too until it was repaired for XML
  alone.
- **Why tests missed it:** No test used `-fType`. The mutation review saw the branch and recorded it as not
  covered.
- **Fix:** One method loads both types. The type comes from `-fType` and is checked; the document is a path
  or a URI for both; the database is named after the last segment for both.
- **Regression test:** `ShellCommandLineTest.theDefaultDocumentIsLoadedAsTheNamedType` runs the shell with both
  types, as a path and as a URI, with the options in either order, and checks that nothing appears beside the
  file. All 10 cases failed before, and so did 7 cases for an unknown type and for a document without a name.
- **Lesson:** An option that selects a branch needs a test for every value it can have. Two branches that do
  the same work for two formats drift apart: a repair in one has to ask what the other does.
