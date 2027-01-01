# Bug: the one-argument form of the index-creating functions was declared and refused

- **Fix/issue:** no public issue. Requirement: [QRY-808](../../spec/QRY-query-execution.md#qry-808--every-declared-form-of-an-index-creating-function-works).
- **Symptom:** `jn:create-path-index($doc)` failed with "No valid arguments specified!", although the
  function is declared and documented with one argument. So did `create-cas-index` and `create-name-index`, in
  `jn:` and in `xn:`.
- **Trigger:** every call with the document alone.
- **Root cause:** Each of the six functions counted its arguments by hand and accepted two or three. The count
  came from an older signature and was not changed when the one-argument form was declared. Four of the
  functions even accepted three arguments although only two are declared. The engine already selects a
  function by the number of its arguments, so the check could only be redundant or wrong.
- **Why tests missed it:** Every test passed the second argument, often as `()`.
- **Fix:** The six checks are gone. An argument that is left out means what the empty sequence means: all
  paths, all names, `xs:string`. A second check, for a missing index controller, is gone as well; the
  controller is created on demand, and its message would have read the argument that may be missing.
- **Checked:** all other declared forms of the `jn:`, `xn:` and `sdb:` functions against the number of arguments
  each one accepts. None of the others refuses a declared form. One function failed for a declared value:
  `jn:scan-name-index($doc, $index, ())` ended with a `NullPointerException`, because it passed no name filter
  where the index requires one. It now selects every name, as the `xn:` function does.
- **Regression test:** `CreateIndexDeclaredFormsTest` creates an index with the short and with the long form and
  compares the definition and what a scan finds, for the six functions. The eight cases with one argument
  failed before.
- **Lesson:** Do not check by hand what the declaration checks. A declared form without a test is a promise
  nobody keeps.
