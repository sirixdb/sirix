# Bug: an attribute step by name failed on a document node

- **Fix/issue:** no public issue. Requirement: [QRY-809](../../spec/QRY-query-execution.md#qry-809--a-step-that-leads-nowhere-selects-nothing).
- **Symptom:** `$doc//@name` failed with "No element selected!" when a program compiled it with the query
  library's own `CompileChain`. `sdb:path($doc)` failed with a `NullPointerException`, or answered with the path
  of the root element when that had been asked before. `sdb:select-parent($doc)` failed as well.
- **Trigger:** A step or a function from a node that has nothing there: a document node, a text, a comment, or
  an element without that attribute. `SirixCompileChain` has attribute steps of its own and did not fail.
- **Root cause:** `XmlDBNode.getAttribute` raised an error where the library expects `null` for "none".
  `isAttributeOf` asked for the parent of a document node, which is `null`, and it held a child element for an
  attribute of its parent. `sdb:path` took a node without a path to the path summary, whose reader goes to
  its first path when it stands on no path.
- **Why tests missed it:** The comparison of the two chains used documents and steps where every node had the
  attribute. The relations of nodes were tested against a tree model, except `isAttributeOf`.
- **Fix:** `getAttribute` answers `null`, `isAttributeOf` looks at the kind, and the two functions answer the
  empty sequence.
- **Checked:** every axis from the document node, through it and to it, with both chains, with and without Dewey
  IDs, and the functions of both data models. Three faults lie in the query library and stay: `..` is parsed as
  `parent::*` and does not reach the document node, `<<` and `>>` leave out ancestors, and the library's
  `preceding::` leaves out what stands before the root element.
- **Regression test:** `DocumentNodeStepsTest`; 34 of its cases failed before.
- **Lesson:** "Nothing there" is an answer and not a failure. Run one table of steps with expected counts from
  every kind of node, and with every chain that can evaluate it.
