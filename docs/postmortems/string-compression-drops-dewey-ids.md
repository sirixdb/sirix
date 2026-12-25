# Bug: A commit that compressed a string dropped its DeweyID

- Fix / issue: found while reviewing [#1680](https://github.com/sirixdb/sirix/pull/1680);
  [JAPI-114](../../spec/JAPI-java-api.md#japi-114--deweyid-of-a-cursor-position), clause 1.
- Symptom: On a JSON resource with stored DeweyIDs and string compression `FSST`, `getDeweyID()` was
  `null` for every string a commit had compressed, in the writer and in every later reader. The next
  insert beside such a string failed with a `NullPointerException`.
- Trigger: `useDeweyIDs(true)`, `stringCompressionType(StringCompressionType.FSST)`, enough similar
  strings for a symbol table, and a commit.
- Root cause: `KeyValueLeafPage.compressStringValues` binds a reused node object to each string record
  and writes the shorter record back. A bound node does not know the DeweyID behind its record unless
  it is told, and here it was not, so the record was written back without one.
- Fix: the pass marks the DeweyID as left on the page, as the cursors do, and the rewrite takes it
  along. Every other place that binds a node and lets it write was checked: they hand the DeweyID over
  or work on document nodes, whose DeweyID is constant.
- Why tests missed it: The tests of string compression store no DeweyIDs, and the tests of DeweyIDs
  did not compress. `CursorDeweyIdPropertyTest` now draws the string compression as well.
- Regression test: `CursorDeweyIdTest.aCommitThatCompressesStringsKeepsTheirDeweyIds`. It checks that
  strings of both kinds were compressed. Before the fix: `node 3 ==> expected: not <null>`.
- Not repaired: a DeweyID that an earlier version dropped is not in the file any more.
- Lesson: see [LESSONS.md](../LESSONS.md).
