# Bug: the script of `xn:diff` addressed nodes the old revision does not hold

- Fix / issue: #1642, QRY-901; found by the valid-time split specification (gap 3, VTP-304).
- Symptom: `xn:diff` answers an update script for the first revision. After a node was appended as the
  last sibling, the script said `insert nodes <x/> before sdb:select-item($doc, 4)` with 4 being the
  new node, and running it failed with `Couldn't select node.` A node *moved* to the last place exists
  in the first revision, so that script ran and lost the node without an error.
- Trigger: `<r><a/><b/></r>`, append `<x/>` behind `b`, commit, `xn:diff(db, res, 1, 2)`, run the answer.
- Root cause: the script took the position of an insertion from where the old revision's cursor stood
  when the diff reported the node. Behind the last sibling that cursor has left the tree and stands on
  the document node. For that case the code asked the new revision instead, and wrote the new node's
  own key. A cursor position is an accident of the walk; the position of an insertion is a relation
  between siblings. The broken invariant is that every node a script addresses exists in the revision
  it runs on.
- The same missing check hid more scripts, which are fixed here. Without an error, an attribute that was
  removed and set again was lost, because it was inserted before the old one was deleted, and a new
  namespace declaration was not carried over. Not applicable were scripts with an inserted comment
  or processing instruction, with a name in a namespace, whose prefix the script does not declare,
  and with quotes, backslashes, braces or ampersands in values. A carriage return in a value became a
  line feed, because the query parser normalises line ends. A processing instruction with new data was
  no difference at all, because `XmlFullDiff.checkNodeNamesOrValues` compared its name only.
- Why tests missed it: the tests that replay a script used insertions as first child and changes from
  one import, and the shell tests compared the text of a script without running it. Two of those
  goldens fixed the text of a script that does not compile: `"C:\"`, in which the backslash escapes the
  closing quote, and `attribute p:delete`, whose prefix is undeclared.
- Regression test: `XmlDiffScriptTest` states the text per kind of operation and replays it;
  `XmlDiffScriptPropertyTest` makes random edits, diffs three pairs of revisions, one of them backwards,
  runs each script and compares the documents node by node. With only the session of
  [the sibling bug](xn-diff-closed-the-shared-session.md) fixed, 39 of the 53 cases of
  `XmlDiffScriptTest` and `XmlDiffSessionTest` fail, a few of them only because the text of a script
  that worked is different now, and the property fails on its first try.
  `XmlProcessingInstructionDiffTest` covers the core comparison.
  `./gradlew :sirix-query:test --tests 'io.sirix.query.function.xml.diff.*'`
- Lesson: generated code is tested by running it. See [LESSONS.md](../LESSONS.md).
