# Bug: a diff paired two nodes with different parents as a replacement

- Fix / issue: found by `XmlDiffScriptPropertyTest` in a run of [#1679](https://github.com/sirixdb/sirix/pull/1679); [QRY-901](../../spec/QRY-query-execution.md#qry-901--an-xndiff-script-applied-to-the-first-revision-yields-the-second).
- Symptom: a script of `xn:diff` replaced a node under one parent by a node that belongs under another one. The script failed with "Couldn't select node.". After the first version of #1679, which places an insertion beside the node a replacement addresses, it could be applied and produced a wrong document without an error.
- Trigger: `<r><a/><b/><c/></r>`; move `c` into `a`, insert `x` before it, remove `b`. The diff reported `b` as replaced by `x`.
- Root cause: `AbstractDiff.checkReplace` took two nodes for a replacement when their right neighbours have the same node key. A node keeps its key when it moves, so that neighbour can stand under another parent. The check for an unchanged node beside it compares the parent as well.
- Why tests missed it: the property test needs a move, an insertion in front of the moved node and a removal in front of its old place in one list of at most eight edits. That is about one list in several thousand, and a run draws 250.
- Regression test: `XmlMovedNeighbourDiffTest` (`:sirix-core:test`), `XmlDiffScriptTest.aNodeInFrontOfAMovedNeighbourIsNotReplacedAcrossParents` (`:sirix-query:test`).
- Lesson: a node key says which node it is, not where it stands. Compare the parent too before a neighbour is used as evidence of a place. See [LESSONS](../LESSONS.md).
