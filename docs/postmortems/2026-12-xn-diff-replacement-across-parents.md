# Bug: a diff paired two nodes with different parents as a replacement

- **Fix/issue:** found by `XmlDiffScriptPropertyTest` during #1679; repaired on main with #1744. This write-up was
  missing there. Requirement:
  [QRY-901](../../spec/QRY-query-execution.md#qry-901--an-xndiff-script-applied-to-the-first-revision-yields-the-second).
- **Symptom:** A script of `xn:diff` replaced a node under one parent by a node that belongs under another one. It failed
  with "Couldn't select node.", or produced a wrong document without an error.
- **Trigger:** `<r><a/><b/><c/></r>`; move `c` into `a`, insert `x` before it, remove `b`. The diff reported `b` as
  replaced by `x`.
- **Root cause:** `AbstractDiff` took two nodes for a replacement when their right neighbours have the same node key. A
  node keeps its key when it moves, so that neighbour can stand under another parent.
- **Why tests missed it:** The property test needs a move, an insertion in front of the moved node and a removal in
  front of its old place in one short list of edits. A run seldom draws that.
- **Regression test:** `XmlDiffScriptTest.aNodeInFrontOfAMovedNeighbourIsNotReplacedAcrossParents` for the script;
  `XmlMovedNeighbourDiffTest` for the full and the structural diff.
- **Lesson:** A node key says which node it is, not where it stands. Compare the parent too before a neighbour is used as
  evidence of a place.
