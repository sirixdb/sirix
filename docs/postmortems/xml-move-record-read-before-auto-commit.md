# Bug: An XML subtree move relinked from records read before an automatic commit

- Fix / issue: descendant counts, step 2 (TXN-901, TXN-902); `XmlNodeTrxImpl.moveSubtreeToFirstChild`
  and `moveSubtreeToRightSibling` now read the moved record, and the anchor, after the check that
  may commit. Since 2026-12-26 they read the links of the moved record once, before that check, and nothing
  of it from its page afterwards, so that no release of the page can reach it
  ([fault 6 there](2026-12-25-writes-lost-in-a-full-page.md)).
- Symptom: In a write transaction with an auto-commit threshold, `moveSubtreeToFirstChild` could
  fail with `recordKey must be >= 0!`, and `moveSubtreeToRightSibling` could leave the document
  with wrong descendant counts (6 stored on the document root for 5 records). Both happened only
  when the threshold was reached by the move itself.
- Trigger: `<r><a><x/></a><b>t</b><c/></r>` built record by record in a transaction opened with
  `beginNodeTrx(2)`, then `moveSubtreeToFirstChild(b)` on `a`, or `moveSubtreeToRightSibling(a)`
  on `c`.
- Root cause: Both methods fetched the record to move, and the sibling move also the anchor,
  before `checkAccessAndCommit()`. That check commits when the threshold is reached, and the commit
  releases the pages the transaction held. A flyweight record stays bound to the page it was read
  from, so the move then read parent and sibling keys from a record whose page was gone. The
  invariant broken is that a record read before a point that may commit is not used after it.
- Why tests missed it: The move tests used transactions without a threshold, and the auto-commit
  tests imported or inserted but did not move. No test placed the automatic commit inside a move.
- Regression test: `XmlAutoCommitMoveAndImportTest.moveToFirstChildAcrossAnAutoCommit` and
  `moveToRightSiblingAcrossAnAutoCommit`, thresholds 1 to 8, which compare the serialized document
  with the text the move gives by definition and the stored counts with a walk of the tree.
  `./gradlew :sirix-core:test --tests 'io.sirix.access.trx.node.xml.XmlAutoCommitMoveAndImportTest'`.
  With the two reads moved back in front of the check, the threshold-2 case of each method fails
  with the symptoms above; with the fix all sixteen cases pass.
- Lesson: Read a record after the last point of the operation that may commit or rotate a storage
  epoch, never before it; a test of an operation runs it with thresholds that place the automatic
  commit inside it. See [LESSONS.md](../LESSONS.md).
