# Bug: A hashed XML import left the records before its root element out of every ancestor

- Fix / issue: descendant counts, step 2 (TXN-901); `XmlNodeTrxImpl.nonElementHashes` adds each
  record before the root element to its ancestors.
- Symptom: After `insertSubtreeAsFirstChild` of an XML text that starts with a comment or a
  processing instruction, on a resource with `hashKind` ROLLING and outside an auto-committing
  transaction, every ancestor's descendant count was short by the number of those records and
  every ancestor's hash did not cover them. Importing `<!--lead--><r><a/></r>` into an empty
  resource stored a document-root count of 2 for three records. Files with a licence header or a
  stylesheet instruction before the root element are the ordinary case.
- Trigger: `insertSubtreeAsFirstChild(XmlShredder.createStringReader("<!--lead--><r><a/></r>"))`
  in a transaction from `beginNodeTrx()` on a resource with `hashKind` ROLLING, then
  `getDescendantCount()` on the document root.
- Root cause: The import computes hashes and counts after the shredder, from the first imported
  record. The pass for the records before the root element gave each its own hash and moved on;
  only the pass for the root element's subtree walked up and added its hash and its counted size
  to the ancestors. A leading record therefore had a hash of its own and reached no ancestor.
  Without node hashes the count pass visits every imported top-level record and was right; with
  an auto-commit threshold both are maintained per insert and were right.
- Why tests missed it: Every XML import fixture with hashes started with its root element. The
  count conformance tests import element-rooted texts too, so no test had an imported record
  beside the root element.
- Regression test: `SubtreeImportPositionCountTest.recordsBeforeTheRootElementReachTheAncestors`
  and the leading-comment cases of `importAtEveryPositionKeepsCountsExact`.
  `./gradlew :sirix-core:test --tests 'io.sirix.access.trx.node.SubtreeImportPositionCountTest'`.
  Without the fix three cases fail (a document-root count of 2 where 3 is expected, 10 where 11
  is expected); with it all 35 pass.
- Lesson: A pass that treats the first of several sibling records specially has to be tested with
  input that has more than one. Give import tests a text that does not start with its root
  element. See [LESSONS.md](../LESSONS.md).

Not fixed here, and present before this change: `insertSubtreeAsRightSibling` and
`insertSubtreeAsLeftSibling` place such a leading record, and then the whole import, below the
cursor instead of beside it (the shredder ignores the insert position for comments, processing
instructions and texts). That placement defect is independent of counts and hashes. On a resource
with counts and no node hashes the counts of such an import are stored for the records where they
are placed, whichever position was asked for (`SubtreeImportPositionCountTest`). With `hashKind`
ROLLING the counts and the hashes of the ancestors of such an import are wrong, as on main: the
pass after the import looks for the imported records beside the cursor and takes the record it
finds there instead. It is not fixed by this change and has no issue yet; this change's pull
request describes it.
