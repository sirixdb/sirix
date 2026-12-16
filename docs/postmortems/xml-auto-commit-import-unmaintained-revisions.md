# Bug: An auto-committing XML subtree import published revisions without hashes and counts

- Fix / issue: descendant counts, step 2 (TXN-901); `XmlNodeTrxImpl.insertSubtree` maintains
  hashes and counts per insert when the transaction commits automatically.
- Symptom: Every revision that an automatic commit published during `insertSubtreeAs*` held
  descendant counts of 0 and, on a hashed resource, hashes of 0 for the records imported so far.
  Only the last revision, after the import's final pass, was right. Reading an intermediate
  revision gave a document root with 0 descendants above a non-empty tree.
- Trigger: `insertSubtreeAsFirstChild` of a document with 14 records in a transaction opened with
  `beginNodeTrx(3)` on a resource with `hashKind` ROLLING, then reading revision 1.
- Root cause: The import switched per-insert maintenance off and computed hashes and counts in one
  postorder pass after the shredder. That pass runs once, at the end, in the last revision. A
  revision an automatic commit published before it is immutable and keeps the zeros. The JSON
  import already maintained both per insert in an auto-committing transaction; the XML import did
  not.
- Why tests missed it: The XML import tests checked hashes and counts in the final revision only,
  and the auto-commit tests checked content, not hashes or counts, of intermediate revisions.
- Regression test: `XmlAutoCommitMoveAndImportTest.autoCommittingImportPublishesExactRevisions`,
  thresholds 1, 3 and 5 with and without node hashes, which compares the stored counts of every
  revision after a cold reopen with a walk of that revision's tree.
  `./gradlew :sirix-core:test --tests 'io.sirix.access.trx.node.xml.XmlAutoCommitMoveAndImportTest'`.
  With per-insert maintenance switched off again all six cases fail in the first or second
  revision (a count of 0 where 1 or 3 is expected); with the fix they pass.
- Lesson: Work deferred to the end of an operation cannot reach a revision that was published
  during it. Where an operation can commit part-way, check every published revision, not only the
  last. See [LESSONS.md](../LESSONS.md).
