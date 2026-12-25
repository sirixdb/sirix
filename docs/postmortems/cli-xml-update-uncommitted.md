# Bug: `update` of the command line could not replace XML and could change another node

- Fix / issue: no issue of its own; the sibling of the REST faults
  ([replace](xml-rest-replace-uncommitted.md), [insert metadata](xml-rest-insert-commit-metadata.md)).
- Symptom: `update` on an XML resource with insertion mode `replace`, or without a mode, failed with
  `Must commit/rollback transaction first!`. For JSON and XML a node id that does not exist did not fail:
  the subtree was inserted at the first child of the root and committed.
- Trigger: `update … --node-id=2 '<n/>'`; for the second fault `--node-id=99` with any insertion mode.
- Root cause: the XML insertion modes relied on inserts that commit by themselves, and `replaceNode` does
  not. The result of `moveTo` was ignored, so the cursor stayed on the document root.
- Fix: every XML mode stages its change and the command commits once. A node id that names no node, and an
  XML target that is an attribute or a namespace, is refused before anything changes.
- Why tests missed it: the existing test ran insert modes only and compared no revision number.
- Regression test: `UpdateCommitTest` runs every mode of both formats and the refusals and compares the
  revision and the content. Run with `./gradlew :sirix-kotlin-cli:test --tests '*UpdateCommitTest'`.
- Lesson: a cursor move that can fail must be checked before the write that depends on it
  ([LESSONS](../LESSONS.md)).
