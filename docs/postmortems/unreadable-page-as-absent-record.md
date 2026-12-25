# Bug: a page that could not be read looked like a missing record

- Fix / issue: finding S1 of the
  [format audit](../FORMAT_FREEZE_AUDIT.md#2-should-be-changed-before-the-freeze); repaired by
  [FMT-248](../../spec/FMT-disk-format.md#fmt-248--a-page-that-cannot-be-read).
- Symptom: a long value, or every entry of an index, was missing without a message. Opening a path summary did not end.
- Trigger: a damaged length word in front of an overflow page or a HOT leaf.
- Root cause: `NodeStorageEngineReader`, `PathSummaryReader` and `AbstractNodeReadOnlyTrx` caught `SirixIOException`
  around the page read and returned `null` or `false`, which means "no such record". The constructor of
  `PathSummaryReader` walks the tree with an axis, and an axis whose move fails does not get further.
- Why tests missed it: tests of damaged pages checked the page decoders, not what a transaction answers.
- Regression test: `UnreadablePageConformanceTest`; all three cases fail before the change.
- Lesson: "cannot tell" is not "is not there"; see [LESSONS](../LESSONS.md).
