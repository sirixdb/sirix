# Bug: a correct insert was refused because two log keys were the same number

- Fix / issue: `52a5f9aec` on the branch of the row form. The comparison came with the checks of FMT-311 (pull request 1740), and the joined format without the row form has the fault too.
- Symptom: a parallel load with a projection ended with "HOT insert did not keep what it did not change: a child which the replaced part did not hold there, or one child twice". The transaction can only be
  rolled back then, so the load is lost. Nothing wrong was stored.
- Trigger: `SegmentDictionaryLaneEndToEndTest`, 2,000 records in a transaction that flushes while it loads. An insert replaces a leaf by a node, and the leaf and the node have the same log key by chance.
- Root cause: the log gives its keys from zero again in each generation, and a load that flushes in the background begins many generations. The check compared log keys without the generation. It took the new node for
  the leaf that it replaced, therefore thought that the replaced part was still there as a whole, and found the other children of that part to be too many.
- Why tests missed it: the property and stress tests of the check have one generation. In the test above the numbers fell apart until the limit of a leaf changed on 31 December, and the last whole run of the suite was before that.
- Regression test: `PageReferenceTransactionLogResolutionTest.aLogKeyNamesAPageOnlyWithItsGeneration` for the comparison, and `SegmentDictionaryLaneEndToEndTest`, which failed each time before and passes now.
  `./gradlew :sirix-core:test --tests "*PageReferenceTransactionLogResolutionTest" --tests "*SegmentDictionaryLaneEndToEndTest"`
- Lesson: a number that begins again names nothing without what it is counted in ([lesson](../lessons.d/a-key-without-its-generation.md)).
