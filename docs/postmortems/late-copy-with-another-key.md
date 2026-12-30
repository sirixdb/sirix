# Bug: A late copy that got another key read another record

- Fix / issue: commit `95d40828`. The fault came with the late copies in `f55555ef` a few hours before and was never outside this branch.
- Symptom: after `setNodeKey` on a node from `getRecord` in a read transaction, a field that had not been read before came from
  another record of the row, or the read failed. No code of the product changes the key of such a node today.
- Trigger: a copy of a record of a row page that still reads its row, `setNodeKey`, and then any question.
- Root cause: a late copy finds its fields by its key and the place of its row. Every setter of a field reads the
  rest of the row first and leaves it. `setNodeKey` changes no field of the record and was left out, although the key is what the others are found by.
- Why tests missed it: the tests of late copies named the setters that they call. The mutation run showed setters that no test
  calls, and the test that was written for them takes every setter of the class by reflection.
- Regression test: `RowCopyConformanceTest.aCopyIsFreeAfterEachChangeAndHasTheOtherFieldsOfItsPage`. Without the fix it fails for each kind of node.
- Lesson: [late-copy-with-another-key](../LESSONS.md) (fragment `docs/lessons.d/late-copy-with-another-key.md`).
