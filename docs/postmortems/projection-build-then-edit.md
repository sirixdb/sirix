# Bug: a transaction that builds a projection index and then edits cannot commit

- Fix / issue: case 3 of the [loss search](../../LOSS-SEARCH.md); TXN-914.
- Symptom: `commit()` throws `IllegalStateException: Cannot replace pending projection side page`. The transaction can
  only be rolled back, so everything it wrote is lost. Nothing is wrong in the file.
- Trigger: in one transaction, build a projection over a column whose data for a row group needs more than 512 bytes (one
  string of 600 letters, or a full row group of random numbers), then change a record of that row group. With a smaller
  column, or with a commit between the two steps, the same edits succeed.
- Root cause: a build hands each new side page to the append batch at once, so that a large build does not keep all of
  them in memory. The maintenance before the commit writes the changed row group again. The storage refused to replace or
  remove a page that the batch still owned, to leave no unreferenced bytes in the file. That refusal was meant for a
  mistake inside a build; it also met every ordinary edit behind one.
- Repair: the storage has the batch written first, and then replaces the page. The old bytes stay in the file without a
  reference, at most once for each page of the build that an edit touches. A commit between the two steps writes the same
  bytes. The stored form of the index does not change.
- Why tests missed it: the tests that build and edit in one transaction had short values, which are stored inside the
  slot and never become a side page. The size that decides this was not among the cases.
- Cost: nothing without a build in the same transaction. The check before the write of a blob, a second descent to its
  leaf, is gone. Counted in millions of instructions: build of a projection over 2,000 records 697.7 before and 697.8
  after, change of one record with its projection and commit 31.0 and 31.0.
- Regression test: `ProjectionBuildThenEditTest` (20 tests, 19 fail before) compares the row groups with those of the same
  steps with a commit in between: each edit, each length around the limit of the slot, row groups around their size, a
  build that fills the batch several times, each versioning type, a rollback. And
  `LossSearchFindingsTest.aTransactionThatCreatesAProjectionAndThenInsertsCanCommit`.
- Mutation check: of the changed lines one mutant survives, the one that does not settle the batch before a side page is
  removed. Tests reach that branch. Without it the batch writes a page that nothing refers to any more, so no answer
  and no reference changes; the branch stays, so that replacing and removing follow the same rule (TXN-914).
- Lesson: where the size of a value decides how it is stored, every sequence of steps is tested on both sides of that
  size ([lesson](../LESSONS.md), fragment `projection-build-then-edit`).
