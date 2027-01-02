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
- Repair: the storage replaces or removes the reference in the leaf and leaves the batch alone, which completes the
  reference it holds. The stored form of the index does not change.
- Bytes that stay unused, for 100,000 records of a text with 20 letters and a number (98 row groups, 4.6 MB with the
  index), against the same edits made before the build. The edits are in the first records or spread over all:

  | After commit | 1 edit | 100 edits | 10,000 edits |
  |---|---|---|---|
  | `KEEP_OPEN` | 0 | 0 | 0 |
  | `KEEP_OPEN_ASYNC_FLUSH` | 37,136 | 37,136 to 3,585,515 | 369,616 to 3,608,851 |

  The ordinary modes write the batch to the spill file and copy only pages that still have a reference. The other one
  writes it into the data file, where one copy of each touched page stays: about 37 KB for a row group, whatever the
  number of edits in it. A commit between the build and the edits leaves about the same bytes, with a reference.
- First repair, replaced: the storage waited until the batch was written. That brought a worse fault, see
  [the record under a rename](rename-during-background-flush.md).
- Why tests missed it: the tests that build and edit in one transaction had short values, which are stored inside the
  slot and never become a side page. The size that decides this was not among the cases.
- Cost: nothing without a build in the same transaction. The check before the write of a blob, a second descent to its
  leaf, is gone. Counted in millions of instructions: build of a projection over 2,000 records 697.7 before and 697.8
  after, change of one record with its projection and commit 31.0 and 31.0.
- Regression test: `ProjectionBuildThenEditTest` (20 tests, 19 fail before) compares the row groups with those of the same
  steps with a commit in between: each edit, each length around the limit of the slot, row groups around their size, a
  build that fills the batch several times, each versioning type, a rollback. Five tests of
  `ProjectionIndexDescriptorStorageTest` replace, patch and remove pages that the batch owns, and make each call to the
  engine fail in turn: the change is committed whole or the commit is refused with that failure.
  `StoredHistoryPowerLossTest.aProjectionEditedByItsBuildIsWholeAfterACrashAtAnyWrite` loses the power at every write of a
  build with edits, in each versioning type and both flush modes, and reads every revision. And
  `LossSearchFindingsTest.aTransactionThatCreatesAProjectionAndThenInsertsCanCommit`.
- Mutation check: with the refusal put back, the test of the replaced and removed page and the power-loss test fail.
  Without the mark that makes the transaction rollback-only, four of the five storage tests fail; three of them read a
  damaged row group from a committed revision.
- Lesson: where the size of a value decides how it is stored, every sequence of steps is tested on both sides of that
  size ([lesson](../LESSONS.md), fragment `projection-build-then-edit`).
