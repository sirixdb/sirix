# Bug: a record cannot be moved while the commit before is hardened

- Fix / issue: case 20 of the [loss search](../../LOSS-SEARCH.md); TXN-703.
- Symptom: a move in a transaction with `KEEP_OPEN_ASYNC_COMMIT` fails with "Revision must not be bigger than N". Every later
  change and commit is refused until a rollback.
- What is lost: the changes since the last commit, with the error. Every revision that was committed is right.
- Trigger: a projection index with a sorted view, and a move (in XML also a rename) before the commit in front of it is
  published. That takes as long as the disk takes for its syncs.
- Root cause: for a record that is moved the sorted view needs its old key, and reads it from the revision that the transaction is
  based on, by an ordinary reader. Such a revision cannot be opened before it is published. The maintenance at a commit
  waits for the commit before; the one in the middle of a move did not.
- Repair: `maintainSortedView` waits for the commit before, if it needs an old key. It does so before it has changed
  anything. The wait is the one of a commit (TXN-707), with its bound and its errors.
- Other places: every use of `getRevisionToRepresent()` was read. The removal of rows by an import of whole revisions opens the
  same reader, but its transactions never commit in the background. The place where a member was looked up only compares
  numbers. The base of the update diffs waits already. Vector indexes read through the writer.
- How it was found: a random history with XML, a sorted view and background commits (seed 70000146).
- Since when: since there are commits in the background; main has no such code.
- Why tests missed it: no test combines a sorted view with background commits, and a fast disk hides it.
- Cost: a move with a sorted view takes and gives back the free slot, once. No allocation is added. See the counts below.
- Stored bytes: unchanged.
- Regression test: `SortedViewBehindPipelinedCommitTest`, a move in JSON and a rename in XML for each versioning type; all eight
  fail without the wait. A ninth says that a record from outside the index does not wait, and fails if the wait is unconditional.
- Lesson: "the revision before" has two meanings in a pipeline ([lesson](../LESSONS.md), fragment
  `sorted-view-behind-background-commit`).

Instructions of the writing thread for 300 moves of a JSON record, each with a new value in it, in an array of 2,000 with a
projection index and a sorted view, without commits in the background. The smaller of two intervals, in two runs:

| | Before | After |
| --- | --- | --- |
| First run | 4,961 million | 4,963 million |
| Second run | 4,990 million | 4,964 million |
