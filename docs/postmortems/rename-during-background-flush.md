# Bug: a rename goes on with a record whose page was given back

- Fix / issue: case 13 of the [loss search](../../LOSS-SEARCH.md); TXN-914.
- Symptom: `setObjectKeyName` throws `Name dictionary 0 has no name with the key 42`, or `The member's path class does not
  exist: -1`. The key is whatever the memory holds by then. The transaction can only be rolled back. No wrong data was
  seen in a file, but nothing ruled it out: the rename read the name, the path and the neighbours of the field from
  memory that another page may have taken.
- Trigger: one transaction builds a projection index and changes records, its pages are being written in the background
  (a transaction with many changed pages starts that itself), and then a field of an earlier commit is renamed.
- Root cause: before a rename the index brings its row groups up to date, and there it replaces a page that the append
  batch still owns. The first repair of case 3 waited for the batch. The end of a background flush gives back all record
  pages that it wrote, and the writer stands on one of them: the rename had taken its record before it told the index.
  The ordinary flush finds its record again afterwards; this one was hidden in the index.
- Repair: the index no longer waits. It replaces the reference in the leaf, the batch completes the one it holds. Copies
  of a leaf already share that object, and replacing an entry of the map never changed it.
- Since when: only on this branch, since the first repair of case 3. Before, the same steps ended with the refusal of
  case 3.
- Why tests missed it: the tests of case 3 ran small transactions, which never flush in the background before the commit.
  A record written by the same transaction lives on the heap, so the fault also needs records of an earlier commit.
  Without `FrameSlotAllocator.setPoisonOnReleaseForTesting` the old bytes are often still there and the answer is right.
- Cost: less work than before, the wait is gone, and two checks. Counted in millions of instructions, before and after:
  build of a projection over 2,000 records and an edit in one transaction 724.9 and 724.5, the build alone 697.8 and
  698.0, change of one record of an older index and commit 31.5 and 32.2; repeated, the same program differs as much.
- Regression test: `ProjectionBuildThenEditTest.aRenameDuringABackgroundFlushKeepsItsRecord` (6 positions, all fail
  before) compares every node with those of the same steps without an index and a flush.
  `aBuildDuringABackgroundFlushReadsItsRecords` covers the neighbour: a build that starts flushes itself.
  Seed 38000011 of the search runs to its end and its four revisions verify.
- Lesson: waiting for background work is not neutral when the end of that work releases memory
  ([lesson](../LESSONS.md), fragment `rename-during-background-flush`).
