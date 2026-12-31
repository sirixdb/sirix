# Bug: an interrupted truncation left a store that did not open

- Fix / issue: findings 3 and 5 of [the model-checking report](../model-checking/bug-report.md),
  [TXN-404](../../spec/TXN-transactions-durability.md#txn-404--explicit-truncate) "Order of the
  writes", [TXN-604](../../spec/TXN-transactions-durability.md#txn-604--recover-from-durable-disk-frontier).
- Symptom: the resource could not be opened any more ("Both UberPage beacon copies are corrupt", or
  revision timestamps out of order), or it opened at a revision that was neither the newest nor the target.
- Trigger, finding 3: the process is killed after `truncateTo` wrote both beacons and before it
  forced them. The next process sees the target, commits on top of it, and the power fails before
  that commit's first force. The commit's pages are on the device where the removed revisions were;
  the beacons on the device still name the newest of those.
- Trigger, finding 5: a power failure tears one beacon of a commit, or lets only one of them reach the
  device. Everything is still readable. `truncateTo` then writes the other copy first, and a second
  power failure tears that write: no copy is whole, or the one that is a revision behind decides.
- Root cause: both beacons and the recovery marker exist so that a write of the frontier always leaves
  another way to find it. A commit keeps to that: it sets the marker first, and it gives a frontier it
  took over from one copy a second copy. The truncation shares the code that writes the beacons but
  did neither. It set the marker only when that write reported a failure, which a killed process does
  not do, and it aligned the copies only after both had been overwritten.
- Why tests missed it: the crash simulation of truncation started from a store whose beacons were both
  whole, ended with one crash, and did not commit after it. Both faults need two events.
- Regression test: `InterruptedTruncationFrontierTest`. The three cases of the findings failed on the code before, with
  the messages above, and pass now. The first cuts the power before every force of the commit that
  follows and requires one of the three possible histories each time.
- Siblings: `recoverTo` rewrites the copies one after the other, each with its own force, and was
  right. The rewind of a derived resource and the compensation of a commit over several resources call
  the same truncation and are repaired with it.
- A sibling that was open: with `MEMORY_MAPPED` (and `-Dsirix.commit.preallocated=false`) the ordinary
  commit that follows a torn beacon had the fault of finding 5 as well. The specification listed
  it as a gap. That profile now restores the second copy before the first beacon a process writes; the
  commits after it do nothing more.
- Second regression test: `everyPowerFailureLeavesOneHistory` cuts the power at every operation of a
  truncation and of the commit after it, from three states of the beacons and in both profiles, and
  then once more in the commit that follows each distinct state.
- Lesson: see [LESSONS.md](../LESSONS.md): the marker belongs before the first write, not into the
  handler of its failure.
