# Bug: a truncation overwrote the only whole beacon first

- Fix / issue: finding 5 of [the model-checking report](../model-checking/bug-report.md),
  [TXN-404](../../spec/TXN-transactions-durability.md#txn-404--explicit-truncate) "Order of the
  writes", [TXN-604](../../spec/TXN-transactions-durability.md#txn-604--recover-from-durable-disk-frontier).
- Symptom: the resource could not be opened any more ("Both UberPage beacon copies are corrupt"), or it opened at a
  revision that was neither the newest nor the target.
- Trigger: a power failure tears one beacon of a commit, or lets only one of them reach the
  device. Everything is still readable. `truncateTo` then writes the other copy first, and a second
  power failure tears that write: no copy is whole, or the one that is a revision behind decides.
- Root cause: there are two beacons so that a write of the frontier always leaves another way to find it. A commit
  keeps to that: it gives a frontier that it took over from one copy a second copy. The truncation aligned the
  copies only after both had been overwritten.
- Why tests missed it: the crash simulation of truncation started from a store whose beacons were both whole.
- Regression tests: `InterruptedTruncationFrontierTest.aTruncationKeepsAWholeBeacon` and
  `aTornTruncationLeavesNoThirdHistory`; both failed on the code before. `everyPowerFailureLeavesOneHistory` starts from
  three states of the beacons.
- Siblings: `recoverTo` rewrites the copies one after the other, each with its own force, and was right.
- A sibling that was open: with `MEMORY_MAPPED` (and `-Dsirix.commit.preallocated=false`) the ordinary
  commit that follows a torn beacon had the same fault. The specification listed
  it as a gap. That profile now restores the second copy before the first beacon a process writes; the
  commits after it do nothing more.
- Lesson: see [LESSONS.md](../LESSONS.md): before you overwrite one of two copies, make sure that the other one is good.
