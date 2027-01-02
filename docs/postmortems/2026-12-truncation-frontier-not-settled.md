# Bug: a process killed in a truncation left a store that the next commit could destroy

- Fix / issue: finding 3 of [the model-checking report](../model-checking/bug-report.md),
  [TXN-404](../../spec/TXN-transactions-durability.md#txn-404--explicit-truncate) "Order of the
  writes", [TXN-604](../../spec/TXN-transactions-durability.md#txn-604--recover-from-durable-disk-frontier).
- Symptom: the resource could not be opened any more (revision timestamps out of order).
- Trigger: the process is killed after `truncateTo` wrote both beacons and before it
  forced them. The next process sees the target, commits on top of it, and the power fails before
  that commit's first force. The commit's pages are on the device where the removed revisions were;
  the beacons on the device still name the newest of those.
- Root cause: the recovery marker makes the next writer settle a frontier that may be in the operating system's cache
  only. A commit sets it first. The truncation shares the code that writes the beacons, but set the marker only
  when that write reported a failure, which a killed process does not do.
- Why tests missed it: the crash simulation of truncation ended with one crash and did not commit after it.
  This fault needs two events.
- Regression test: `InterruptedTruncationFrontierTest.aCommitAfterAKilledTruncationKeepsTheFrontierReadable`. It
  failed on the code before with the message above. It cuts the power before every force of the commit that
  follows and requires one of the three possible histories each time.
- Second regression test: `everyPowerFailureLeavesOneHistory` cuts the power at every operation of a
  truncation and of the commit after it, from three states of the beacons and in both profiles, and
  then once more in the commit that follows each distinct state.
- Siblings: the rewind of a derived resource and the compensation of a commit over several resources call
  the same truncation and are repaired with it. The other half of the same repair is
  [a truncation with one whole beacon](2026-12-truncation-with-one-whole-beacon.md).
- Lesson: see [LESSONS.md](../LESSONS.md): the marker belongs before the first write, not into the
  handler of its failure.
