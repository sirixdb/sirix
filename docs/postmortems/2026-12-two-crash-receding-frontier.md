# Bug: a frontier accepted on recovery receded after a second crash

- Fix / issue: branch `fm/sirix-two-crash-recovery-tests`, found by the same TLA+ model as
  [the shadowed retry](2026-12-two-crash-shadowed-retry.md).
- Symptom: revision N was readable after a first recovery, then disappeared after a second power
  loss. The resource reopened at N-1.
- Trigger: a commit of N issues both buffered beacon writes, and only the primary reaches the
  device before power loss. The commit marker is lost, so recovery accepts N from the primary
  while the secondary still names N-1. The next commit rewrites the secondary, then the primary,
  under one force. A second power loss tears the primary and loses the secondary write.
- Root cause: buffered beacons keep the write-ahead ordering and two copies only when both copies
  name the current frontier before the commit. Recovery may accept a frontier from a single slot,
  and the next writer then risks that only copy, contrary to
  [TXN-604](../../spec/TXN-transactions-durability.md#txn-604--recover-from-durable-disk-frontier).
  Slot repair existed only on the marker path (`truncateTo`), so a recovery without a marker left
  the slots disagreeing.
- Why tests missed it: `CrashRecoveryTest` covers a stale-forward secondary repaired through the
  marker path. No test crashed a commit that started from disagreeing slots.
- Regression test: `TwoCrashRecoveryTest.acceptedFrontierSurvivesTornPrimary` failed on unchanged
  main with `expected: <2> but was: <1>` and passes after the fix. `survivingMarkerRestoresFallback`
  and `orderedWritesProtectBothHistories` passed before and after. The random-crash property did
  not find this trace in 40 tries, so the deterministic case is the guard.
- Fix: when a writer derives its frontier from the beacons rather than from its predecessor's
  handoff, it copies the slot that names the frontier over the other one and forces it
  (`FileChannelWriter.alignBeaconSlots`, formerly `repairBeaconSlotsAfterTruncate`). This costs
  nothing extra when the slots agree.
- Lesson: an outcome that recovery accepts must have as many durable copies as a normally
  committed one before the next writer overwrites any of them. See [Lessons](../LESSONS.md).
