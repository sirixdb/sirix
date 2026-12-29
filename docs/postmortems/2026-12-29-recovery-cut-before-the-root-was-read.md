# Bug: a recovery changed a store that it then refused

- Fix / issue: `AbstractResourceSession.truncateToLastSuccessfullyCommittedRevisionIfCommitLockFileExists`;
  found by the tests of FMT-227, before any release. The fault is on main as well.
- Symptom: a writer that found the marker of an interrupted commit cut the uncommitted tail of the data
  file and only then read the newest committed revision root. When this version could not read that root,
  it refused the store after it had changed it. No committed revision was lost: only bytes behind the last
  committed root were cut.
- Trigger: three revisions, a reference in slot 15 of the newest root, the marker `.commit`, some bytes
  behind the last commit, then `beginNodeTrx()`.
- Root cause: the recovery checked the frame and the envelope of the root, but not its content. An
  explicit `truncateTo` reads the whole root first; the recovery has a path of its own that did not.
- Why tests missed it: the tests of a refused store set a feature bit, which refuses it when the resource
  is opened, long before a recovery. No test combined a marker with a root of a later release.
- Regression test: `UnknownReferenceSlotConformanceTest.recoveryRefusesAnUnknownSlot`; before the change
  the data file is 278,528 bytes long before and 15,701 bytes after the refusal.
- Lesson: see the fragment `recovery-reads-the-root-first.md` in [lessons.d](../lessons.d/README.md).
