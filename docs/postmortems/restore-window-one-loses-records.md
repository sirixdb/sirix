# Bug: A restore window of one lost records

- Fix / issue: found while reviewing [#1680](https://github.com/sirixdb/sirix/pull/1680);
  [VER-302](../../spec/VER-versioning-bitemporal.md#ver-302--restore-window-is-not-retention).
- Symptom: With `maxNumberOfRevisionsToRestore(1)` and `INCREMENTAL` or `SLIDING_SNAPSHOT`, a page lost
  the records its third version did not change: `Node couldn't be fetched from persistent storage!`.
  With assertions enabled a commit failed at once. The default window of 3 is not affected.
- Trigger: that setting, a page of several records, and commits that change one record each.
- Root cause: The writer names the fragments a read has to combine. It always named the newest older
  fragment and applied the limit, one fewer than the window, to the others only. For a window of one
  the limit is none. The page therefore had two fragments where the window allows one, the writer did
  not recognise that a full dump was due, wrote only the changed records and dropped the fragment that
  held the others.
- Fix: one method computes the list for both strategies with the limit applied to all of it. A window
  of one makes every write a full dump, also for a page an earlier version left with two fragments.
- Why tests missed it: No test used a window of one with these strategies; the conformance test
  VER-302 asks for was planned.
- Regression test: `RestoreWindowConformanceTest`: all strategies with windows from 1 to 8, twelve
  commits, every revision compared with a list of values before and after a reopen. The two cases with
  a window of one fail before the fix.
- Not repaired by the fix: records a third commit has already dropped from the newest revision. Older
  revisions still have them.
- Lesson: see [LESSONS.md](../LESSONS.md).
