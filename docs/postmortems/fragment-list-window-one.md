# Bug: with a restore window of 1 a page listed a fragment too many

- Fix / issue: `VersioningType.olderFragments`; recorded with VER-305 and met again by the test over
  random histories of the joined 1.0 format, before any release.
- Symptom: under INCREMENTAL and SLIDING_SNAPSHOT with `maxNumberOfRevisionsToRestore(1)`, a changed
  record page listed the fragment before it. A reader with assertions stopped at
  `combineRecordPages`; without them it loaded one page more than it needed. No value was wrong.
- Trigger: change any record of a stored page with one of the two types and a window of 1.
- Root cause: the list was started with the fragment read last and only then compared with its limit.
  The limit of window *w* is *w* - 1, which is 0 here. The new fragment held every slot already.
- Why tests missed it: the store tests used windows from 2 on; the test of VER-305 left this case out
  and said so.
- Regression test: `FragmentChainRulesTest` for windows 1, 2, 3, 8 and 32 of all four types, and
  `WholeFormatHistoryDifferentialTest`. The added cases fail without the change.
- Lesson: see the fragment `fragment-list-window-one.md` in [lessons.d](../lessons.d/README.md).
