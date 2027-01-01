# Bug: of several updates of an older revision only the last was kept

- Fix / issue: the commit that adds this file.
- Symptom: `let $d := jn:doc('c','r',1) return (insert json {"x":1} into $d, insert json {"y":2} into $d)` on a resource
  with two revisions gave a third one with `y` and without `x`. No error was reported. With the commit strategy
  `EXPLICIT`, a second query on revision 1 dropped the uncommitted changes of the first.
- Trigger: two or more updates of a revision that is not the newest one.
- Root cause: each update asked whether its item is older than the newest committed revision and, if so, reverted the
  writer to the item's revision. A revert drops what is not committed, and the changes of the update before it were not.
- Why tests missed it: every test of an older revision had one update.
- Regression test: `JsonUpdatesTest.updatesOfAnOlderRevision`, `updatesOfSelectedItems`, `updatesOfTwoRevisions` and
  `updatesBeforeAnExplicitCommit` (all failed before).
- Lesson: an operation that discards state asks first whether there is any
  ([lesson](../lessons.d/updates-of-an-older-revision.md)).
