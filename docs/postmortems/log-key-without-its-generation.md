# Bug: a correct insert was refused during a load that flushes, and the load was lost

- Fix / issue: the commit that adds this file. The fault came with the check of an insert that reads no child the
  insert did not change (pull request 1740, `1853261e43`). It was never on main.
- Symptom: the check of an insert into a HOT index refused a correct insert during a load that flushes pages in the
  background. The transaction can only be rolled back, so the load is lost. Nothing wrong is stored.
- Trigger: a load that flushes. The transaction log then begins a new generation, whose keys begin at zero again,
  while references of the generation before it are still in the tree.
- Root cause: the check tells the children an insert kept from those it replaced by comparing references. It compared
  the page key, the log key and the checksum. The keys of the log begin at zero again in each generation, so the
  node that replaced a leaf could carry the log key of that leaf, and a page that had been written since was no
  longer the page the other copy of its reference named. The comparison also looked at the numbers a reference
  carries itself and not at the place in the log it was forwarded to: two references that a snapshot pinned to one
  slot were two pages for it, and a number that the log gave again after a rollback was the same page.
- Why tests missed it: the tests of the check build their trees in one generation of the log and without a writer in
  the background. No test compared two references through the states of the log.
- Regression test: `PageReferenceTransactionLogResolutionTest` (a log key in two generations, copies while a page is
  written, a forwarded copy, stored pages, a reference that is nowhere) and `LogIdentityLifecycleTest` (a number
  given again after a rollback, two references pinned to one slot). Each fails with the comparison as it was.
- Lesson: a number that starts again needs what it starts in, see [LESSONS.md](../LESSONS.md)
  (see the [fragment convention](../../changelog.d/README.md)).
