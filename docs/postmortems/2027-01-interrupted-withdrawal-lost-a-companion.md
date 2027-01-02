# Bug: a store that was stopped while it was withdrawn lost a derived resource

- Fix / issue: [TXN-407](../../spec/TXN-transactions-durability.md#txn-407--a-store-adds-its-resources-complete-or-not-at-all)
  clause 11, row h. The fault came in with the publication of several resources and never was in a release.
- Symptom: after the next open a resource of the store had its name, but its companion `$derived` was still
  under the internal name `$create-…$derived`. That directory stayed for good, and the resource had lost its
  derived state. No content and no revision was affected.
- Trigger: a store of several resources, one with valid-time paths, whose publication fails; and a process
  that ends, or a second failure, between the two renames that take the companion and then its resource
  back.
- Root cause: a resource and its companion are two renames, in the same order in both directions. Going
  forward the interrupted state is "companion moved, resource not", and the recovery handled it because it
  starts from the resource under its internal name. Going back it is the mirror image, and there is no
  resource under that name to start from.
- Why tests missed it: the crash test stopped a publication at every barrier, but not a withdrawal. The
  test of a withdrawal that fails used resources without companions.
- Regression test: `ResourceCreationTest.aProcessThatEndsAtAnyStepLeavesAStateTheNextOpenDecides`, case
  "3, true", failed before and passes. It stops the store, its withdrawal and the recovery at every step and
  asserts that every state of the table in the specification was met.
- Lesson: see [the lesson](../lessons.d/interrupted-withdrawal.md).
