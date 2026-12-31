# Bug: A retained path class can change restricted index membership

- Fix / issue: [TXN-913](../../spec/TXN-transactions-durability.md#txn-913--restricted-index-membership-follows-a-retained-path-class).
- Symptom: An explicit PATH index restricted to `/r/a/x` returns zero nodes following a rename, while a freshly built index and traversal return one.
- Trigger: Rename the only `b` element in `<r><b><x/></b></r>` to `a` when `/r/a` does not yet exist. The path summary keeps the class keys for `b` and `x` and changes their path text.
- Root cause: The incremental posting listeners test their restrictions on individual notifications. The root is notified, but its descendants retain their keys and so receive no notifications even when their matching expressions change.
- Why tests missed it: Unrestricted indexes remain correct when class keys stay the same. Their success does not exercise entry into or exit from a restricted definition.
- Regression test: `XmlFilteredRenameIndexQueryTest.filteredPathIndexAfterAnExclusivePathIsRenamed` fails on main (maintained count 0, fresh and traversal count 1). `XmlRenameIndexTest.restrictedIndexesTrackExclusiveRenameMembership` compares entering, leaving and retained PATH and CAS restrictions to fresh indexes through rename, rename back, merge, history and rollback.
- Lesson: Numeric path class stability does not imply stable membership in an expression-restricted index. Compare matching class sets before and after the edit. See [LESSONS.md](../LESSONS.md).

- CI follow-up: The first deterministic matrix always enabled PATH and CAS together and omitted restricted namespace-only leaves. Changed-line PIT exposed these missing cases and a stale disposition after the rename helper gained its index-controller parameter. Single-index, namespace-only and attribute-only rename/revert cases now compare maintained entries with a nonempty fresh build. The parent-first remap no longer carries an unreachable missing-parent fallback, and membership uses the existing node-kind capability instead of duplicating value-index metadata.
