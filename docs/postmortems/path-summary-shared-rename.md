# Bug: a rename that splits or merges path classes left the path summary inconsistent

- Fix / issue: this change, [#1647](https://github.com/sirixdb/sirix/issues/1647); requirement
  [TXN-911](../../spec/TXN-transactions-durability.md#txn-911--path-summary-consistency-after-every-write).
- Symptom: in a resource with a path summary holding `<r><a x='1'/><a x='1'/></r>`, rename the
  attribute `x` of the first `a` to `y`, remove the first `a`, then insert a child, an attribute or
  a namespace below the second `a`. The insert failed with
  `ClassCastException: DeletedNode cannot be cast to StructNode` in
  `PathSummaryWriter.adaptForInsert`. Before the crash, reads were already wrong: the path summary
  had no class `/r/a/@y`, a path index listed the renamed attribute under `/r/a` together with the
  two elements, and a commit after the removal persisted the second `a`'s link to a deleted path
  node, so the reopened resource failed the same way. No diff is involved; found while working on
  `xn:diff` on 2026-12-23.
- Trigger: `setName` on an attribute, a namespace or a processing instruction whose path class
  another record shares, to a name no sibling class has. The same branch also mishandled a rename of
  a shared element: the path classes of its grandchildren were attached below the renamed element
  instead of below their parents, its processing instructions kept released classes, and a rename
  into an existing class (`processFoundPathNode`) matched descendants by level only, so a
  descendant could join a class with the right name below the wrong parent.
- Root cause: `PathSummaryWriter.adaptPathForChangedNode` handled a rename with its own algorithm,
  separate from the move remap. For a shared class without a destination it released the old
  classes of the renamed subtree and then created new ones while walking the subtree, but created
  classes only for elements and JSON members. For an attribute, a namespace or a processing
  instruction it created none, and the path summary's cursor stayed on the parent's path node.
  `XmlNodeTrxImpl.setName` stores the cursor's node as the renamed record's path node, so the
  attribute now referenced `/r/a`. Removing the first `a` released `/r/a` once for the element and
  once for the attribute, deleting it while the second `a` still named it. The class invariant "a
  reference count is the number of records naming the class" was never checked anywhere.
- Why tests missed it: the rename tests renamed records whose classes only they held, or JSON
  members, and checked the renamed record's own path. `PathSummaryMoveTest` compared against a
  fresh build only after moves. No test compared the summary with a fresh build after a rename of a
  shared class, and the edit-script properties ran without a path summary
  (`RollingHashEditScriptPropertyTest` sets `buildPathSummary(false)`).
- Fix: a rename of a class only the renamed record holds, to a path no class has, still renames the
  class in place. Every other rename re-attributes the renamed subtree with the move remap
  (`remapMovedSubtree`), which already handled every record kind, acquires the new classes before
  it releases the old ones and was proven against a fresh build. The remap now also takes an
  attribute or a namespace as its root. The separate rename algorithm (about 400 lines) is gone.
  JSON was not affected: its renames always rename a member, which the old branch handled, and a
  shared `OBJECT_NAMED_OBJECT` already went through the remap.
- Regression test: `PathSummaryRenameRemoveTest` (the three inserts, the committed rename, the
  reopened resource, the path index, each record kind and the merges) fails on main 3c491a8d4 in all 16
  XML cases and passes with the fix; its six JSON cases pass on both.
  `PathSummaryEditScriptPropertyTest` shrinks on main to a single rename of a shared attribute or
  processing instruction; with the fix, eight runs of 100 generated scripts of up to 16 steps per
  data model found no failure.
- Lesson: a derived structure needs an oracle that rebuilds it from the data after every kind of
  write, not only after the kind that was last fixed; see [LESSONS](../LESSONS.md).
