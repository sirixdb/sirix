# Bug: a computed flat diff anchored at a deleted node reported the root value as inserted

- Fix / issue: [#1558](https://github.com/sirixdb/sirix/issues/1558); REST-208.
- Symptom: with revision 1 `["bar",{"k":[1,2]}]` and revision 2 removing the object (key 3), the
  computed diff anchored at key 3 answered `[delete 3, insert 1]`. Key 1 is the root array, which lies
  outside the selected subtree and was not inserted. The mirror cases were also wrong. A start node
  inserted in the new revision drew a spurious delete of the root value. A start node absent from
  both revisions drew a delete and an insert of the root value.
- Trigger: a filtered `/diff` or `jn:diff` that the computed comparison serves, anchored at a node
  that exists in only one of the two revisions. The update operations served the right answer, so the
  defect showed only where they could not serve the request.
- Root cause: `moveTo` on a missing start node fails and leaves that cursor on the document node, and
  the constructor then moves it to the root value. `compareMovement` reported the present side's
  subtree and then the missing side's cursor position as a subtree of its own. Only a GUI flag
  guarded that second report. The flag defaults to true and tests a depth that is always 0 at that
  point, so the guard never held anything back. A failed move was treated as a position.
- Why tests missed it: the only flat-diff test anchored at a deleted node reached the update
  operations, never the computed comparison. No test anchored a diff at an inserted node or at a node
  absent from both revisions.
- Regression test: `BasicJsonDiffSubtreeSelectionTest.aStartNodeInOneRevisionOnlyContributesOnlyItsOwnInsertOrDelete`
  covers a deleted, an inserted and an absent start node, under NONE and ROLLING hashes.
  `DiffCacheIdentityHttpTest.aDiffAnchoredAtADeletedNodeHoldsOnlyItsDeleteFromEitherSource` covers
  both REST sources. Both failed before the fix with `expected: <[delete 3]> but was: <[delete 3, insert 1]>`
  and pass after.
- Lesson: a failed cursor move is not a position. See [LESSONS.md](../LESSONS.md).
