# Bug: a computed flat diff kept one level less below a start node, and could leave its subtree

- Fix / issue: [#1557](https://github.com/sirixdb/sirix/issues/1557); REST-208.
- Symptom: `/diff?startNodeKey=s&maxDepth=k` and `jn:diff` with a start node and `maxLevel` answered
  differently depending on the source. The diff served from the revision's update operations kept
  every change at most `k` levels below `s`. The computed diff dropped the changes exactly `k`
  levels below `s`. With `maxDepth=1` it also reported a change of the start node's right sibling,
  which lies outside the selected subtree.
- Trigger: a filtered request that the computed comparison serves. That happens when the resource
  stores no Dewey IDs, when the revisions are not consecutive, or when the update-operations file is
  missing or fails validation. Measured on `[[[[[1]]]],0]` with `s` the first element, one change
  1 to 4 levels below `s` and one update of the sibling `0` (key 7). At `maxDepth=1`, the expected
  change was key 8 and the computed diff reported key 7.
- Root cause: `AbstractDiff` counts depth from where its cursors begin. With a start node they begin
  on that node, at depth 0. With the document node they begin on the root value, also at depth 0,
  because the constructor steps to the first child without counting. The cut-off
  `depth + 1 >= maxDepth` treats depth 0 as level 1. That is right for the root value, which is one
  level below the document node, and one level short for a start node, which is level 0 of its own
  subtree. At the start node itself, the cut-off branch moves to the right sibling. It is the one
  branch of `moveToNext` that does not stop at the subtree root, so the walk left the subtree.
- Why tests missed it: every filtered flat-diff test was served from the update operations, and no
  test compared the two sources for the same filtered request. REST-208 required both sources to
  represent the same change but did not define what the selectors select.
- Regression test: `BasicJsonDiffSubtreeSelectionTest.aDepthCapBelowAStartNodeKeepsChangesUpToThatLevel`
  covers arrays and objects, NONE and ROLLING hashes, and caps 1 to 5. Each cap must equal an
  expectation derived from the fixture and the recorded operations.
  `DiffCacheIdentityHttpTest.sidecarAndComputedFlatDiffsCarryTheSameFragmentEntries` sends the same
  REST request against each source. Both failed before the fix. The core test reported
  `expected: <[8]> but was: <[7]>`, and the REST test reported insert 8 as present in the sidecar
  and absent from the computed diff. Both pass after. `aDepthCapWithoutAStartNodeCountsTheRootValueAsLevelOne`
  passes before and after, which shows that requests without a start node keep their result.
- Lesson: when two sources must agree, test both with one request, and derive the expected
  selection from the requirement, not from either source. See
  [LESSONS.md](../LESSONS.md).
