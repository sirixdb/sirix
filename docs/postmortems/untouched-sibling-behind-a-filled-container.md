# Bug: an untouched JSON node was deleted and inserted again by the computed diff

- Fix / issue: found by the property written for [#1555](https://github.com/sirixdb/sirix/issues/1555); requirement [JAPI-306](../../spec/JAPI-java-api.md#japi-306--a-flat-json-diff-applied-to-the-first-revision-yields-the-second)
- Symptom: after a node had moved into a container whose old children were already passed, the flat diff reported the next node of the document, which nobody had touched, as deleted and inserted.
- Trigger: `[[1],[],5]`, move the 1 into the second array, commit; compare both revisions.
- Root cause: `AbstractDiff.diffAlgorithm` walks both revisions side by side. It knew "the old cursor is deeper, so its node is gone" but not the mirror case: when the new cursor is deeper, its node has no partner on the old side. It then compared a node with one of another level and took both for unrelated.
- Why tests missed it: the tests move nodes between siblings of one parent, where both cursors stay at one level.
- Regression test: `JsonDiffReplayPropertyTest.theDiffAppliedToTheFirstRevisionYieldsTheSecond`; it fails on main and passes after the fix.
- Lesson: [LESSONS.md](../LESSONS.md): a rule for one side of a comparison needs its mirror image, or a stated reason why it has none.
