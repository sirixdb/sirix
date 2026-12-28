# Bug: a changed JSON node behind a moved one was deleted and inserted again

- Fix / issue: found while validating [#1699](https://github.com/sirixdb/sirix/pull/1699); requirement [JAPI-306](../../spec/JAPI-java-api.md#japi-306--a-flat-json-diff-applied-to-the-first-revision-yields-the-second) clause 1
- Symptom: a node that kept its place but got a new value or name was reported as deleted and inserted instead of updated, when the node before it had moved away between the same two revisions. The answer still led to the second revision, but the change of the value was no longer visible as one.
- Trigger: `[[],1,2]`, move the 1 into the empty array and set the 2 to 9, commit; compare both revisions.
- Root cause: `AbstractDiff.diffAlgorithm` looks for the partner of a node among the right siblings of the old cursor. It accepted a sibling only if key, name and value were all equal, so a node that had changed was taken for one that moved here.
- Why tests missed it: the replay check asked whether the diff without the suspected move still gives the second revision. That compared names and values as well, so a node whose value had changed too was never reported.
- Regression test: `JsonDiffChangedSiblingTest`; `JsonDiffReplay` now compares the parent and the siblings of a node that is reported as moved. Both fail before the fix and pass after it.
- Lesson: [LESSONS.md](../LESSONS.md): identity is the key alone; a check for a needless operation must compare only what that operation is about.
