# Bug: the flat diff of neighbouring revisions was the log of the commit

- Fix / issue: found by the property written for [#1555](https://github.com/sirixdb/sirix/issues/1555); requirement [JAPI-306](../../spec/JAPI-java-api.md#japi-306--a-flat-json-diff-applied-to-the-first-revision-yields-the-second)
- Symptom: the REST diff of two neighbouring revisions, and `jn:diff` with DeweyIDs, listed inserts inside inserted nodes, deletes inside deleted nodes, moves that had been undone and values that had been set back. One answer was wrong and not only redundant: a member that was replaced and whose replacement then moved to another object was reported as replaced at its old place.
- Trigger: `[{"a":1},{}]`, commit, replace the value of `a` by a string, move the member to the second object, commit; ask for the diff of 1 and 2.
- Root cause: the file a commit writes records what the transaction did, one entry per call and node. It was served as if it were the difference of the two revisions. Both are the same only while a commit names each node once and nothing around it changes again.
- Why tests missed it: the recorded and the computed answer were compared on commits with one or two independent edits. No test applied an answer to the first revision and compared the result with the second.
- Regression test: `JsonNetOperationsTest`, `JsonDiffReplayPropertyTest`, `JsonDiffFunctionPropertyTest` and `FlatDiffReplayTest`, which apply every answer to a plain model of the first revision.
- Lesson: [LESSONS.md](../LESSONS.md): test a diff by applying it, on random edits, from every source that can answer.
