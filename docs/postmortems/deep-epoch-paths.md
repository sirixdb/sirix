# Bug: Old-path reconstruction exhausts the Java stack

- Fix / issue: review R2 of the descendant-count allocation optimization.
- Symptom: deleting a field from a deeply nested committed document can throw
  `StackOverflowError` during update-diff preparation. Synchronous preparation happens
  after durability; asynchronous preparation can omit the sidecar.
- Trigger: iteratively insert nested objects through `JsonNodeTrx`, commit, delete the
  deepest field and commit with update diffs enabled.
- Root cause: the optimization replaced an iterative stored-summary traversal with recursive
  epoch reconstruction. Each ancestor consumed a Java stack frame, despite public insertion
  having no matching depth limit. Both held and removed path reconstruction, and both
  synchronous and frozen serializers, called the same recursive helper.
- Why tests missed it: deletion tests exercised renames, arrays, removed paths and epoch
  boundaries only on shallow documents.
- Regression test: `DeepDeletedPathInUpdateDiffTest.deepDeletionKeepsItsOldPath` creates
  12,000 nested fields through public inserts and checks the published deletion sidecar's
  exact path against the constructed document, not another summary. It covers retained
  and removed path classes, and both commit routes: `AfterCommitState.KEEP_OPEN` for the
  synchronous one and `KEEP_OPEN_ASYNC_COMMIT` for the frozen asynchronous one. Revision
  readers also verify that only the newer revision lost the field.
- Fix: gather ancestor keys in reader-owned reusable primitive storage, then append steps
  in reverse order. Former-name resolution, unresolved removed-node refusal and the caller's
  stored-summary fallback retain their existing meaning. Cached paths still bypass traversal.
- Verification: all four deep-deletion cases passed in the 25-test focused end-of-round run,
  along with existing deletion semantics, carried-summary statistics and work budgets.
  The exact command and isolated-prerequisite override are recorded in the
  [companion postmortem](carried-summary-statistics.md). No fail-before run was made in this
  review round, which permits verification only after all edits. Mutation and other
  pipeline gates remain with the outer executor.
- Follow-up: the maintainer removed the epoch reconstruction itself on 2026-12-11, keeping only
  the summary a transaction carries over its commits. An old path now comes from the older
  revision's own summary, which one diff opens once, so the reader-owned ancestor storage this fix
  added is gone with the component it belonged to. `getPath` on that summary has always been
  iterative, and `DeepDeletedPathInUpdateDiffTest.deepDeletionKeepsItsOldPath` still guards the
  depth.
- Lesson: [match traversal limits to public insertion](../LESSONS.md#traverse-publicly-accepted-depths-iteratively).
