# Bug: a removed JSON node that comes back with its old key has lost its history

- Fix / issue: case 27 of the [loss search](../../LOSS-SEARCH.md); VER-104, VER-207.
- Symptom: `copyNodeWithKey` gave a removed node its old key again. From that revision on, the store said that the node was
  made there: `getRecordChangeRevisions`, `jn:first-existing` and the axis over all times left out every older revision.
- What is lost: the history of that node in the new and every later revision. Its older revisions are intact.
- Trigger: a program calls `copyNodeWithKey` with a node whose key a committed revision of the target has used. No part of the
  product does: the import of changes, the copy of a history and the revert have ways of their own, and XML has no such call.
- Root cause: two contracts that exclude each other. By VER-104 a key is made once, and the history of a node, the axes, `sdb:item-history`
  and the check before a conditional write rely on it: only a revert brings a node back. The interface promised that "a deleted
  key may be restored". The insert behind it starts a new history, which is right for a new key only.
- Repair: the call refuses a key that is not above the highest key of the last committed revision. The writer keeps this number
  when it is made; it is not stored. A key that only the open transaction has used is taken as before. If a commit is due
  that would run before the copy, its keys count as used, and the refusal comes before that commit. The transaction
  stays usable, and the message names the key and what to do instead.
- How it was found: the loss search made the calls that no history had made before.
- Since when: from the start of the call. Main has the same code.
- Why tests missed it: `explicitCopyRecreatesDeletedSlots` compared the nodes, the indexes and the hashes of the node that
  came back, and not its history. It is the test of the refusal now.
- Stored bytes: unchanged. One comparison for each call, and nothing for any other insert.
- Regression test: `CopyNodeWithUsedKeyTest`, with the keys just at and above the highest one, after a rollback, after a revert, with a
  commit and with a flush that is due; `JsonDeletedKeyRegressionTest.explicitCopyDoesNotRecreateDeletedSlots`, every versioning type.
  The loss search makes the call in every JSON history and expects the refusal.
- Lesson: a promise of the interface is held against the rules that others rely on ([lesson](../LESSONS.md), fragment
  `removed-key-given-again`).
