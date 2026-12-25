# Bug: a commit ran out of memory when an array element was missing

- Fix / issue: no issue. Requirement:
  [VER-301](../../spec/VER-versioning-bitemporal.md#ver-301--versioning-strategy-equivalence).
- Symptom: on a resource that had lost records, every commit that changed an element behind a lost one
  ran until memory was used up. The revision was stored, but the transaction ended with "Revision 8 is
  durably committed, but post-commit cleanup failed" and could not go on.
- Trigger: the default settings, a JSON array, and an element that its right sibling names but the
  revision does not hold. [Records lost from a merged page](2026-12-25-records-lost-from-a-merged-page.md)
  leaves such arrays behind.
- Root cause: the update log names a changed element by its position. The position is counted by
  moving left until there is no left sibling. The result of the move was ignored. When it fails, the
  transaction stays where it is and still has a left sibling, so the loop never ended and stored one key
  per round.
- Why tests missed it: every test uses undamaged resources, where the move cannot fail.
- Regression test: `aMissingElementLeavesThePositionsBehindItOpen` in
  `JsonDiffSerializerArrayPositionTest`: `./gradlew :sirix-core:test --tests
  '*JsonDiffSerializerArrayPositionTest'`. It fails before the change.
- Lesson: see [Lessons](../LESSONS.md). Use the result of a move as the condition of a loop.

## The change

The count stops at the missing element. The log leaves the position open, as `[]`. Positions before the
missing element, and in other arrays, are counted as before.
