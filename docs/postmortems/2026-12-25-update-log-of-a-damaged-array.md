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
  per round. The same resolver walks up the ancestors to reach the next array level, and ignored the
  result of those moves as well; `getParentKind()` even moves up, reads a kind and discards whether the
  move worked. A lost ancestor therefore left the cursor on its own level, and the index counted there
  was written into the position of the level above it.
- Why tests missed it: every test uses undamaged resources, where the move cannot fail. The memo that an
  element cannot be counted was also only read on the route without ingest ordinals; a commit that
  inserts hands them over, and the lookup overwrote the memo with "not known yet" and walked to the
  missing element once per element.
- Regression test: `aMissingElementLeavesThePositionsBehindItOpen` and
  `aMissingElementBetweenTwoArraysLeavesThePositionsAboveItOpen` in
  `JsonDiffSerializerArrayPositionTest`: `./gradlew :sirix-core:test --tests
  '*JsonDiffSerializerArrayPositionTest'`. They fail before the change, the second with
  `/[0]/items/[1]` for an element whose outer position cannot be counted. The cost of both routes is
  bounded by `elementsBehindAMissingOneCostOneWalkTogether` and
  `elementsBehindAMissingOneCostOneWalkTogetherWithIngestHints` in
  `JsonDiffArrayPositionWorkBudgetTest`.
- Lesson: see [Lessons](../LESSONS.md). Use the result of a move as the condition of a loop.

## The change

The count stops at the missing element. The log leaves the position open, as `[]`. The walk up the
ancestors stops at a level the revision no longer holds, and leaves that position and every one above
it open too. Positions before the missing element, below it, and in other arrays, are counted as
before, and the paths of undamaged resources are unchanged, byte for byte. Inside the walk the memo is
now read before the ingest ordinals, so one walk still settles every element behind the missing one. An
element whose own ordinal the commit hands over keeps it, and that ordinal still counts the records the
revision does not hold ([VER-301](../../spec/VER-versioning-bitemporal.md#ver-301--versioning-strategy-equivalence)).
