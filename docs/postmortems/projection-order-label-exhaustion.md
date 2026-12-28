# Bug: inserts at the front of an array exhaust a projection's order labels

- Fix / issue: FMT-310; reported for batches inserted at the front of an indexed array.
- Symptom: a commit fails with `projection structural-order spread exceeded 8 descents`, or with
  `projection Dewey order labels are not strictly increasing`. The transaction can only be rolled
  back. With moves the failure can also be silent. A commit can swap two projection rows.
- Trigger, on `main`: 200 inserts before the first element per commit fail after 50 commits, whether
  the array holds 200 or 20,000 records; batches of 50 after 184 commits, of 1,000 after 17. XML
  elements fail in the same way. 100 moves to random places per commit among 3,000 records fail after
  18 commits; a mix of inserts, moves and deletes committed two wrongly ordered revisions, then failed
  after 28. A smaller reproduction loads 1,800 records and moves the last record to position 1,025
  three times, then the last to 1,026, removes position 1,025 and commits (zero-based positions).
  Moving the last record to 1,025 again swaps rows 1,024 and 1,025 in the projection on commit.
  Batches in the middle, single records and one large transaction do not fail.
- Root cause: three defects in how `ProjectionStructuralOrderDirectory` chose labels.
  1. `Spread.between` spread each batch evenly over what was left before the first label and so left
     the next batch 1/(b+1) of it. Every second batch opened a new division. The rebalance that was
     to shorten labels covered at most 512 siblings on each side, and in batches of 50 or more none
     of these has a short label, so the labels stayed as long as they were. A spread gave up after
     following eight divisions.
  2. A moved node took its label from `SirixDeweyID.newBetween`, which returns its left bound for
     some pairs, such as `1.2.3` and `1.2.6.3`. Two siblings then had one label. Inside a row group
     the encoder refuses that; across the border of two row groups nothing did.
  3. The label of a container on the way to the records was never shortened, because it is part of the
     label of every row below it. It grew by a byte every four front inserts, towards the 16 KiB a
     label may have.
- Fix: runs placed at an open end keep a fixed step, so they do not divide what is left. Inserts,
  moves and containers take their label from one place. A label that still gets too long is shortened
  together with the siblings that were placed around it, after the pass that made it, and the rows
  below them follow. The cluster grows with the number of rows placed there, which bounds the cost per
  placed row. What is stored did not change.
- Why tests missed it: the tests of the rebalance prepended two records per commit and moved among 24.
  Both stay inside the window of 32 siblings that the rebalance could handle; its bound was tested
  with the sizes it was built for. No test compared the order of rows with the document after random
  moves, and none looked at the label of a container.
- Regression test: `ProjectionOrderLabelTest`, `ProjectionOrderLabelPropertyTest` and
  `ProjectionOrderHistoryPropertyTest`; their runs before and after the change are in
  `.github/evidence/projection-order-labels.json`.
- Lesson: a bound on the work of a repair step is no bound on what it has to repair. See
  [LESSONS.md](../LESSONS.md).

## Follow-up — an append crossing the division limit

- A two-record append could leave the second label nine divisions long, violating FMT-310 clause 3.
  Start with an eight-division local label ending in `Integer.MAX_VALUE - 18` and ask for the first
  new record's label. Its last division increases by 16. The second record needs a new division.
- The directory checked the depth of the last label it assigned but queued the requesting record for
  shortening. The first record was still short enough, so the repair skipped it. The earlier test
  checked increasing labels through a carry without running the shortening step.
- Both append and spread now return the tail label and queue its key when needed. A spread has one
  depth throughout and an append can only increase in depth. Neither path needs an extra slot read.
- `ProjectionOrderLabelTest.anAppendRunIsShortenedEvenWhenItsFirstLabelStillFits` exercises the
  directory and applies the queued repairs. It failed with nine divisions before the change and
  passes with the tail selected. See the batch boundary lesson in [LESSONS.md](../LESSONS.md).

## Follow-up — shortening during a partial structural batch

- A container entering the projected path with 257 records can require a ninth local division.
  The first 256-row flush shortened the container and queued every descendant, including the final
  record whose insertion provenance had not yet been submitted. Strict missing-row validation then
  rejected the valid move. Identity imports also retained labels across these flushes, so an early
  shortening could invalidate labels saved for later batches.
- The shared structural batch boundary now applies pending rows only. Structural completion and
  identity-import commit shorten labels after all removal and insertion batches finish.
  Missing-row checks and streaming batch limits remain unchanged.
- `ProjectionOrderLabelTest.batchedContainerEntriesFinishBeforeLabelsAreShortened` narrows a
  container interval repeatedly, moves 257 previously unindexed records into it, compares every
  committed row with a separately maintained document list after reopening, and replays those
  revisions through identity import. Premature relabelling can reject the move or corrupt row order.
- Lesson: a storage flush is not the completion boundary of the logical operation that owns labels.

## Follow-up — repeated allocation during a leaf rewrite

- Inserting one record into the same gap for 300 commits raised writer allocation by 0.31%
  against main. Longer labels made copied rows outgrow the initial 4 KiB lane. Each expansion
  allocated another array and copied the preceding bytes, even though the writer already had
  every label in the planned group.
- The writer now reserves one lane for the prefix that fits the existing row and byte limits.
  The last append needs room for its temporary four-byte ordinal even when its label is shorter.
  The append checks still decide the split.
- `ProjectionStructuralOrderAllocationTest.rewritingKnownLabelsNeedsOneBoundedLane` observed
  the array replacement before the fix. `rewritingStopsAtTheFirstLabelThatCannotFit` covers
  the byte limit and the start of the next leaf.
