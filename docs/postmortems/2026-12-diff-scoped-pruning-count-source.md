# Bug: Scoped computed reads discard immutable equality evidence

- Fix / issue: R1 and R4; [REST-304/307/308/309](../../spec/REST-api.md#rest-308--change-sources-and-identical-results).
- Symptom: a constant-size scoped response performs work proportional to a hidden
  unchanged subtree. Count availability is also independently inferred in three
  consumers, preventing the approved one-place count-option migration.
- Trigger: on a resource with `storeDiffs=false`, commit `[[many zeros],0]`,
  commit without edits, then expand the root value by `nodeId` or request its
  first child as a range. Both hash modes are affected.
- Root cause: source selection conflated the potentially unbounded whole-document
  page comparison with the constant-work immutable index-identity check. The
  scope guard disabled both, leaving the tree builder without pruning evidence.
  Separately, count availability lacked a request-level owner: page candidate
  sizing, tree sizing and wire metadata used separate hash-based predicates.
- Correction: check immutable document-index height, reference/fragment identity
  and name-page identity for every computed scope. Decline broader physical
  comparison for narrow scopes. Pass one request-level count-availability boolean
  to candidate and tree sizing and use it for descendant metadata; retain a
  separate hashing flag for the wire envelope.
- Why tests missed it: the existing sparse-page budget exercises whole-document
  reads with actual changes. Its scoped full-comparison control intentionally
  lacks equality evidence. It does not cover no-op revisions scoped by key or
  range. Existing count cases cannot prove ownership of the migration predicate.
- Regression test: `DiffReadScopedWorkBudgetTest` uses independently known
  fixture sizes and values, zero hidden-descendant positioning, equal work for
  1,000/10,000 hidden children, both root sides and range scopes, both hash modes
  and both storage backends. A real update below the hidden child is a nonzero
  counter and old-value control; an outside update checks range exclusion.
  Command: `./gradlew :sirix-core:test --tests io.sirix.budget.DiffReadScopedWorkBudgetTest --tests io.sirix.budget.DiffReadFixedPositionRunWorkBudgetTest`.
  The focused review execution passed all six cases without errors or skips;
  a temporary Gradle configuration excluded unrelated isolated task dependencies.
  Before-fix execution: at 17a1f8b91 with only its production change reverted
  (`DiffReadPageCandidates`, `DiffReadSerializer`, `DiffReadTree` restored to the
  parent) and the test kept, `scopedNoOpReadsDoNotVisitGrowingHiddenSubtrees` fails
  on both storage backends with `immutable hidden descendants must not be
  positioned`: expected 0, was 4,000. The missing candidates force `buildNode` to
  position the hidden children before collapsing them. With the change re-applied
  in the same tree, all four cases pass.
- Lesson: separate evidence acquisition cost from scope applicability, and give
  persisted capability availability one owner. See [lessons](../LESSONS.md).
  Count-option integration, full mutation/allocation verification and dedicated
  timed acceptance remain outer/follow-up gates, not results of this correction.
