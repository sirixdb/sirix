# Bug: JSON projection attributed array containers and descendants as rows

- Fix: TXN-914, JSON array projection membership and maintenance.
- Symptom: 168 of 400 generated histories at seed 42 failed on main with the original oracle.
  Eighty could not commit because projection maintenance threw.
- Trigger: an array containing nested arrays or scalars, replacing a matching array, or
  changing whether a matching array exists. An array-valued field exposed a separate
  presence error.
- Root cause: record attribution used an array-root PCR as proof of row membership.
  Notifications for nested descendants, and sometimes for the array itself, therefore
  staged row keys that did not denote direct elements. Identity import and ordinary
  structural maintenance then attempted to locate or order rows that did not exist in
  their persisted units. The path summary of a fused named array is its array layer, so
  field extraction also missed the named field’s presence when only the named PCR was registered.
  Field PCRs below a nested-array element must be excluded from row extraction, even when
  a declaration explicitly names those paths.
- Why tests missed it: the record-array controls used only objects and did not exercise
  transitions between array and non-array roots. The original arbitrary-document oracle
  correctly counted all direct array elements as rows. An initial object-only interpretation
  also broke existing null-row serving and stress tests.
- Regression tests: `JsonProjectionMembershipTest` imports the original seed 42 and other
  histories, applies ordinary edits, tests both initial-build paths, and compares identities,
  values and presence with independent document reads after commits and at historical revisions.
  It also checks field absence for nested arrays in both build routes and after import.
  `ProjectionIndexCatalogServingTest.mixedArrayCoveredRowsAgreeWithDocument` compares query
  results with and without projection serving.
- Lesson: determine membership using the actual parent array and its path. Keep rows for all
  direct elements, and verify query eligibility against document semantics.
  See [Lessons](../LESSONS.md).

## CI follow-up: deterministic mutation evidence

The 400-history runs did not distinguish every changed attribution decision. Fixed shape
transitions are needed alongside randomized exploration. `fixedMixedShapeHistories` now exercises
fixed document, field and element kind transitions through imports and direct edits, using the
same independent direct-child document oracle. `initialBuildTraversalParity` applies that oracle
to the generic and pruned builders. The named-array field edit test verifies presence changes
without replacing its enclosing row. The descendant field test verifies that only an object row
supplies a nested field, and the parent-key notification test verifies that a stored nested array
reported with its enclosing array PCR still starts a row. The mutation associations include
existing nested path, exact-root, load lifecycle and XML integration contracts.
The randomized properties carry the mutation lane's `benchmark` exclusion tag; the normal core
test task still executes them. The builder checks that a projection root is declared before
classifying its final path step.
