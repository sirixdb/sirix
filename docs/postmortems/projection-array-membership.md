# Bug: JSON projection attributed non-object elements as records

- Fix: TXN-914, JSON array projection membership and maintenance.
- Symptom: 168 of 400 generated histories at seed 42 failed on main with the original oracle.
  Eighty could not commit because projection maintenance threw. The oracle itself counted arbitrary
  array elements as rows, so correcting it cleared 55 of its assertion failures and exposed 88
  previously masked failures. With the object-only oracle 201 of 400 histories failed on main.
- Trigger: an array with a scalar or nested-array element, a replacement of such an array, or a
  change in whether a matching array exists. A direct-object field whose value is an array also
  exposed a separate presence error.
- Root cause: record attribution used an array-root PCR or any direct array child as proof of row
  membership. Notifications for nested descendants, and sometimes for the array itself, therefore
  staged row keys that did not denote direct object elements. The identity import and ordinary
  structural maintenance then attempted to locate or order rows that did not exist in their
  persisted units. The path summary of a fused named array is its array layer, so field extraction
  also missed the named field's presence when only the named PCR was registered.
- Why tests missed it: the record-array controls used only objects and the arbitrary-document
  oracle considered every array element a record. Direct edit tests did not mix object and
  non-object entries or remove the matching array. Covering-query admission did not distinguish
  a valid object-row projection from proof that the complete query source was covered.
- Regression test: `JsonProjectionMembershipTest` imports the original seed 42 and another seed,
  applies ordinary edits, tests both initial-build paths, and compares record identities, values
  and presence with independent document reads after commits and at historical revisions. Its
  `mixedArrayEdits` regression failed on the unmodified implementation in all four versioning
  types (extra row `[5, 7]` instead of `[5]`) and passed after the repair.
  `ProjectionIndexCatalogServingTest.mixedArrayCoveredRowsAgreeWithDocument` also checks that
  a covering query actually uses the projection on a pure array and falls back on a mixed source.
- Lesson: define row membership and source coverage separately, apply membership consistently to
  builders, ordinary notifications and identity deltas, and derive the independent oracle from
  document structure. See [Lessons](../LESSONS.md).
