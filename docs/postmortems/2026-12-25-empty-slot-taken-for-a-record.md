# Bug: a page with Dewey IDs could not be combined after a record had left it

- Fix / issue: no issue. Requirement:
  [VER-301](../../spec/VER-versioning-bitemporal.md#ver-301--versioning-strategy-equivalence).
- Symptom: `IndexOutOfBoundsException` from `PageLayout.getDeweyIdLength` when a revision was read. The
  revision could not be read at all.
- Trigger: Dewey IDs, a versioning type other than `FULL`, and values that grow until a record leaves its
  combined page, in a page where an older fragment names that record in an overflow page.
- Root cause: combining asks whether a newer inline record hides an older reference, and compares both.
  It did not check that the slot still holds a record. A record that has moved out leaves an empty slot,
  and the length of its Dewey ID was read from the bytes of a slot nobody owns.
- Why tests missed it: Dewey IDs and records that leave a page were tested, but not together.
- Regression test: `anOlderReferenceIsNotComparedWithTheEmptySlotOfAMovedRecord` in
  `VersioningTypeFsstMetadataCopyTest`: `./gradlew :sirix-core:test --tests
  '*VersioningTypeFsstMetadataCopyTest'`. It fails before the change. A random history found it.
- Lesson: see [Lessons](../LESSONS.md). Ask whether a slot is occupied before reading its lengths.
