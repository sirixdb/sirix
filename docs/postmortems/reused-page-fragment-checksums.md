# Bug: a reused record page retained older fragment checksums

- Fix / issue: [FMT-249](../../spec/FMT-disk-format.md#fmt-249--which-references-carry-a-checksum), `KeyValueLeafPage.reset`.
- Symptom: a reset page still carries the checksum list from its former fragment chain. Storable-page validation refuses the new page when its reference has no older fragments. A stale list of the expected length would describe the wrong fragments.
- Trigger: set a nonempty older-fragment checksum list, reset the reusable page, write a new record and validate it against an empty older-fragment chain.
- Root cause: reset discarded the old record data and references but did not clear the checksum metadata introduced with FMT-249. That metadata belongs to the old physical fragment chain, whose identity is discarded by reset.
- Why tests missed it: wire tests covered reading and validating checksum lists; they did not reuse the object that held one. No production reset caller was found in the reviewed branch.
- Regression test: `OlderFragmentChecksumsWireTest.aReusedRecordPageHasNoOlderFragments`. Before the repair, `./gradlew :sirix-core:test --tests io.sirix.page.OlderFragmentChecksumsWireTest.aReusedRecordPageHasNoOlderFragments` ran the test and failed with `IllegalStateException`: 2 checksums for 0 older fragments. After the repair all nine wire tests passed, including the reset regression.
- Lesson: when adding page metadata, test that reuse clears every field derived from the previous page identity. See [LESSONS](../LESSONS.md).
