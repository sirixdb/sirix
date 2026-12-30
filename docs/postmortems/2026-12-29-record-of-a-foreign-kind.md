# Bug: a damaged record read as an absent node

- Fix / issue: found by a test for the mutants of the page lookup of the cursor
  ([JAPI-119](../../spec/JAPI-java-api.md#japi-119--a-cursor-holds-the-page-of-its-record)).
- Symptom: none was reported. If the stored kind of a document record is changed to one that only
  another index uses, `moveTo` returned `false`: the damage looked like a node that does not exist.
- Trigger: a directory entry of a document page that names the kind `PATH`, then a move to that
  record. JSON and XML, any versioning type.
- Root cause: a cursor has one view for each kind of document node. For any other kind the move fell
  back to reading the record as an object. That path reads the bytes in the wrong layout, and
  `moveToLegacy` answers `false` when reading fails.
- Why tests missed it: the tests of damaged records used a kind that does not exist, which fails
  earlier. No test executed the fallback; the mutation run showed it as not covered.
- Regression test: `CursorPageGuardTest.aMoveToADamagedRecordThrowsAndChangesNothing`, run by
  `./gradlew :sirix-core:test --tests '*CursorPageGuardTest'`. Without the repair all eight cases (JSON
  and XML, four versioning types) fail with `Expected java.lang.RuntimeException to be thrown, but
  nothing was thrown`; with it they pass.
- Lesson: see the row on a fallback for damaged input in [LESSONS.md](../LESSONS.md).
