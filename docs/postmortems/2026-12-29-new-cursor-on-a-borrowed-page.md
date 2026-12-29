# Bug: a new cursor stood on a page it did not hold

- Fix / issue: found by the review of the page lookup of the cursor
  ([JAPI-114](../../spec/JAPI-java-api.md#japi-114--a-cursor-holds-the-page-of-its-record)); fixed with
  the change that introduced that requirement.
- Symptom: none was reported. A read-only cursor that had not moved yet stood on the document root,
  bound to the memory of a page that no guard of the cursor protected. Once the page was evicted, its
  memory could be freed or reused while the cursor still read its record there.
- Trigger: open a read-only cursor, read any record through its storage engine reader or try a move
  that fails on another page, evict, read the record the cursor stands on. JSON and XML, any
  versioning type.
- Root cause: the document root is read by the storage engine reader before the cursor exists. The
  reader holds one page, the one it read last, and lets go of it on its next read. The cursor took the
  record and not the page, so the record outlived the hold on its bytes. Every later record is bound
  by a move, which takes the guard; the first one is not reached by a move.
- Why tests missed it: every test of held pages moved first. A page in the cache of a small test is
  not evicted, so the values stayed right.
- Regression test: `CursorPageGuardTest.aNewCursorHoldsThePageOfTheDocumentRoot`, run by
  `./gradlew :sirix-core:test --tests '*CursorPageGuardTest'`. Without the repair all eight cases (JSON
  and XML, four versioning types) fail with
  `what else is read does not give the page up ==> expected: <1> but was: <0>`; with it they pass.
- Lesson: see the row on the first record of a cursor in [LESSONS.md](../LESSONS.md): a rule about
  every state has to be checked in the state an object is created in.
