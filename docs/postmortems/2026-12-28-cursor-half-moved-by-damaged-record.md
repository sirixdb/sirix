# Bug: a cursor half moved by a damaged record

- Fix / issue: found while the page lookup of the cursor was specified
  ([JAPI-121](../../spec/JAPI-java-api.md#japi-121--a-cursor-holds-the-page-of-its-record)); fixed with
  the change that introduced that requirement.
- Symptom: `moveTo` threw on a record whose stored bytes end early, as it should. Afterwards the
  cursor still had its old node key, but a parent of -1 and sibling keys of 0. A caller that caught
  the exception and went on read links of no node.
- Trigger: a read-only cursor on a string value (JSON) or an element (XML), then a move to a record of
  the same kind that is stored in its generic form with a length of two bytes, on the same page or on
  another one. Any versioning type.
- Root cause: a cursor has one reusable record object per kind, so the record it stands on and the
  record it moves to share that object. The parser of the generic form writes the object field by
  field. The cursor's own state changed only after the parser returned, which looked like "all or
  nothing", but the object underneath had changed already.
- Why tests missed it: the tests of failed moves used absent and deleted keys, which are settled
  before anything is parsed, and compared the node key only. JAPI-105 asks for an unchanged position
  and did not say that this covers the values.
- Regression test: `CursorPageGuardTest.aMoveToADamagedRecordThrowsAndChangesNothing`, run by
  `./gradlew :sirix-core:test --tests '*CursorPageGuardTest'`. With the code before the change all
  eight cases (JSON and XML, four versioning types) fail with
  `expected: <[1427, STRING_VALUE, 1, 1426, 1428, -1, text 1425]> but was: <[1427, STRING_VALUE, -1, 0, 0, -1, text 1425]>`;
  with it they pass.
- Lesson: see the row on reusable records in [LESSONS.md](../LESSONS.md): a failed step has to be
  judged by everything the object can still answer, not by its key.
