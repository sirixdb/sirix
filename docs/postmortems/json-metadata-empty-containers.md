# Bug: a metadata read wrote the empty object of an object member as `[{}]`

- Fix / issue: [#1634](https://github.com/sirixdb/sirix/issues/1634). The related
  [#1615](https://github.com/sirixdb/sirix/issues/1615), malformed JSON when `numberOfNodes` cut the
  first child of a container, was fixed before in
  [#1664](https://github.com/sirixdb/sirix/pull/1664).
- Symptom: with `withMetaData`, the empty object of an object member read `"value":[{}]` instead of
  `"value":{}`, so it looked like an array holding one record without `metadata`. REST metadata
  reads, their record pages and the CLI's metadata read were affected. A read with `maxLevel`,
  `maxChildren` or `numberOfNodes` was not.
- Trigger: `{"a":{}}` read with `withMetaData=nodeKey`.
- Root cause: in the metadata form an object's members are an array of records, and the object's
  own case writes `[{`: the array and the first record's brace. Both are owed only if a member
  follows. `JsonSerializer` wrote them for the object of a member whether or not it had members.
  `JsonLimitedSerializer`, which serves the reads with a limit, asked first, so the same node had
  two forms depending on the parameters.
- Why tests missed it: the serializer tests compared a few documents with fixed texts, and none held
  an empty object in metadata form without a limit. The sweep that has one checked only that the
  answer parses, and `[{}]` does. The schema check of the REST suites met the fault, and its schema
  was widened to accept it.
- Regression test: `JsonReadTableTest` reads every node of 31 small documents with every combination
  of the parameters and compares each answer with one derived from the document text;
  `JsonReadPropertyTest` does the same for random documents. Before the fix the seven documents that
  hold an empty object as a member and the property failed, for example
  `42 of 19200 answers are wrong` for `[{},[],{"a":{}},1]`; after it none does. `JsonReadHttpTest`
  and `JsonReadCommandTest` repeat a smaller table through the REST route and the CLI. Run with
  `./gradlew :sirix-core:test --tests '*JsonReadTableTest' --tests '*JsonReadPropertyTest'`.
- Found on the way, in the same reads and repaired with it:
  - `maxLevel` and `maxChildren` were cast to `int`, so `maxLevel=4294967297` answered as
    `maxLevel=1`. The tests used small limits only. They are now clamped, and
    `JsonReadTableTest.aLimitTheDocumentDoesNotReachLimitsNothing` reads with limits beyond 32 bits
    and below 1.
  - With `withMetaData` and `prettyPrint` the metadata object of a member was opened with an indent
    and closed without one when the member had no children. Every later line moved two spaces to
    the right, so the answer grew with the square of the number of empty members: 4,000 records
    `{"a":{},"b":[]}` took 1.09 GB, now 3.4 MB. An answer that parses hid this too. The start of a
    read at a member and the entries of a revision envelope had the same imbalance. `JsonReadModel`
    now checks the whole layout of every pretty-printed answer, and
    `JsonReadTableTest.aPrettyPrintedAnswerGrowsWithTheNumberOfRecords` holds its length: 500 records
    take at most about twice what 250 take. Before the fix they took 3.9 times as much.
  - The layout check found two more in plain reads with `prettyPrint`: a read at an empty member was
    written on one line, `{"a": {}}`, and an object whose first member `numberOfNodes` cut was
    `{`, a blank line and `}` instead of `{}`.
- Lesson: decide whether a child follows before writing the opening bracket, and compare a
  serializer's answers with the stored document over the product of its parameters, limits beyond 32
  bits and white space included; that an answer parses is not enough ([LESSONS](../LESSONS.md)).
