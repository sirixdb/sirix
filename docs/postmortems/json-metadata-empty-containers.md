# Bug: a metadata read wrote an empty object as `[{}]` and a cut-off object as malformed JSON

- Fix / issue: [#1634](https://github.com/sirixdb/sirix/issues/1634) and
  [#1615](https://github.com/sirixdb/sirix/issues/1615), fixed in one change.
- Symptom: with `withMetaData`, the empty object of an object member read `"value":[{}]` instead of
  `"value":{}`, so it looked like an array holding one record without `metadata`. With
  `numberOfNodes` added, an object whose first member no longer fitted the limit read `"value":[{]`,
  which no JSON parser accepts. Every REST metadata read, its record pages and the CLI's metadata
  read were affected.
- Trigger: `{"a":{}}` read with `withMetaData=nodeKey`; `{"k0":1}` read with
  `withMetaData=nodeKey&numberOfNodes=1`.
- Root cause: in the metadata form an object's members are an array of records, and the object's
  own case writes `[{`: the array and the first record's brace. Both are owed only if a member
  follows. `JsonSerializer` wrote them for a named object whether or not it had members.
  `JsonLimitedSerializer` knew about missing members and about `maxLevel` before it wrote the
  brackets, but tested `numberOfNodes` only when it had already moved to the first member; it then
  left without writing the record whose brace was open, and the close wrote `]}`.
- Why tests missed it: the serializer tests compared a few documents with fixed texts. None held an
  empty object in metadata form without a limit, and none combined `withMetaData` with a node limit
  that falls right after an object starts. No test parsed the answers of the parameter combinations.
  The schema check of the REST suites met both faults, and its schema and its property test were
  widened to accept or avoid them.
- Regression test: `JsonReadTableTest` reads every node of 31 small documents with every combination
  of the parameters and compares each answer with one derived from the document text;
  `JsonReadPropertyTest` does the same for random documents. Before the fix 15 documents and the
  property failed, for example `546 of 19200 answers are wrong` for `[{},[],{"a":{}},1]`; after it
  none does. `JsonReadHttpTest` and `JsonReadCommandTest` repeat the table through the REST route and
  the CLI. Run with
  `./gradlew :sirix-core:test --tests '*JsonReadTableTest' --tests '*JsonReadPropertyTest'`.
- Lesson: decide whether a child follows, limits included, before writing the opening bracket, and
  check a serializer over the product of its parameters against the stored document
  ([LESSONS](../LESSONS.md)).
