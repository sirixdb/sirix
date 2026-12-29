# Bug: half a surrogate pair stored as a question mark

- Fix / issue: [TXN-921](../../spec/TXN-transactions-durability.md#txn-921--a-value-is-stored-exactly-or-the-call-fails)
- Symptom: `setStringValue("\uD800")` committed and read back as `?`. The member names `"a\uD800"` and `"a?"` were two
  members of one name. Inserted strings, member names, every kind of load, commit messages, the author's name and index
  definitions behaved the same. A file that is not UTF-8 was loaded with U+FFFD in the place of its bytes.
- Trigger: any text with half a surrogate pair; for a load from a file or a stream, bytes that are not UTF-8.
- Root cause: `String.getBytes` and a `CharsetEncoder` with `CodingErrorAction.REPLACE` replace what UTF-8 cannot say
  and report nothing, and so does `new InputStreamReader(stream)` for the bytes. Every route into the store used one of
  them.
- Why tests missed it: the tests for Unicode used valid pairs, and one test fixed the replacement as the expected
  result, because two loaders should agree.
- Regression test: `HalfSurrogatePairTest` (every call and every loader), `IndexDefinitionTextTest`,
  `JsonFidelityPropertyTest`.
- Lesson: see [the lesson](../LESSONS.md). Two routes that agree can both be wrong.
