# Bug: a compressed XML text that cannot be read

- Fix / issue: [TXN-921](../../spec/TXN-transactions-durability.md#txn-921--a-value-is-stored-exactly-or-the-call-fails)
- Symptom: with `useTextCompression(true)` a text, comment or processing instruction of about 1,550 bytes committed, and
  reading it threw "incorrect header check".
- Trigger: a value that is compressed in memory and written outside its page.
- Root cause: `NodeKind.serialize` asked the node for its bytes, which decompressed the value, and then wrote the mark
  "compressed" as it had been before. Beside it, `Compression` used one `Deflater` and one `Inflater` for all threads,
  and waited without end for the rest of a compressed value that had been cut off.
- Why tests missed it: values in tests of this setting were short, and short values are stored in the page by another
  way. The setting is off by default.
- Regression test: `CompressedTextRoundTripTest`.
- Lesson: see [the lesson](../LESSONS.md). A getter that changes the object makes the order of two reads matter.
