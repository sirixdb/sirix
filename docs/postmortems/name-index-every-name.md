# Bug: member names without a key in a name index

- Fix / issue: [FMT-305](../../spec/FMT-disk-format.md#fmt-305--hot-routable-key-bound)
- Symptom: with a name index, inserting `{"":1}` threw "QNm local name cannot be null or empty". Inserting the
  members `"\u0000\u0000"` and `"\u0000"` threw "msdb of equal keys at index 0". JSON allows both names.
- Trigger: one member with the empty name; or two names that differ only in U+0000 at their end.
- Root cause: a key is the bytes of the name followed by a chunk number of four bytes, which begins with zeros. The
  empty name would have had no byte of its own and was refused in the serializer, after the record had been written.
  A name that ends in zeros gives a key that equals a shorter name's key up to zeros at the end, and the index splits
  a leaf at the first bit that is one in one key and zero in the other. There is none.
- Why tests missed it: a test skipped the empty name because "NameKeySerializer rejects an empty local name", and the
  documentation listed the zeros as an open question.
- Regression test: `NameIndexEveryMemberNameTest` and `NameKeyEveryNamePropertyTest`. All 11 cases fail before the
  repair and pass after it.
- Lesson: see [the lesson](../LESSONS.md). A form that a layout cannot express is a fault of the layout, not of the
  value.
