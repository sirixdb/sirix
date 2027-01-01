# Bug: a large slab had no chunks, and damaged text was read as text

- Fix / issue: the commit that adds this file.
- Symptom: found by reading. `ChangeLogStorage.write` counted the chunks of a slab as `(length + 2047) / 2048` in
  `int`. For a slab of 2,147,481,601 bytes and more, up to the limit of 2,147,483,639, the number was negative: the
  directory was written, no chunk was, and the commit succeeded. The text of a change was written with `?` in the
  place of half a surrogate pair, and bytes that are not UTF-8 were read as U+FFFD.
- Trigger: one commit with changes of about 2 GiB in one projection; a damaged string in a slab or in a group key.
- Root cause: the addition leaves the range below the permitted length, while the reader calculated in `long`.
  `String.getBytes` and `new String` replace what they cannot say; the exact pair in `Utf8` came later than this codec
  and was not used here.
- Why tests missed it: the size limit is tested with a small buffer, and the tests of damaged bytes covered numbers
  and lengths, not the bytes of a text. A value with half a pair cannot be stored since TXN-921, so no user reaches the
  writer's side.
- Regression test: `ChangeLogTextTest`. Before, its three groups on chunks, halves and damaged bytes failed; the
  round trip passed.
- Lesson: a limit is tested at the limit, on the numbers if the bytes do not fit into a test
  ([lesson](../lessons.d/change-log-chunks-and-text.md)).
