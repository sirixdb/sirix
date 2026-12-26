# Bug: string compression changed what a page holds

- Fix / issue: no issue. Requirement:
  [VER-301](../../spec/VER-versioning-bitemporal.md#ver-301--versioning-strategy-equivalence).
- Symptom: with `StringCompressionType.FSST`, which is off by default, a commit silently changed the
  records of the pages it wrote. Three forms, the first two under every versioning type:
  1. Values were lost. In an object of 1,000 members with 200 characters each, 550 values were gone
     after the first commit and 996 after the second.
  2. Every compressed string lost its Dewey ID.
  3. A renamed member had compressed bytes as its value, when its page was combined from several
     fragments. Seen under `SLIDING_SNAPSHOT` only.
- Trigger: 1. a page whose heap is full when its strings are compressed. 2. `useDeweyIDs(true)`.
  3. `setObjectKeyName` on a string that an earlier commit compressed.
- Root cause: a page compresses its strings while it is written, by storing each one again.
  1. A page without room for the copy keeps the record object instead, to be stored elsewhere later. The
     pass hands over one reusable object for all strings, so each of these records ended up as the last
     string.
  2. The reusable object is bound to a slot, and binding does not read the Dewey ID. The copy was
     stored without one.
  3. A compressed string can be read only with the symbol table of its page. A rename takes the string
     from the page it was read from to the page being written. A page combined from several fragments
     has no table, because its strings were decompressed, and kept the bytes as they were.
- Why tests missed it: the tests of compression used pages with room, no Dewey IDs, and compared values
  before the page was written again. The renames of the existing tests used short values or none.
- Regression test: `./gradlew :sirix-core:test --tests '*StringCompressionKeepsRecordsTest'`, 28 cases.
  21 fail before the change.
- Lesson: see [Lessons](../LESSONS.md). A pass that only saves space may keep a record as it is, but it
  may not depend on room, and it copies every part of a record.

## The change

A string is compressed only if its page has room for the copy. The copy takes the Dewey ID along. A
string that reaches a page with another table, or none, is decompressed first.

With Dewey IDs and compression, a resource now stores the Dewey IDs, and is larger by them. Without
Dewey IDs, the size and the number of reads are what they were.

## Resources written before the change

Values that were lost are not in the page any more. Earlier revisions hold them if they were written
before the loss. The pages do not tell which resources are affected. Create a resource with
`StringCompressionType.FSST` again from its source.
