# Bug: The singleton reader of a processing instruction read a hash nobody wrote

- Fix / issue: descendant counts, step 2 (FMT-501); `PINode.readFrom` consumes the fields
  `NodeKind.PROCESSING_INSTRUCTION.serialize` writes and no others. Before the change the reader
  consumed, when `hashType` was not `NONE`, an 8-byte hash that the writer never wrote and then the
  descendant count that the writer did write, which left it 8 bytes ahead of the image. With this
  change neither half writes or consumes either field.
- Symptom: On a resource with `hashKind` ROLLING, moving a cursor onto a processing instruction
  whose record was stored generically desynced the reader by 8 bytes, so the compressed flag, the
  payload length and the payload were all taken from the wrong offsets. The payload length came out
  negative and the first read of the value threw `java.lang.NegativeArraySizeException: -50`.
  Nothing was wrong on disk: the record was written correctly and read back correctly by the kind's
  own reader of the same bytes.
- Reachable from a public call. The sequence, taken from a stack trace of the read:
  `XmlNodeReadOnlyTrx.moveToFirstChild()` (equally `moveToRightSibling()`, `moveTo()`) ->
  `AbstractNodeReadOnlyTrx.moveTo` -> `AbstractNodeReadOnlyTrx.moveToSingleton` ->
  `AbstractNodeReadOnlyTrx.populateSingleton` -> `PINode.readFrom`, and then the first value read.
  The condition is the slot's directory kind id: zero, the raw-record sentinel, sends the record to
  `populateSingleton`, while a flyweight kind id binds it to the page and never calls `readFrom`. A
  processing instruction is filed under the sentinel when it is stored generically, which happens
  when `XmlNodeFactoryImpl.createPINode` cannot reserve `64 + content.length` heap bytes within the
  1023-byte per-record cap — from a content of 960 bytes on, whatever the image carries — while its
  generic image still fits inline. With this change's writer that image is the content plus 19
  bytes, so the band ends at a content of 1003 bytes; on the merge base the image carried the count
  as well, one byte for a leaf's zero, so its band ended about one byte lower. Beyond the band the
  record moves to an overflow page, which the read path resolves through the record persister
  instead. Measured on an XML resource without Dewey IDs, with the merge base's reader against this
  change's writer: of 164 processing instructions with contents of 860 to 1023 bytes, exactly the
  44 with contents of 960 to 1003 bytes went through `readFrom`, and all 44 failed.
- Trigger: `insertPIAsFirstChild("t", "c".repeat(980))` on an XML resource created with `hashKind`
  ROLLING, then `commit()`, a fresh session after `Databases.clearGlobalCaches()`, a cursor move
  onto the record and `getValue()`.
- Root cause: `readFrom` and the kind's `serialize` are the two halves of one format — the image a
  generically stored record occupies in a slot. The writer wrote the child count and, under a hash
  kind other than `NONE`, a descendant count; the reader consumed the child count, then an 8-byte
  hash the image has no field for, then the count. A processing instruction is a leaf: FMT-501 gives
  it no count field and `NodeKind` writes it no hash, so the reader's whole conditional block was a
  leftover of a format that had both. The halves sit in different files, nothing checks them against
  each other, and a reader that consumes too much fails silently until the surplus runs past the
  record.
- Why tests missed it: every test that stored a processing instruction stored a short content, which
  the factory writes directly as a flyweight record — a form this reader is never used for. The
  generic form appears only in a narrow band of content lengths, 44 of them with this change's
  writer, that no test used. The format tests did not close the gap either: the golden images cover
  the flyweight heap image and the codec image byte for byte, but no test read a record back through
  `readFrom` or checked where that reader leaves the stream, which is the only assertion that
  catches a reader consuming a field the writer does not write.
- Regression test: `PISingletonReaderTest`, over the three legal pairs of `descendantCounts` and
  `hashKind` (ROLLING without counts is refused by CONF-110) plus the public-API case.
  `./gradlew :sirix-core:test --tests 'io.sirix.node.xml.PISingletonReaderTest'`. Run once with both
  halves of the merge base put back — the body of `PINode.readFrom` and the
  `PROCESSING_INSTRUCTION` writer and reader of `NodeKind` — two of the four cases fail on that arm.
  `theReaderConsumesExactlyTheWrittenImage` with `counts=true hashes=ROLLING` fails on the first
  record's value with `java.lang.NegativeArraySizeException: -31` out of `PINode.parseLazyValue`:
  the reader is 8 bytes ahead when it reads the compressed flag, so the payload length it takes next
  is not the written one, and it never reaches the position assertion. The same method under
  `hashKind` NONE passes with either `descendantCounts`, because both restored halves sit behind
  `hashType != NONE`. `aLargeProcessingInstructionSurvivesAReopen` fails on `getValue()` of the
  stored record with `java.lang.NegativeArraySizeException: -50`. All four cases pass with the
  halves of this change. The 13-bytes-written-against-17-read value of the first record, quoted by
  the earlier write-up, and the 44 of 164 records above come from the other arm — the merge base's
  reader against this change's writer, where the reader is 8 bytes plus the count varint ahead; the
  -50 was measured on both arms.
- Lesson: A record's `readFrom` and its kind's `serialize` are one format in two files. A test for
  either has to write with one and read with the other, and assert the position the reader leaves
  the stream at — a surplus field is invisible until a record is long enough for the surplus to
  matter. See [LESSONS.md](../LESSONS.md).
