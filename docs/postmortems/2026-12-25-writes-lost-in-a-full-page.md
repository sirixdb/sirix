# Bug: Writes lost when a record leaves a full page

- Fix / issue: [#1694](https://github.com/sirixdb/sirix/issues/1694),
  [#1696](https://github.com/sirixdb/sirix/issues/1696), TXN-912, TXN-911. Both reports are about
  release 1.0.0-beta7 and do not occur on `main`: `09a20540c` keeps a record that its page has no room
  for, and `8fe5ed9fd` corrects the size bound of `ByteRunCodec`. The search for other operations with
  the same shape found the faults below, which `main` had.
- Symptom:
  1. `setBooleanValue` on an array element threw a `NullPointerException` from revision 64 on, after it
     had changed the value, when another record of the page was changed first.
  2. XML hashes were wrong after a move, an insert below a grandchild or an import into a full page,
     and after a move on a resource that stores no child counts.
  3. `setName` of an XML element lost the prefix of the new name in a full page.
  4. `replaceObjectRecordValue` failed half-way with a `ClassCastException` after an automatic flush.
  5. A JSON move linked wrong records, or failed half-way, when an automatic flush fell into it.
- Trigger: A page holds at most 256 KiB, and each rewrite of a record takes new room in it. About 290
  rewrites of one text of 900 characters fill it. The next record that grows is kept outside the page.
  `FullPageWriteTest` holds the smallest sequence for each case.
- Root cause: The node transactions change a record through a reusable object bound to the page's
  memory. When the changed record no longer fits, the page stores a *copy*, and the object is left
  without a page. A further change of the same object then reaches nothing unless the caller stores
  the object again. The invariant broken is: after each change that can resize a record, the record is
  stored before the object is used for anything else.
  1. The setter took the object of the read cursor, which has no page to grow in.
  2. The hash maintenance of a move, an insert and an import changed the count and then the hash of an
     ancestor, and stored neither. The move also counted children that the resource does not store, so
     the count, and the hash made from it, depended on where the record was kept.
  3. `setName` set the keys of URI, prefix and local name in a row, without storing the record.
  4. Different: the path summary replaces a cached path class by the record read back from its page,
     which has no name, so the class was not found under its name when it had to be removed.
  5. Different: the move used a record read before the point where the transaction may flush. The
     check for a changed epoch compared the writer, which an automatic flush keeps. The
     [same fault in XML](xml-move-record-read-before-auto-commit.md) was repaired without it.
- Why tests missed it: Tests of large values used one or two records, and tests of many records used
  small ones, so no page was ever full while a record in it grew. Each record leaves its page only
  once, so a test needs many records at the limit. Fault 1 needs a revision number that takes another
  byte. No test compared all records with a model after each call.
- Regression test: `FullPageWriteTest` (1 to 3, and the two reported programs),
  `PathClassLookupAfterCommitTest` (4), `JsonAutoCommitMoveTest` (5), the property
  `FullPageWritePropertyTest.everyWriteTakesEffect`, and `WriteCursorAccessorTest`.
  `./gradlew :sirix-core:test --tests 'io.sirix.access.trx.node.*Write*Test'`.
  `.github/evidence/writes-lost-in-a-full-page.json` records that the first three fail before the
  change. The property and `WriteCursorAccessorTest` pass there now: they found faults that `main` has
  since repaired, in [string compression](2026-12-25-string-compression-loses-content.md) and in the
  [cursor of a write transaction](2026-12-25-writer-misreads-general-records.md). They stay as a guard.
- Lesson: Store a record after every change that can resize it, before the next change of the same
  object. Test each writing operation in a page that is full, against a model of every record. See
  [LESSONS.md](../LESSONS.md).
