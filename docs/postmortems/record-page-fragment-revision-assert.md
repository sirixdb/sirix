# Bug: a record-page fragment of another revision was merged without an error

- Fix / issue: fixed by the commit that adds this file; found while writing the design note for
  [#1395](https://github.com/sirixdb/sirix/issues/1395) (page references carry whole fragment
  chains). Requirement:
  [FMT-227](../../spec/FMT-disk-format.md#fmt-227--a-record-page-fragment-is-the-page-of-the-revision-its-chain-entry-names).
- Symptom: with DIFFERENTIAL, INCREMENTAL or SLIDING_SNAPSHOT versioning a record page is
  reconstructed from several fragments. If an older fragment in the file held another revision than
  its chain entry names, a build without Java assertions merged it into the page and answered
  records from it. No error was raised. The fragments are ordered by the revision they hold, so a
  fragment that claims a newer revision than it has wins over the really newer ones, and a reader
  gets old values. Expected: the read is refused with the corruption error. A build with assertions
  stopped with an `AssertionError`, which is not the corruption error and is not what a deployed
  build does. No damaged store was reported; the defect was found by reading the code.
- Trigger: five revisions that change the same record page with a restore window of 3, then
  rewrite the 32-bit revision in the stored image of the page that revision 3 wrote, reopen and
  read revision 5. The newest
  fragment of a page is protected by the checksum in its reference; an older fragment is reached
  through a chain entry, and a chain entry holds a revision and a key but no checksum. So the
  comparison of the two revisions is the only identity check an older fragment gets.
- Root cause: `NodeStorageEngineReader.getPreviousPageFragments` and `adoptFragmentBatch` stated
  that comparison as `assert chainEntry.revision() == fragment.getRevision()`. An `assert` is
  removed from the running program unless the JVM is started with `-ea`. The comparison guards
  bytes that come from the file, so it is input validation, and input validation was written in a
  form that exists only in test runs. The HOT leaf chain had the same comparison as an `if` that
  throws (`loadChainFragmentsGuarded`); the record-page chain was older code and was not brought in
  line when that check was written.
- Why tests missed it: every test JVM runs with assertions, so the comparison was always active
  where anyone looked. No test damaged an older fragment: the corruption tests flip bytes in pages
  that are reached through a checksummed reference, and those are refused by the checksum before
  the page is decoded. Nothing ran the read path without `-ea`, and no requirement said which
  error a fragment of another revision must raise.
- Regression test: `RecordPageFragmentRevisionCheckTest` damages the stored fragment as described
  and expects `SirixCorruptionException` with the fragment's key, once for a fragment read from the
  file and once for a fragment answered by the fragment cache, for the three versioning types that
  store chains; `anIntactChainStillReads` is the control. Expecting the error by type makes the
  test fail on the old code too, where the same damage raises `AssertionError`. Before the fix 6 of
  the 9 cases fail; with it all pass:

  ```sh
  ./gradlew :sirix-core:test --tests 'io.sirix.access.trx.page.RecordPageFragmentRevisionCheckTest'
  ```

- Not fixed here: a fragment that holds the named revision but belongs to another record page
  passes this check. A chain entry would need a checksum, or the reader a second comparison of the
  record page key; that belongs to the layout decision of #1395.
- Lesson: a check on stored bytes is never an `assert`; see [Lessons](../LESSONS.md).
