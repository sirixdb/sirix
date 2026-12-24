# Bug: a resource with a restore window of 1 could not be read back

- Fix / issue: no issue. Requirement:
  [VER-307](../../spec/VER-versioning-bitemporal.md#ver-307--what-a-restore-window-promises).
- Symptom: `maxNumberOfRevisionsToRestore(1)` was accepted. Under `INCREMENTAL` and
  `SLIDING_SNAPSHOT` the resource could be written, but not read. Without assertions the first two
  revisions read correctly and the third lost most of its records without an error. `FULL` and
  `DIFFERENTIAL` were not affected.
- Trigger: create a resource with a window of 1 and one of the two versioning types, and commit.
  Creation commits revision 0, so the pages of revision 1 already have a predecessor.
- Root cause: a window of n leaves room for n - 1 older fragments. Both types added the previous
  fragment to the new page's list before they looked at the room, so a window of 1 listed one. The
  next read found two fragments where the window allows one. The rule that decides when a full page is
  due, `pages.size() == revToRestore`, compares for equality, so with two fragments and a window of 1
  it never applied: each commit stored a bare change and named only the change before it. Records
  older than two changes were no longer named by any page. An assertion was the only guard.
- Why tests missed it: the tests of versioning use windows of 2 and more. The specification named
  windows 1, 3 and larger as a planned test. The HOT index leaves, which bound their chain correctly,
  were tested with small windows.
- Regression tests: `./gradlew :sirix-core:test --tests '*RestoreWindow*' --tests
  '*AsyncFlushOwnedFragmentChainTest'`. The evidence manifest
  [restore-window-of-one.json](../../.github/evidence/restore-window-of-one.json) records that they
  fail before the change and pass after it.
- Lesson: see [Lessons](../LESSONS.md). Run every setting at its smallest accepted value.

## What worked before the change

Twelve page kinds, four versioning types, six to nine commits, every revision, in the same session and
after reopening. `FULL` and `DIFFERENTIAL` answered correctly everywhere, and so did all four types
with windows of 2, 3 and 5. With a window of 1, `INCREMENTAL` and `SLIDING_SNAPSHOT` behaved alike:

| Page kind | With assertions | Without assertions |
| --- | --- | --- |
| Document pages | revision 1 fails | revision 3 misses 57 of 60 records, revision 4 cannot be written |
| Path summary | revision 1 fails | revision 3 is read without end until memory runs out |
| Name dictionary | revision 1 fails | revision 3 misses 58 of 60 names |
| Changed nodes | revision 1 fails | revision 3 misses 56 of 60 entries, revision 4 cannot be written |
| Record to revisions | revision 2 fails | revision 4 misses 56 of 60 entries, revision 5 cannot be written |
| HOT path and CAS index | fails in the document and path summary pages | revision 3 is read without end until memory runs out |
| HOT name and valid-time index | fails in the document and path summary pages | reads are correct, revision 4 cannot be written |
| HOT projection, temporal aggregate, change log | correct | correct |

## The change

- With a window of 1 a written page names no older fragment. The existing rule then sees one fragment
  and a window of 1, and stores the page in full. A string stored compressed stays compressed.
- A page that names more fragments than its window admits is refused, on reads and on writes. A
  resource written by an earlier build with a window of 1 may have lost records, and nothing in a page
  says which. The column reader leaves such a page to the record path, which refuses it.
- Larger windows store and read what they did before. With a fixed clock and fixed identifiers, the
  twelve page kinds under four versioning types, with and without string compression, gave the same
  bytes before and after the change for windows of 2, 3, 5 and 8: 384 data files. Reading each
  revision of them from cold caches (4,224 reads) loaded the same number of fragments and made the
  same number of read calls.

## Found on the way

These have other causes and are not changed here.

- With `StringCompressionType.FSST` and a window of 2 or more, a page can lose strings under every type
  except `FULL`. It happens to a string that is longer than a record in a page may be, but was
  compressed to fit. Merging several fragments decompresses it, so it moves out of the page into a
  record of its own. The page being written is told to keep the slot, but it copies slots only from
  the merged page, finds none there, and drops the record. In a page of 1,024 records, all 128 such
  strings were gone from the first full page after a merge, without an error. String compression is off
  by default.
- A change to a vector index in a later transaction than the one that created it does not reach the
  disk, under any versioning type and window.
- The trie from Dewey IDs to record IDs is never created.
- No code reads the resource setting `deweyIdSiblingDistance`. No test sets it.

## Other settings without a test at their smallest accepted value

- `ResourceConfiguration.Builder.deweyIdSiblingDistance`, smallest value 2.
- `DatabaseConfiguration.setMaxSegmentAllocationSize`, smallest value 1 byte.
- `DatabaseNotifications(int)` and `-Dsirix.notifications.capacity`, smallest value 1.
- The tuning properties `-Dsirix.*`, most of which clamp to a smallest value of 0 or 1, were listed but
  not checked one by one.
