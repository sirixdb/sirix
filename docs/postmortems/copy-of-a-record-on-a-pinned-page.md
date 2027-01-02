# Bug: an old copy of a record answers for a page that stays in the log

- Fix / issue: case 15 of the [loss search](../../LOSS-SEARCH.md); TXN-314.
- Symptom: wrong data in the files. The number of descendants of a record is too low, or its hash or its links are those
  of an earlier moment of the transaction. A removal can also end with "Descendant count of node ... would become
  negative".
- Trigger: a resource with a projection index, and a transaction that is large enough for background flushes. It changes
  an indexed value of a record, a flush finds that it cannot write the page of the record, and the transaction changes the
  record again without touching an indexed value. A flush cannot write a page if one of its overflow pages has no place in
  the file yet: a value larger than a whole batch of such pages, a value that goes out of line only when the page is
  encoded, or storage that cannot write ahead of the commit.
- Root cause: the projection index copies the records it has to look at again before each flush
  (`captureRecordForDeferredRead`), so that it need not read them back from the file. `getRecord` takes the copy when
  the page was not put into the log after the copy was made. A page that a flush cannot write is pinned: it stays in the
  log and is changed in place, without another put. So the copy stayed good by that test, and each change of the record
  started from it. An insert read the count 4 from the copy and stored 5, although the page had 5 already.
- Repair: when a flush pins a page, the log notes the generation of pinned pages for it, which is later than that of any
  copy. Reads then go to the page.
- Since when: main has it too; the test fails there in the same four ways.
- Why tests missed it: the tests of the copies use pages that the flush writes, and the tests of pinned pages have no
  projection index. The loss search found it with a flush after every six changed pages.
- Cost: one put into a map of primitives for each page a flush pins; nothing per record, nothing on the path of a read.
  Instructions in millions, before and after: loading 185.0 and 184.6 to 186.3 and 184.9, inserts 187.7 and 187.5 to
  187.5 and 187.5, building a projection index 698.0 to 697.9, one changed
  record under it 31.1 to 32.0 on both sides. Two runs of the same state differ by as much.
- Mutants of the changed lines: no note at all and a note for the pages of other indexes only are killed (4 failures
  each). A note for the pages of every index survives: a copy of a document record then loses its effect when another
  index pins a page of the same number, and the record is read from its page. The answer is the same and only the work
  is more. The condition stays; reviewed, no test.
- Stored bytes: the form is the same, only the wrong values are gone.
- Regression test: `CapturedRecordOfPinnedPageTest` (four kinds of change, with and without hashes, values in their page
  and out of line, one to three flushes before the first change; all four fail before).
- Lesson: a copy is good only while every way to change the original is known to end it
  ([lesson](../LESSONS.md), fragment `copy-of-a-record-on-a-pinned-page`).
