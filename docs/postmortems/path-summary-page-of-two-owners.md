# Bug: a path summary page that a reader and a writer took away from each other

- Fix / issue: MEM-104, last paragraph; found by the loss search over XML in the row form, with readers beside the writer and a thread that gives
  pages back. It has nothing to do with rows, XML or the form of the pages: `main` has the same lines, and the regression tests use JSON.
- Symptom: three histories of some 400 with such a thread broke off.
  - A reader that opened the path summary of a committed revision: "The path summary is damaged: node 1076 of revision 28 does not exist", and in
    another history "Node couldn't be fetched from persistent storage!". The same read a moment later found the node.
  - A writer that opened the path summary: "Page at offset ... cannot be read", from a `NullPointerException` on the memory of a page that was closed.
    The transaction had to be rolled back.

  **No committed value was lost or stored wrongly** in any history. For the writer that is luck in part: it read a page that it did not hold. The
  page's memory can belong to another page before the read ends, and then the writer would have gone on with a wrong path class. The window is some
  instructions long, and no history showed it.
- Trigger: a page of the path summary that has older fragments and is in no cache, and a write transaction that reads the summary while a reader loads
  the same page. It needs no memory pressure; that only makes it frequent. Without it, 3,000 loads beside a busy writer failed after 187.
- Root cause: a write transaction reads the pages of the path summary for itself, past the cache. All transactions share the reference of such a page,
  and the reference can name the page in memory. Three places treated what it names as their own:
  1. `loadDataPageFromDurableStorageAndCombinePageFragments` named the new page in the reference before the caller held it, and retired the page that was
     named before if the cache did not have it. A page that another thread had just loaded, and that the cache was about to admit, looked the same as one
     that nobody owned. Its loader then could not hold it and answered "there is no such page".
  2. So the private page of a writer was named there as well. Readers took it, and it went with the writer.
  3. `getInMemoryPageInstance` gave a writer the page of the readers without a guard, and `setMostRecentlyReadRecordPage` retired it when the writer went on.
- Why tests missed it: the tests of the guards open a reader or a writer, not both on a summary of several pages. The concurrent soak tests keep their
  pages in the cache, where the first load happens once.
- Regression test: `RecordPageGuardOwnershipTest.aPathSummaryPageOfAWriterIsNoReadersPage` and `aWriterLeavesThePathSummaryPagesOfReadersAlone` decide it
  without a race; `aPathIsThereWhileAWriterLoadsItsPage` runs the race. All three failed before the change.
  Each part of the repair was taken back alone: the first fails all three, the second fails `aWriterLeavesThePathSummaryPagesOfReadersAlone`, and the
  third (the reference is emptied when the writer goes on) changes no answer, a reader only looks into the cache once more.
- Repair: a combined page is named in the reference only by the caller that has it from the cache, and a write transaction neither names its own pages
  there nor takes those that are. No stored byte changes.
- Lesson: [publish a page only when it has an owner and a guard](../lessons.d/path-summary-page-of-two-owners.md).
