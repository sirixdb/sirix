# Bug: an import wrote pages that it changed again

- Fix / issue: [TXN-701](../../spec/TXN-transactions-durability.md#txn-701--async-flush-semantics). JSON had the
  fault since the stores import in storage epochs. XML got it with the repair of the
  [memory of an import](2027-01-import-memory-grew-with-the-input.md), which gave XML the same epochs; that never
  was in a release.
- Symptom: 200 MB of JSON made 220 MB in the data file, of which 57 MB were pages that had been written again
  later. For XML it was 36 MB of 199 MB; the same import with intermediate commits made 162 MB.
- Trigger: any import in epochs (`KEEP_OPEN_ASYNC_FLUSH`) that is longer than one epoch.
- Root cause: an epoch ends when the intent log holds 16 pages, which is the moment a new page is opened. It took
  all pages of the log. The import then changed three kinds of them again: the page opened last, which held about
  30 of 1,000 records; the page before it, where the parent or the left sibling of the next record is; and the
  page of the root element or array, whose last child and count change with every record. A page that is taken
  cannot be changed any more, so each was copied and written again. What was written first stays in the file.
- The first version of the repair left the newest page of an index open also when the import had gone on and
  only read it, or when the page came back from an epoch that had written its large values first. The test that a
  closed dictionary generation leaves the memory found that. Only a change in the same epoch counts now. The newest
  page of such a generation still leaves the memory one epoch later than before.
- What did not help: a longer interval. With 131,072 and 1,048,576 nodes the XML file was the same to the byte,
  because the limit of 16 pages always comes first. With a limit of 256 pages it came to 164 MB, and the process
  needed more memory.
- Why tests missed it: they compared the content, which is right, and counted the pages an import holds, not the
  pages it writes. The file was measured for 2 GB in the last round; for JSON it was as large as before, so the
  waste was not seen.
- Regression test: `ImportPageRewriteWorkBudgetTest.anImportWritesItsRecordPagesOnce`. Before, 130 record pages
  were written for 82 (JSON) and 73 for 45 (XML); at most 8 more than there are is allowed now, for any length.
  `TransactionIntentLogOpenPageTest` covers the choice of the pages.
- Lesson: see [the lesson](../lessons.d/import-pages-written-twice.md).
