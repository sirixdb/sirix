# Bug: samples for the symbol table change the page they are taken from

- Fix / issue: case 17 of the [loss search](../../LOSS-SEARCH.md); TXN-314.
- Symptom: after a large bulk load into a resource with FSST text, long values are missing. On main the commit succeeds
  and the parent names a first child that does not exist. On the joined state the commit fails with "record page 1 has
  invalid overflow page frame number 0", because reading refuses such a reference there.
- Trigger: text compression FSST; a plain transaction (not `KEEP_OPEN_ASYNC_FLUSH`) whose log reaches its bound, by default
  an eighth of the memory budget; a bulk load; a value of more than about 1,000 bytes on a page that a flush writes.
- Root cause: `captureEpochFsstSamples` takes samples before each flush. `collectFsstSamples` called
  `restoreOverflowRecords`, which puts every long value that is not in the data file yet back into the page as a record
  that is still to be written. That method is meant for the final encoding. When the flush encodes the page, each such
  record gets a new overflow page and a new reference without a place. For an ordinary page the flush notices this and
  leaves the page in the log. A page of a bulk load is encoded in place and is taken as complete if all its references had
  a place before; that had been checked when the records were not yet back.
- Second effect: pages that were not lost wrote their long values again at every flush. In the test 335 instead of 180.
- Repair: the long values are read and handed to the sampler, and the page stays as it is. The samples and their order
  are the same as before, and so is the table.
- Since when: since samples are taken before a flush; main 622ca44054 has the fault.
- Why tests missed it: the tests of bulk loads with long values use `KEEP_OPEN_ASYNC_FLUSH`, which takes no samples, and
  no compression. The tests with FSST text load through the ordinary insert.
- Stored form: unchanged.
- Regression test: `SymbolTableSampleOfLongValuesTest`. Seven of its eleven cases fail before, all pass after. Values of 900
  and 1,000 bytes stay on their page and never failed.
- Cost in millions of instructions, before and after: 4,000 short texts with four forced flushes 1,286 and 1,262 to 1,285
  and 1,284. With 80 long values among them 1,035 to 1,155. That is not the price of the repair but of work that was
  wrongly left out: the flushes postponed every page with a long value each time, because its values had just become
  unwritten again. They now write these pages, and the commit encodes them once more, as it does every other flushed page
  of such a resource (23 encoded pages instead of 18). A load of 20,000 records with 400 long values
  that is flushed when its log is full takes 5,460 before and 5,421 after. One of 60,000 writes 1,200 long values instead
  of 1,439, and its file has the same size. Taking a sample allocates one array for a page with long
  values, once for each flush.
- Mutants: samples without the long values, values of spilled pages left out, a held record read a second time and a
  sample that ignores records are killed. Restoring records that are in the data file already is killed by
  `aLaterRevisionNamesTheLongValuesThatAreStored`, which was missing before. Two survive and are accepted: leaving out
  long values that no flush has written yet, and looking twice at the slot of a long value that was read. Both can only
  change which strings are sampled, never a value.
- Lesson: what reads must not write ([lesson](../LESSONS.md), fragment `sample-of-long-values-changes-the-page`).
