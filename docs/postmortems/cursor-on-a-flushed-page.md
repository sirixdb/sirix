# Bug: the cursor of a writer reads a page that the flush has encoded in place

- Fix / issue: case 22 of the [loss search](../../LOSS-SEARCH.md); TXN-924, clauses 2 and 3.
- Symptom: a bulk import fails with "Out of bound access" or "Unknown NodeKind id". A program that reads in the importing
  transaction before its commit gets the same, or wrong nodes.
- What is lost: the import, with an error.
- Cost: two comparisons when a writer asks for a changed page. Bulk loads of 26,086 to 187,500 records, with texts of 20, 400 and
  2,000 characters, with and without a CAS index, and 11 to 139 flushes did not wait a single time.
- Trigger: a resource without stored child counts and a projection index that exists before the load. The end of the load
  counts the records with the cursor while the background flush runs.
- Root cause: a page that the import has finished is encoded by the flush over its own records, and stays in the log until the
  flush has ended. Reading a record of such a page through the writer, and preparing one, were refused. The cursor takes the page
  itself and was not.
- A second fault in the same place: a record that is too long for a slot was read through the writer and therefore refused, so the
  same load failed before any flush.
- Repair: a move to a page that the running flush encodes waits for the end of the flush and reads the page as it was written. A
  long record of a finished page is read without being prepared.
- How it was found: random imports with projection indexes of every form (seeds 91000023, 91000075 and 91000133).
- Since when: main has the same code.
- Why tests missed it: no test had a projection index, no child counts, and a flush during the load together.
- Stored bytes: unchanged.
- Regression test: `CursorOnAdoptedPagesTest`, with 100, 3,000 and 60,000 records. The last two fail without the repair.
- Lesson: whoever gives memory back tells those who still read from it ([lesson](../LESSONS.md), fragment
  `writer-cursor-memory`).
