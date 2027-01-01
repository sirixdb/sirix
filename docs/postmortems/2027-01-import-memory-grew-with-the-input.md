# Bug: an import into an existing resource needed memory for its whole input

- Fix / issue: [TXN-406](../../spec/TXN-transactions-durability.md#txn-406--a-store-adds-its-resources-complete-or-not-at-all)
  clause 10. The fault came in with the repair of the
  [failed store](2027-01-failed-store-left-an-empty-resource.md) and never was in a release.
- Symptom: a JSON input of 2 GB, imported into an existing resource with a heap of 512 MB, ended with
  `OutOfMemoryError`. Before that repair it needed 48 MB. The same import of XML finished, but the process
  grew to 5.2 GB instead of 0.5 GB.
- Trigger: `importResource` under the name of an existing resource, on any backend, with an input several
  times larger than the heap.
- Root cause: an import must not publish a part of somebody's resource, so the repair replaced the
  transaction that commits in between by a plain one. The intermediate commits had a second duty that was
  not written down anywhere: they bounded the memory. A plain transaction has a bound too, one eighth of the
  off-heap budget, but it counts pages. At that size the objects that describe the pages already fill a small
  heap.
- Why tests missed it: the tests of the repair asked for the revision after a failure and used inputs of a
  few pages. No requirement said that memory must not depend on the input, so there was nothing to test.
- Regression test: `ImportMemoryBoundTest` (6 of 8 cases failed before, all pass). It counts the changed
  pages the writer holds while the input is read: 86 (JSON) and 49 (XML) for 40,000 records before, at most 32
  for any length now. It also covers the failed import, the process that ends in the middle and the equality of
  the result with an undivided transaction.
- Lesson: see [the lesson](../lessons.d/import-memory-bound.md).
