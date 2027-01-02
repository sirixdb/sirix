# Bug: an import exhausted the memory pool after its last record

- Fix / issue: the commit that adds this file; first seen in November with 1,500,000 records and rolling hashes.
- Symptom: an import of a large document ended with `FrameSlotAllocator: size class 4 exhausted … after 10001 ms of
  retry`, after every record had been inserted. Smaller page caches did not help.
- Trigger: one import with a single commit whose pages do not fit the pool: 300,000 records with 64 MiB, 1,500,000
  with 256 MiB. JSON failed with and without hashes, XML without hashes, which is the default.
- Root cause: the shredder asks before each insert whether the intent log is full and then writes its pages out.
  After the shredder a pass stores the count of every container, for JSON with hashes its hash too. That changes
  nearly every page once more, but it is no insert, so nobody asked, and each page stayed in the log with its frame
  until the commit. It was no leak and no guard that was kept. XML folds its hashes while it reads and has no pass.
- A second fault showed once the pass flushed: for JSON with hashes it read each child again to add up its parent.
  On a page that is written, one such read decodes the whole page, so 300,000 records cost as many decodings: 59
  seconds instead of 13 on the same machine with three imports at a time.
- Why tests missed it: the tests of the bound count the pages while single records are inserted or during the
  shredder, never after a large import with one call, and the budget of re-read pages ran with fewer pages than fill
  the log.
- Regression test: `ImportMemoryBoundTest`; before, 15 of its 20 cases held 143 or 144 pages where 32 are allowed.
  The five others are XML with hashes.
- Lesson: a bound belongs to the resource, not to the call that usually fills it
  ([lesson](../lessons.d/import-memory-pass.md)).
