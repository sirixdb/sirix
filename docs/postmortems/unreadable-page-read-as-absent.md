# Bug: an unreadable page was answered as absent data

- Fix / issue: FMT-701; found by the audit of the storage format (item S1).
- Symptom: a value on a damaged overflow page disappeared. `moveTo` returned `false`, so a traversal
  ended early or skipped the value, and no error was raised. Opening a path summary with such a page
  never ended and filled the heap.
- Trigger: one flipped bit in the length word of an overflow page. The reference to an overflow page
  holds no checksum, so the damage is met only by the reader. Path nodes lie on overflow pages when
  the resource keeps path statistics.
- Root cause: `NodeStorageEngineReader.getValue` and its slot lookups, `PathSummaryReader.moveTo` and
  the cursor's `moveToLegacy` caught the exception of the read and returned null or `false`, which is
  the answer for a record that does not exist. The path summary's level-order axis then ignored the
  `false`: the reader still stood on the parent, so the parent became its own first child and the
  traversal began again. The same pattern stood in the loader of HOT pages (null for an unreadable
  page), in the index builders (logged and left out the entry), in `sdb:valid-from` and
  `sdb:valid-to`, and in the JSON comparison (left out the path).
- Why tests missed it: the corruption tests damaged pages under a checksum and asked the storage
  reader, which failed correctly. No test damaged an overflow page, and none asked a cursor, a query
  or an index for the damaged value. No test compared an unreadable value with a missing one.
- Fix: the reads fail and name the page, the resource and the database. The catches that made an
  answer from the failure are gone. Routes that decline and compute the same answer from the document
  stay as they were. The axis refuses a link that leads nowhere.
- Regression test: `UnreadablePageConformanceTest`, `UnreadablePagePropertyTest`,
  `UnreadablePathSummaryTest`, `UnreadablePageQueryTest`, `UnreadablePageToolTest` and the unreadable
  page case of `RequestFailureHandlingTest`. The core classes fail on the version before the fix, and
  `UnreadablePathSummaryTest` does not end there.
- Lesson: "absent" and "unreadable" are two answers. See [LESSONS.md](../LESSONS.md).
