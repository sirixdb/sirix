# Bug: Cached fragments retain written overflow values

- Fix / issue: MEM-204. The failure was reported while running
  [the durability changes](https://github.com/sirixdb/sirix/pull/1709) and reproduced on main
  (`d2b4de4c833c0dfeeecddfb8e9f1e976cff97d84`).
- Symptom: Java heap exhaustion at both 3 GiB and 1 GiB before a short history completes.
- Trigger: XML, INCREMENTAL, FSST, restore window 1, auto-commit every three changes,
  1,100 initial records with values up to 100,000 characters, no hashes, Dewey IDs and child counts.
- Root cause: FSST preparation restores previously written overflow records while sampling each
  revision. The reader attached the deserialized OverflowPage to the reference belonging to a
  cached fragment. Each successive fragment could retain a separate heap copy of the value. The
  frame budget accounted for the slotted page, not those external heap arrays. A live 1 GiB heap
  dump showed the fragment cache retaining 973,336,112 bytes (95.57% of reachable heap), including
  959,081,904 bytes in 33,982 byte arrays. The property test's history model retained 3.59 MB.
- Why tests missed it: The existing frame-cache weight and write-effect assertions measured
  native frame residency and logical records. Neither held the JVM to a sustained live-heap
  bound while old revision fragments remained cached.
- Regression test: `OverflowHistoryHeapTest.manySmallCommitsOfLargeRecordsFitInHeap`, with a
  clean 1 GiB JVM, includes the entire failing history and measures live heap after collection
  during the history. On main it crosses the half-heap bound after 500 records (666,229,456 B).
  The repair retains written document payloads within one eighth of the JVM heap and skips
  restoring unchanged stored carriers during FSST preparation. The same history ends with
  66,105,184 B live at 1 GiB and 66,120,920 B at 3 GiB while the caches are still live.
  `StoredOverflowPagesTest` checks FIFO admission, byte accounting, resource eviction, and
  concurrent reader ownership. `OverflowPageSwizzleTest` checks warm reuse and eviction.
  `OverflowRecordOwnershipTest`
  checks historical reads, eviction and transaction-local persistence across both data models,
  all versioning approaches and both string compression modes.
- Lesson: Cache weight is only meaningful for objects whose auxiliary references respect its
  accounting. Written overflow material must not become an unaccounted descendant of a cached
  frame. Check retained heap during a history, while its caches are still live, and check
  ownership across persistence and abort boundaries. See [Lessons](../LESSONS.md).
