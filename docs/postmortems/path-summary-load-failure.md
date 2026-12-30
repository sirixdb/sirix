# Bug: an unreadable path-summary record looped the load or shortened the summary

- Fix / issue: this change, found while implementing
  [#1623](https://github.com/sirixdb/sirix/issues/1623); requirement
  [TXN-911](../../spec/TXN-transactions-durability.md#txn-911--path-summary-consistency-after-every-write),
  clauses 5 and 6.
- Symptom: opening the path summary of a revision with one unreadable record did not fail. Depending
  on which link named the record, the open never returned and filled the heap, or, if the record was
  the root's first child, it returned an empty summary. The empty summary was put into the shared
  path-summary cache, so every later reader of the revision got it too, also after the read would
  have succeeded again. A client saw a document without paths.
- Trigger: a path-summary record that is absent, or whose page fails to load with a
  `SirixIOException`, while no copy of the summary is cached. The document
  `{"a":{"b":0},"c":1}`, whose stored order is `/c`, `/a`, `/a/b`, shows each case with the record of
  `/a`, `/a/b` or `/c` damaged.
- Root cause: `PathSummaryReader`'s constructor loads the summary with its own cursor.
  `moveTo` turns a `SirixIOException` and an absent record into `false` and leaves the cursor in
  place, which is right for a caller that asks whether a node exists. The loader only moves along
  stored links and ignored the answer. `LevelOrderSettingInMemoryInstancesAxis` then read the node
  under the cursor as the child or sibling, that is, the linking node itself, and visited it again
  without end; at the root, a failed move to the first child was read as "no children". The result
  was published to the cache without a completeness check.
- Why tests missed it: no test damaged a path-summary record. The summary tests compare complete
  summaries, and the storage-failure tests read document records.
- Fix: while the summary is loaded, an unanswered move throws a `SirixIOException` that names the
  node and the revision, with the cause. The constructor therefore ends before it reaches the cache.
  `openPathSummary` now closes the storage reader when the summary refuses to open; before, any
  failure of the constructor left it open until the session closed. A complete load does the same reads
  and allocations as before.
- Same fault after the load: an open summary keeps every class in memory but reads its root from
  storage. When that read failed, `moveToDocumentRoot` answered `false`, and `getPCRsForPath` searched
  only below the node the cursor stood on, returned that as the classes of the path and remembered it.
  The first fix left this in place, because it looked only at the load. A move to the root now fails
  in the same way; a move to any other absent node still answers `false`.
- Siblings: `NodeStorageEngineReader` and `PathSummaryWriter` construct the same reader and are
  covered by the same change. `AbstractNodeReadOnlyTrx.moveTo` also answers `false` for a failing
  read of a document record; that is the cursor's documented answer for a missing node and is left
  as it is.
- Regression test: `PathSummaryLoadFailureTest`. Before the fix every case of a load fails: with
  `/a` or `/a/b` damaged the load is stopped after 60 seconds or exhausts the heap, and with `/c`
  damaged the open throws nothing. `anOpenSummaryWhoseRootCannotBeReadRefusesThePathLookup` fails
  with the first fix alone. After the fix all cases pass.
- Lesson: a stored link that does not resolve is a damaged structure, not its end; see
  [LESSONS](../LESSONS.md).
