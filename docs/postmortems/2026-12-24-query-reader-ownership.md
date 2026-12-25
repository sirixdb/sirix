# Bug: queries left readers open and closed a session they only borrowed

- Fix / issue: follow-up of [issue 1650](https://github.com/sirixdb/sirix/issues/1650);
  [QRY-804](../../spec/QRY-query-execution.md#qry-804--every-reader-a-query-opens-has-one-owner).
- Symptom, readers left open until the session closed:
  - `jn:valid-at` and `jn:open-bitemporal`, one per call refused for a missing valid-time
    configuration or failing after the document was opened;
  - a grouping served from the valid-time index or from a maintained temporal aggregate, one to
    three per call, also when it was served;
  - `sdb:item-history`, one per revision opened before the one that failed;
  - a vectorized filter that matched no row, one per call;
  - an XML path step that failed after it opened its path summary, one storage reader per call;
  - `jn:first`, `jn:previous`, `jn:next`, `jn:last`, `jn:first-existing` and `jn:last-existing`, one
    per call that could not move its reader to the node, and the temporal axes behind them likewise.
- Symptom, readers closed that belonged to others: the histogram collector, the planner's
  statistics and a failing vectorized filter closed the shared resource session, and with it every
  transaction any thread had open on it. `importResource` and `addAll`, and `openRevisions` when it
  failed, closed the shared readers of a revision, through which other threads read their items.
- Trigger: `jn:open-bitemporal('t','plain',…)` on a resource without valid time, repeated; or
  `importResource` while a second thread reads the imported revision.
- Root cause: nothing said who owns a reader. Two facts made the wrong guess easy.
  `Database.beginResourceSession` hands every caller the same session, so a try-with-resources
  around it, right for a private resource, closes everybody's. And the only handle on the reader
  behind a document is the document item, whose `close` also closes the session's shared readers of
  that revision; code that knew this left the reader open instead.
- Why tests missed it: tests checked answers and messages, on one thread, and closed the store after
  each case. Neither a leaked reader nor a session reopened by the next lookup changes an answer.
- Regression tests: `ReaderOwnershipTest`, `RoutedReaderOwnershipTest`, `ReaderOwnershipFailureTest`
  and the jqwik `ReaderOwnershipPropertyTest`. Each counts the open node transactions and storage
  readers of the session before and after repeated calls, while a second thread holds a reader of its
  own and a shared one, and then reads through both. `TemporalAxisReaderOwnershipTest` in
  sirix-core does the same for the temporal axes, on one thread.
  `./gradlew :sirix-query:test --tests 'io.sirix.query.ReaderOwnership*' --tests 'io.sirix.query.RoutedReaderOwnershipTest'`.
  On `main` 62 of the 69 cases fail, for example with `open node transactions: the bitemporal opener
  ==> expected: <2> but was: <11>` after three calls and `the borrowed session stays open: clearing
  the statistics`. The seven that pass are controls: calls that hand their readers out, and the
  joined ranges over a scanned base, which compare the routed answer and the readers it leaves with
  the generic pipeline's instead of with a count.
- Fix: one rule, QRY-804. The code that opens a reader closes it unless the value it returns reads
  through it, and nobody closes a session they borrowed. `ThreadSafeJsonReadOnlyTrx.releaseOwner`
  closes the reader behind a document and nothing else; it uses the owner release the proxy already
  had. No reference counting.
- Found by the local validation on 2026-12-25, after the first version of this fix: the temporal
  functions above, and the loops of `sdb:item-history` and `openRevisions` that close the readers
  opened so far. Those stopped at the first close that reported an error, left the rest open and
  hid why the call had failed. The first audit had looked for a missing close, not for a close that a
  failing `moveTo` or an earlier failing close skips. The axes now release a reader they cannot
  position in one place, `AbstractTemporalAxis.movedToOrClosed`.
- Siblings: a lookup that failed to open its reader closed the shared session, as QRY-801 then
  required. The maintainer changed that rule on 2026-12-24; see
  [the write-up](2026-12-24-failed-lookup-closes-session.md).
- Siblings examined and left: a failed write closes the session of its resource; readers handed out by a
  successful query stay open until the session closes (QRY-802). `xn:diff` closes the session it
  borrowed; it is repaired under issue 1617 and not touched here. The callers in
  the REST server, the MCP server and the command line close their store or session per request and
  leave no reader open.
- Lesson: a session obtained from a database is borrowed; a reader has one owner; test both by
  counting while another thread reads; see [LESSONS.md](../LESSONS.md).
