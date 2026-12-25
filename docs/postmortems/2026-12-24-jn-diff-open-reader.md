# Bug: `jn:diff` left one read transaction open per call

- Fix / issue: [issue 1650](https://github.com/sirixdb/sirix/issues/1650);
  [QRY-803](../../spec/QRY-query-execution.md#qry-803--jndiff-releases-the-read-transactions-it-opens).
- Symptom: every `jn:diff` call added one open node read transaction, and one storage reader, to the
  resource session, on the stored-diff route, on the computed route and when the computed diff
  failed on a revision the resource does not have. They stayed open until the session closed. The
  issue measured 5 open transactions growing to 25 after 20 calls in one query context; the
  regression test measures 3 growing to 6 after 3 calls. A long-lived embedder, a REST server that
  keeps its store, or a shell session that diffs repeatedly grows without bound.
- Trigger: in one query context,
  `jn:store('db','r','{"x":[1,2]}')`, two `append json` updates, then `jn:diff('db','r',1,3)`
  repeated. `jn:diff('db','r',3,1)` did not leak: its arguments are refused before anything is
  opened.
- Root cause: `Diff.execute` called `collection.getDocument(resourceName)` only to reach the
  resource session. A document lookup opens a read transaction on the implicit revision and hands it
  to the document item it returns; the caller owns that item. `jn:diff` returned a value built from
  its own readers, which it closes, and dropped the item, so nothing owned the transaction any more.
  Closing the item would not have been the right repair either: an item's close also closes the
  session's shared per-thread readers of its revision, which other items of that revision read
  through from other threads.
- Why tests missed it: the `jn:diff` tests checked the answer and the refusal messages, never what
  the call left open. QRY-802 covers what a *failed* query leaves open and explicitly leaves the
  readers of a succeeding query to their session, so no test asked whether a function that returns
  no document should hold one. The leak is invisible in a single call and in a test that closes its
  store after each query.
- Regression test: `DiffReaderReleaseTest` counts `activeTrxCount()` and
  `activeStorageEngineReaderCount()` of the shared session before and after three calls, for both
  routes, a subtree diff and two refusals, and reads a document opened before the calls afterwards.
  `./gradlew :sirix-query:test --tests 'io.sirix.query.function.jn.diff.DiffReaderReleaseTest'`.
  Before the fix 5 of 6 cases fail with `expected: <3> but was: <6>`; the reversed-revisions control
  passes before and after.
- Fix: borrow the session from the database, as `Database.beginResourceSession` defines, and leave
  the QRY-801 refusal of a resource with no document at its implicit revision with its one owner,
  the collection's document lookup. The call still asks the collection for the document and still
  refuses a missing one, and then releases that document's reader with
  `ThreadSafeJsonReadOnlyTrx.releaseOwner` - the owner cursor alone, never the session's shared
  readers of that revision - before the diff opens its own. The lookup reads what it read before
  the fix, so the call does no more page reads than it did.
- Siblings examined: `xn:diff` does not leak but closes the borrowed session and every transaction
  on it; `jn:valid-at` and `jn:open-bitemporal` keep the reader of a document they refuse for lack
  of valid-time configuration; `RoutedGroupRequest` and `TemporalAggregateRoute` keep the reader of
  a document they open for its configuration and index keys. Except for `xn:diff`, which
  issue 1617 covers, they are fixed under QRY-804 ([write-up](2026-12-24-query-reader-ownership.md)). `sdb:item-history` and `sdb:is-deleted` close their probe readers; the
  readers item history keeps back the items it returns. The revert helpers open writers, not readers.
- Lesson: a function that opens a document only to reach its session or its metadata owns that
  document's reader; see [LESSONS.md](../LESSONS.md).
