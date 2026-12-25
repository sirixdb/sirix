# Bug: a lookup of a missing revision closed the shared session

- Fix / issue: found while writing down reader ownership (#1650);
  [QRY-801](../../spec/QRY-query-execution.md#qry-801--one-resolver-answers-every-implicit-revision),
  [TXN-205](../../spec/TXN-transactions-durability.md#txn-205--a-failed-reader-open-leaves-the-session-usable).
- Symptom: `jn:doc('db','r',99)` and `xn:doc('db','r',99)` on a resource with fewer revisions raised
  the right error and closed the resource session. The readers of other threads failed with
  `Resource session is already closed!`, and a writer open on that session was rolled back, so its
  uncommitted changes were lost. In XML every document the collection had cached for that resource
  went too.
- Trigger: any lookup whose reader cannot be opened: a revision above the newest, a pruned revision,
  an unreadable page, an interrupted thread. It applied to a lookup by revision, to the single
  document and the document sequence of a collection, to the vectorized pipeline and to the document
  an import reads back after its commit. A lookup by point in time had been repaired before (#1242).
- Root cause: the session was treated as the lookup's own. The close was added on 2026-03-06 to stop
  leaks of sessions "opened locally", but `Database.beginResourceSession` hands every caller the same
  session. A review in December 2026 noticed that and kept the close for a failed open, because such
  an open may be half finished, and QRY-801 then required it.
- What the old rule protected: that reason was real, in the storage engine and not in the lookup.
  - `AbstractResourceSession.beginStorageEngineReader` created the page reader, then read the
    revision root. When that read failed, nobody closed the page reader. It kept its share of the
    storage's file channels until the session closed.
  - Java closes a file channel when a thread is interrupted while it reads through it.
    `FileChannelStorage` shares its channels between readers and handed the closed one out again.
    After ten interrupted opens every further open of that session failed with
    `ClosedChannelException`, also after the pool's idle time. Only closing the session helped.
- Fix: the protection moved to where the damage is, TXN-205. A failed open closes its page reader,
  and the storage replaces a closed channel before it lends it. The lookups then close only what
  they opened: a document whose construction fails, and the earlier documents of a sequence that
  fails at a later resource. No cache entry is touched. A document the XML collection had cached
  for a committed revision is immutable, still open and still correct, so it is served on, also
  when the failed open had resolved to that same revision.
  When closing a reader reports an error too, that error is attached to the one of the lookup. It
  used to replace it, and in a sequence it kept the remaining documents open.
- Two more cases of TXN-205, found by the local validation on 2026-12-25:
  - `openPathSummary` opened a storage reader and built the summary from it. When a page of the summary
    could not be read, nobody closed the reader; one stayed open per attempt.
  - `MMStorage.createReader` retired its current mapping before it mapped the grown file. When the
    mapping failed, for example because the process had no file descriptor left, the new arena stayed
    mapped, and the retired mapping stayed the current one. The next open retired it again, so it was
    released twice, and closing the session failed with `Already closed`. The successor is now
    mapped first.
- Why tests missed it: a test asserted the close, as the rule asked. It held readers of the same
  thread only and checked that they were closed. No test failed an open and then used the session.
- Regression tests: `FailedLookupTest`, `ReaderOwnershipPropertyTest` with failing lookups, the
  committed case of `JsonCollectionRootTest`, and `FailedReaderOpenTest` for TXN-205.
  `./gradlew :sirix-query:test --tests 'io.sirix.query.FailedLookupTest'` and
  `./gradlew :sirix-core:test --tests 'io.sirix.access.trx.node.FailedReaderOpenTest'`. On `main`
  they fail, for example with `the borrowed session stays open: jn:doc('db','r',99).v ==> expected:
  <false> but was: <true>`.
- Left as it is: a failed write into a resource closes its session. An interrupted read can still
  fail other open readers that share its channel; they have to be opened again. `xn:diff` closes the
  session it borrowed and is repaired under issue 1617.
- Lesson: when a cleanup rule is wider than its owner, find the resource it really protects and
  release that one; see [LESSONS.md](../LESSONS.md).
