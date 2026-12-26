# Bug: an XML document opened at a future point stays on its first revision

- Fix / issue: found while specifying `xn:open-bitemporal` (QRY-910); fixed in the same change.
- Symptom: on a store that stays open, `xn:open($coll, $res, $point)` with a `$point` after the last
  commit returns the revision that was current at the first call, also after further commits.
  `jn:open` returns the current one. The answer is a complete older revision, so nothing looks wrong.
- Trigger: open a resource at `2100-01-01T00:00:00Z`, commit a change through any transaction, open it
  again at the same point through the same collection.
- Root cause: `XmlDBCollectionImpl` kept a second cache, keyed by resource name and point in time, and
  treated the pair as naming one revision for good. That holds for a point before the last commit. A
  later point selects the most recent revision (VER-202), which changes with every commit.
- Fix: a point in time only selects a revision, so the lookup resolves it with the session's own
  resolution and then reads it through the cache that lookups by revision number use. A lookup by a
  point opens no reader of its own, nothing can become stale, and nothing has to be replaced: there
  is one reader for every revision that is really read, whichever way the caller named it. Keying the
  cache by the point instead, and re-checking the resolution on a hit, would have replaced the kept
  document after every commit and abandoned its reader, because XML has no release operation for one.
- Why tests missed it: the point-in-time tests read each point once per store, or read points before
  the last commit. None committed between two reads of the same point.
- Regression test: `XmlCollectionQueryRegressionTest.aTimestampLookupFollowsLaterCommits` and
  `XmlTemporalFunctionsTest.aCommitIsVisibleAtATransactionTimeThatWasReadBefore`. Before the fix the
  second one answers `1 3` instead of `1` after record 3 was removed.
  `XmlCollectionQueryRegressionTest.aLookupByTimeCostsTheReadersOfALookupByRevisionNumber` holds the
  cost of the fix: 100 commits with a lookup by a far-future point each leave the readers that 100
  lookups by revision number leave.
- Lesson: cache what a lookup resolved to; see [the lessons](../LESSONS.md).
