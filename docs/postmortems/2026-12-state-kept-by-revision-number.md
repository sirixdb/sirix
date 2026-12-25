# Bug: a reissued revision answered from the history that was truncated away

- Fix / issue: [issue 1620](https://github.com/sirixdb/sirix/issues/1620),
  [TXN-404](../../spec/TXN-transactions-durability.md#txn-404--explicit-truncate), *State kept per
  revision*. Found by attacking the reader fence of
  [Truncation under open readers](2026-12-truncate-under-open-readers.md).
- Symptom: a process that had read revision `n`, truncated below it and committed again answered for
  the new revision `n` with what it knew of the old one. No reader was open, so the fence had nothing
  to refuse. A process started afterwards answered correctly; nothing wrong was stored.
  - A query compile chain returned the aggregates its executor had computed before the truncation.
  - A query over a projection read the decoded columns of the removed revision.
  - Field and element names came back empty, or a path summary listed the removed paths.
  - Index definitions read during the truncation, or asked for before the revision existed, stayed.
  - A scan of a resource without a path summary skipped pages on which the field now occurs, and
    missed rows. **This one needs no truncation**: a plain commit that adds the field to an existing
    page is enough.
- Trigger: for the names: commit revision 4 with a new field name, read it, `truncateTo(3)`, commit
  another new name, read revision 4. For the pages: 999 records without a path summary, one of them
  with the field `rare`; count the records with `rare`, rename a field of a record on another page to
  `rare`, commit, count again: 1 instead of 2.
- Root cause: every one of these caches identified a revision by its number. The number identifies a
  revision only until a truncation, after which the incarnation id is needed as well. The truncation
  did clear the caches it knew, one by one, and nothing said which state has to be on that list: the
  names and the path summaries were missing from the sweep of a resource, and the caches of the query
  engine were out of its sight. The page bitmap was checked against the number of pages instead of the
  revision, which a commit need not change.
- Why tests missed it: the truncate suites compared a resource with itself after a truncation, mostly
  with cold caches or through new sessions, and looked at files, beacons and commit times. No test
  warmed a cache with the removed revision, reused its number and then compared contents. For the page
  bitmap a unit test even required that an equal page count validates the bitmap, although
  [QRY-403](../../spec/QRY-query-execution.md#qry-403--result-and-plan-caches) forbids its reuse
  across revisions.
- Regression test: `TruncateReaderFenceConformanceTest` (names, path summaries, index definitions,
  shared readers), `TruncatedHistoryQueryConformanceTest` (chains, projections, pages) and
  `PageSkipRegistryTest`. `TruncatedHistoryReadPropertyTest` and `TruncatedHistoryQueryPropertyTest`
  run random commits, truncations and reads in one warm process and compare every answer with a plain
  list of the revisions.
- Siblings:
  - `BufferManagerImpl` swept a whole database without the names, path summaries and dictionary
    verdicts either. Both sweeps share the list now.
  - The valid-time caches follow the generation of the lookup cache or the identity of the index
    controller, the diff sidecars carry the incarnation id, and path-class records are cleared by the
    truncation. They were checked and are correct.
  - Query statistics may still describe the removed revision. They choose a plan and never an answer.
  - Named snapshots of the MCP server map a label to a revision number and are kept, which TXN-404
    names as a gap.
  - `INCREMENTAL` and `SLIDING_SNAPSHOT` with a restore window of 1 fail an assertion of
    `VersioningType.combineRecordPages` on the first commit. The property met it; it is older than
    this change and unrelated to truncation.
- Lesson: see [LESSONS.md](../LESSONS.md): a cache key must identify what was read, and a number that
  can be reissued does not.
