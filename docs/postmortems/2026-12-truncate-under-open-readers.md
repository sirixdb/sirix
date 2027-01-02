# Bug: a truncation removed revisions under open readers

- Fix / issue: [issue 1620](https://github.com/sirixdb/sirix/issues/1620),
  [TXN-404](../../spec/TXN-transactions-durability.md#txn-404--explicit-truncate).
- Symptom: `truncateTo(r)` succeeded while other readers were open on later revisions. Their pages
  were dropped from the caches and their file ranges were cut off and later written again, so an open
  snapshot could fail or read another history. Five defects were found beside it:
  - `openPathSummary(n)` on a resource that was opened with existing history could answer from the
    removed revision `n` after a later commit had reused the number. With stored update diffs on, the
    first to ask was the reusing commit itself, for its diff; with them off, it was the caller.
  - A truncation that was refused, for example because the backend cannot truncate, had already
    dropped the index maintenance of the writer's pending changes.
  - The history list could cache the description of a revision that was removed while it was loaded.
  - The background rewind of a derived resource truncates as well, with the same effect on readers of
    the derived resource.
  - On Windows, `truncateTo` of a `MEMORY_MAPPED` resource failed with "The requested operation cannot
    be performed on a file with a user-mapped section open" after the new incarnation id and the older
    frontier had been published: the resource had lost its revisions, although the call had failed.
- Trigger: any reader above the target. For the path summary: reopen a resource with four revisions
  and `storeDiffs(false)`, `openPathSummary(1).close()`, `truncateTo(2)`, commit twice,
  `openPathSummary(4)`: its reader reported the commit message of the removed revision 4.
- Root cause: a revision was treated as identified by its number for as long as something referred to
  it, but truncation reissues numbers. Nothing connected the two sides: truncation never asked who
  still held a removed revision, and readers never learned that one had been removed. The path summary
  is the same fault in the engine itself: the session lent out a pool of readers, returned one that
  did not fit the request unread and still open, and selected the next one by its revision number
  only. The pool saved nothing: closing a path summary closed its reader, so every request opened one
  anyway. The refusal defect is one of order: the first change to the writer's state came before the
  last check that can refuse. The Windows defect is the same one: whether the platform can shorten the
  file is known before the call starts, but nobody asked until the file was shortened.
- Why tests missed it: the truncate suites asserted on files, beacons, caches and the incarnation id
  with every reader closed. The one test that truncated under an open reader pinned a notification
  view and expected the truncation to wait. No test opened a path summary on a reopened session across
  a truncation, and no test used the writer after a refusal.
  On Windows no test truncated a `MEMORY_MAPPED` resource with later revisions, except one that was
  skipped there because of this very limit; the skip hid that the refusal came too late.
- Regression test: `TruncateReaderFenceConformanceTest`, `TruncateReaderFencePropertyTest`,
  `DerivedIndexTruncateFenceTest` and `ReaderOpenWorkBudgetTest`. They were run against the commit
  that adds the fence and the exception without calling them, where the behaviour is still the old
  one, and fail there; they pass with the fence in use. `MappedTruncateRefusalConformanceTest` takes the
  decision of the platform that locks mapped files on every platform, and is the real case on Windows.
  The runs, by `fail_before.py`, with the repair at `775292351` and without it at `dfaa60235`. They are
  kept here and not as an evidence manifest: the proof belongs to those two commits, and the tests of
  the joined branch do not compile without its other changes
  ([CONV-308](../../spec/CONV-conventions.md#conv-308--mechanical-fail-before-proof)).

  | Test | Tests | Failed with the repair | Failed without it |
  |---|---:|---:|---:|
  | `TruncateReaderFenceConformanceTest` | 76 | 0 | 66 |
  | `TruncateReaderFencePropertyTest` | 1 | 0 | 1 |
  | `DerivedIndexTruncateFenceTest` | 6 | 0 | 5 |
  | `ReaderOpenWorkBudgetTest` | 5 | 0 | 2 |
  | `MappedTruncateRefusalConformanceTest` | 7 | 0 | 2 |
  | `TruncatedHistoryReadPropertyTest` | 1 | 0 | 1 |
  | `PageSkipRegistryTest` | 9 | 0 | 3 |
  | `ProjectionTruncateRaceConformanceTest` | 1 | 0 | 1 |
  | `RevisionStateInvalidationTest` | 2 | 0 | 2 |
  | `TruncatedHistoryQueryConformanceTest` | 6 | 0 | 5 |
  | `TruncatedHistoryQueryPropertyTest` | 1 | 0 | 1 |

- Siblings:
  - The fence covers readers, not what a process keeps after its readers are closed. That is a fault
    of its own with six places:
    [State kept by revision number](2026-12-state-kept-by-revision-number.md).
  - Notifications of the derived maintainer opened a view of each commit that nothing read. It could
    have blocked a truncation that directly follows a commit, so it opens none now.
  - Compensation of a coordinated commit truncates while the hooks of the withdrawn commit may still
    run. It waits for them first.
  - Crash recovery shortens the same files. It publishes no frontier before that, so a refusal by the
    platform leaves the files as they were and the recovery is reported as failed; it is not asked in
    advance, because recovery often has nothing to cut off. The limit is in `KNOWN_LIMITATIONS.md`.
- Lesson: see [LESSONS.md](../LESSONS.md): number reuse needs an owner for every holder, checks come
  before the first change, and an engine-owned idle reader is a holder too.
