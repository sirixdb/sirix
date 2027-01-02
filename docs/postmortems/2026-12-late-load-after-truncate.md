# Bug: a page loaded late answered for the revision that replaced its own

- Fix / issue: finding 1 of [the model-checking report](../model-checking/bug-report.md),
  [TXN-404](../../spec/TXN-transactions-durability.md#txn-404--explicit-truncate).
- Symptom: after `truncateTo` and a new commit, readers of the new revision got records of the
  removed one, or a checksum error for a page that is intact on disk. The next commit on top stored
  the removed records again, so what the user had just written was lost for good.
- Trigger: a thread opens revision 2, or reads a page of it, and is stopped after the bytes were read
  and before the page is in the cache. Another thread truncates to revision 1. The first thread goes
  on and puts its page into the cache. A commit then takes the number 2 and the same file offsets.
- Root cause: the caches were keyed by resource, and by revision number or file offset. A truncation
  gives both to new content. It swept the caches once, but a load that had already read its bytes
  inserted its page after the sweep, under a key that by then meant something else. Refusing the
  truncation while a reader is open closes most of the window, not all of it:
  - a reader loads its revision root in its constructor, before the truncation can see it. The reader
    starts over, but the root stays in the cache;
  - a session closed by another thread takes its readers out of the registry while one of them is
    still loading;
  - a reader of a revision that stays may load the root of a later one, as the axes over later
    revisions do.
- Why tests missed it: the truncation tests ran every step on one thread, or stopped a reader only at
  the points the fence itself knows. None stopped a thread between the read and the insertion. The
  race was found by the model of truncation and readers, whose load is two steps.
- Regression test: `TruncationAgainstOpeningReaderTest`, five cases (two more came with
  [the path summaries](2026-12-path-summary-after-truncate.md)), each with a storage that stops
  the reading thread after a chosen page. The three that model checking gave (root, records, next
  commit) failed before the fence. With the fence and without the identity, the root, the closed
  session and the kept reader still fail; with both all five pass.
- Siblings: the path classes of `JsonPCRCollector` were keyed by the UUID of the resource, which a
  truncation keeps, and were inserted after the sweep in the same way. The history list, the names,
  the path summaries, the dictionaries and the verdicts take the identity of their reader now. The
  same race existed between the removal of a resource and its recreation with the same id, and is
  closed by the same key. The projection catalogue already carried the incarnation id.
- Lesson: see [LESSONS.md](../LESSONS.md): a sweep does not reach what is still being loaded; change
  the key instead.
