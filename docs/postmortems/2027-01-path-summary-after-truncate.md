# Bug: after a truncate a revision had the paths of the discarded one

- **Fix/issue:** no public issue. Requirement:
  [TXN-404](../../spec/TXN-transactions-durability.md#txn-404--explicit-truncate).
- **Symptom:** The path summary of a revision that a commit had written after `truncateTo` held the paths of the removed
  revision with the same number, and not its own. Path filters and every query that resolves a path through the summary
  answered for the removed revision. No stored byte was wrong; a new process answered correctly.
- **Trigger:** Commit revision 2 and read its path summary, call `truncateTo(1)`, commit another revision 2 in the same
  process, read its path summary.
- **Root cause:** Path summaries are kept by database, resource and revision number, as names are. The sweep that follows
  a truncation drops a list of caches, and this one was not in the list. The same fault had been found for
  [names](names-cache-after-truncate.md); its lesson says that a new cache with such a key has to join the list. The
  caches that existed already were not compared with the list then.
- **Why tests missed it:** Tests of a truncation read values, names and index entries. The random histories of the top
  level of a document compare the path summary of every revision, but had no truncation.
- **Fix:** `clearCachesForResource` and `clearCachesForDatabase` drop the path summaries of their scope.
- **Regression test:** `PathSummaryReissuedRevisionTest` for XML, JSON and the scope, all failed before; the step
  `TRUNCATE` of `XmlTopLevelHistoryPropertyTest`, which found it.
- **Lesson:** When a cache was missing from a list, compare the whole list with all caches before the fault is closed.
