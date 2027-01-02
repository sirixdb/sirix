# Bug: a process that had read a revision answered from it after another one took its number

- Fix / issue: [TXN-404](../../spec/TXN-transactions-durability.md#txn-404--explicit-truncate);
  [the table of everything that is remembered](../TRUNCATION_CACHES.md).
- Symptom: after `truncateTo` and a new commit, queries about the new revision gave the count, the
  paths and the index results of the removed one, or failed with `Corrupt page reference`. A process
  started afterwards answered correctly. Nothing wrong was stored.
- Trigger: read revision 2, `truncateTo(1)`, commit again, ask about revision 2. No reader has to stay
  open. Also: read a store and close it, let another process truncate it and commit, open it again.
- Root cause: caches identified a revision by its number, a page by its offset and a store by its
  path. All three mean something else after a truncation. The truncation cleared the caches it knew
  of; the path summaries were not among them, nor were the readers that a session and a compile chain
  keep for each thread. When another process truncates, this one cannot clear anything at all: the
  offsets of the revisions were kept over a close, and the times were read again only if the number of
  revisions had changed.
- Why tests missed it: the truncation suites compared with cold caches or through new sessions. The
  simulation of a cold process clears every cache, which also hides what should not have survived. No
  test let a second process change a store that the first had closed.
- Regression test: `ReissuedRevisionAnswersTest` (all of its first four failed: count, paths, PATH
  lookup, XML), `ReissuedRevisionSharedReaderTest`, `StoreTruncatedElsewhereTest`, and
  `WarmCachesAgainstAFreshProcessPropertyTest`: random histories in a process with warm caches,
  compared with a process that has never seen the store. It found the kept offsets with its fifth
  history.
- Siblings: the whole list is in the table. The branch `claude/sirixdb-integrate-repairs-7bxmsm` met
  the first part from the side of concurrent loads and has the same repair (`b0e5a9e80`).
- Lesson: see [LESSONS.md](../LESSONS.md): compare a warm process with a fresh one, and give the key a
  history instead of a list of places to clear.
