---
section: Fixed
---
- **A process answers from the revision that exists, not from one that was truncated away.** After
  `truncateTo`, later commits reuse the removed revision numbers. A process that had read a removed
  revision could go on answering for its number with the old content: query results of a compile
  chain, projections, index definitions, path summaries, and field or element names, which came back
  empty. Stored data was never affected and a restart gave the right answers
  ([TXN-404](spec/TXN-transactions-durability.md#txn-404--explicit-truncate),
  [write-up](docs/postmortems/2026-12-state-kept-by-revision-number.md)).
