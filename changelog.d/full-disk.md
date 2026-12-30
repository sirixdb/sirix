---
section: Fixed
---
- **A full disk costs no committed revision.** A commit that writes an index catalogue on a full disk
  used to return and to leave a resource that could not be opened for writing. It now reports an unknown
  outcome, and the
  resource opens at the newest complete revision. The database could not be closed after a derived
  aggregate's commit had failed to remove its marker or to write its diff file; now it can. Closing a
  writer that a failed cleanup has ended, with changes of the next revision in it, still throws
  `SirixUsageException`, but it now releases the writer. The first session of a resource whose last
  commit did not finish logs a warning with the resource and the revision it opens at, and recovery
  logs the revision it kept. What holds after each failing write, short write and force of a commit is
  now specified
  ([TXN-706](spec/TXN-transactions-durability.md#txn-706--a-failing-disk-costs-no-committed-revision),
  [postmortem](docs/postmortems/2026-12-25-full-disk-keeps-the-resource-closed.md)).
