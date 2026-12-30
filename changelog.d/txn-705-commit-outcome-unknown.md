---
section: Fixed
---
- **A commit whose force failed is no longer reported as failed, and its file is never forced
  again.** The commit used to throw a plain I/O failure and leave the writer usable; a retried
  commit, a rollback, the writer's close or the next writer then forced the same file again, and
  a force that succeeded after one that failed could acknowledge data that never reached the
  device. Now the commit throws `CommitOutcomeUnknownException`, the resource refuses every write
  and names that commit until the open database is closed, and close issues no force and no
  rollback. The first writer after the reopen writes and forces the accepted revision's root again,
  so that a revision found after the reopen is not lost by a later power failure. A timed
  auto-commit that fails is reported by the transaction's next operation or its close, and
  `awaitPendingAsyncCommit()` never returns normally while the outcome of the pipelined commit is
  unknown. A failure inside hardening before the commit point is reported the same way, where it
  used to read as "nothing committed". A truncation that could not be made durable refuses every
  later write in the same way until the reopen, with an ordinary `SirixIOException`. The REST API
  answers 500 with `commitOutcome`, `database`, `resource`, `revision` and `commitTimestamp` instead
  of 400 or a generic 500, marks the history of a resource whose outcome is still open, and no
  longer removes anything but what the failed request itself created; an MCP tool returns
  `commit_outcome_unknown` or `commit_outcome_refused`; the command line ends with exit status 3;
  the query store keeps the report through its wrappers and throws it from its close instead of
  logging it
  ([TXN-705](spec/TXN-transactions-durability.md#txn-705--unknown-durability-outcome-and-no-fsync-retry),
  [postmortem](docs/postmortems/2026-12-commit-force-failure-retried.md)).
