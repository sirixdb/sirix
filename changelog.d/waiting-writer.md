---
section: Fixed
---
- **Writers that wait for a resource get their turn in the order they came, and a waiting request no
  longer stops the REST server.** A commit has not waited for a second `beginNodeTrx` since the
  session's lock was taken out of the wait (after 1.0.0-beta7); that is now a requirement with tests
  for every pair of calls (TXN-105). What was still wrong: a writer that closed and began again could
  overtake waiting ones until they timed out; `hasRunningNodeWriteTrx()` took the writer's permit for
  a moment, so it could answer `true` without a writer and refuse one its turn; a writer that timed
  out on a session closed meanwhile was told to close a transaction; and a backup interrupted while
  it waited for a writer lost the interruption. In the REST server, deleting a database waited on the
  event loop for a running import, which needs that event loop to finish, and waiting updates and
  updating queries held up reads. Requests that may wait for a writer now have threads of their own
  (REST-225) ([#1697](https://github.com/sirixdb/sirix/issues/1697)).
