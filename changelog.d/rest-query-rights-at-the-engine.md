---
section: Security
---
- **A REST query changes only what its caller may change, whichever function it calls.** The right is
  decided where the engine admits a writer or creates, replaces or removes a resource or a database
  ([REST-226](spec/REST-api.md#rest-226--a-querys-rights-are-decided-where-the-engine-writes)), so a
  function added later is covered without being named. A right on one database is enough for an
  updating query on it; before, every updating query needed the server-wide `modify`, and
  `jn:drop-database` now needs `delete` alone. **Breaking:** a query sent to the server opens no file
  and no URL there, whatever the caller's roles: the functions of the namespace `io`, `bit:mkdir`,
  `bit:load` and `xn:serialize` with a file argument answer 403. A caller who could only view was
  able to overwrite the data file of any resource with `io:write`. The command line and embedded
  queries are unchanged
  ([write-up](docs/postmortems/2026-12-rest-query-writes-server-files.md)).
