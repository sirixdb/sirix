---
section: Security
---
- **A REST query changes only what its caller may change, and opens nothing of the server.** The right
  is decided where the engine admits a writer or creates, replaces or removes a resource or a database
  ([REST-226](spec/REST-api.md#rest-226--a-querys-rights-are-decided-where-the-engine-writes)), so a
  function added later is covered without being named. A right on one database is enough for an
  updating query on it; before, every updating query needed the server-wide `modify`, and
  `jn:drop-database` now needs `delete` alone. **Breaking:** a query sent to the server opens no file
  and no URL there, whatever the caller's roles, and answers 403 instead. That covers the functions of
  the namespace `io`, `bit:mkdir`, `bit:load`, the two-argument `jn:load`, `xn:serialize` with a file
  argument, a module import with a location, `bit:parse` of a document with a document type
  declaration, and a database name that leads out of the data directory. Before, a caller who could
  only view could reach files of the server this way; update servers that give `view` to callers you
  do not trust. `bit:eval` now reads both stores of the query that calls it, so an evaluated query can
  use the `jn:` functions. The command line and embedded queries open files as before
  ([write-up](docs/postmortems/2026-12-rest-query-rights.md)).
