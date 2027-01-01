# Bug: a query of a caller who may only view goes beyond that right

- Fix / issue: [REST-226](../../spec/REST-api.md#rest-226--a-querys-rights-are-decided-where-the-engine-writes);
  no issue, found while the write permission of queries was reviewed for 1.0.
- Symptom: a query of a user with the role `view` could reach files of the server, for reading and for
  writing, and the server opened addresses such a query named. Expected: 403, and nothing opened.
- Trigger: a query on any route that takes one, in one of five ways: a function of the query library
  that opens files; a module import with a location; a parsed document with a document type
  declaration; an evaluated query, which had a module resolver and a JSON store of its own; a database
  name that leads out of the data directory. A sixth, latent form: a function that opens a writer
  through a document's resource session and does not ask for the right itself. All functions shipped
  today do ask; a test function that does not was admitted and committed.
- Root cause: the right was checked by each function and store call that knew it writes. The set of
  effects was therefore the set somebody had thought of. The query library predefines functions that
  open files for every compile chain, and nobody had listed them. The engine's own boundary, which
  already decides the preconditions of REST-212 for every write, was not told about rights, and a file
  never reaches it. An updating query was guarded by one role for the whole server, which also refused
  a caller who holds the right on the one database the query changes.
- Why tests missed it: they enumerated the functions known to change a database and asserted a
  refusal for each. No test asked what else a query can do, and none used a function outside the
  list. The first version of this fix repeated the mistake one step later: it listed the file
  functions from their namespaces. Review found the imports, the parser and the evaluated query. A call without a prefix found a loader that registers itself on
  first use of its class, after the table had been guarded.
- What was tried and did not reproduce: that the query route evaluates the body of an updating query
  before it checks the right. The check came first. 56 functions and expressions and 17 routes that
  change a resource or a database refused a view-only user with 403 before the change as well.
- Regression test: `QueryRightsHttpTest` over live requests
  (`./gradlew :sirix-rest-api:offlineTest --tests '*QueryRightsHttpTest*'`), among them
  `aQueryOpensNoFileOfTheServer`, `aQueryOpensNothingTheServerWouldReadForIt`,
  `aQueryOpensNoDatabaseOutsideTheDataDirectory` and
  `aChangeByAnUnknownFunctionNeedsExactlyItsRights`. Before the change ten of its sixteen cases fail.
  `QueryLibraryFileAccessTest` executes the registered functions after dependency initialization
  against disposable files, directories and a local listener. Protected calls must leave these
  boundaries unchanged; unbound calls are the positive control for reads, writes and connections.
- Review correction: the original evidence recognized bytecode instead of observing effects.
  Private JSON and XML import staging also inherited caller rights on its random database,
  refusing a legitimate MODIFY-only import. An exact-directory staging scope now carries the
  authorized operation while target writers and server files remain checked. Live import and
  replacement requests cover scoped and global roles, current and stale tokens, and cleanup.
  The read allocation assertion now uses the shared exact-zero instrument.
- Lesson: [put a right where the effect happens](../LESSONS.md).

- Nested evaluation correction: sharing stores alone bypassed Sirix update cleanup and commit metadata; evaluated updates now share the caller’s pending updates and REST finalizes them after successful result evaluation.
