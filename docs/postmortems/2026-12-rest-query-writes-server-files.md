# Bug: a query of a caller who may only view overwrites a resource

- Fix / issue: [REST-226](../../spec/REST-api.md#rest-226--a-querys-rights-are-decided-where-the-engine-writes);
  no issue, found while the write permission of queries was reviewed for 1.0.
- Symptom: `POST /` with `{"query":"io:write('…/resources/r/data/sirix.data','hi')"}` by a user with
  the role `view` answered 200 and replaced the data file of the resource. `io:writeline` and
  `xn:serialize` with a file argument did the same, and `io:read` returned any file the server can
  read. Expected: 403, and nothing changed.
- Trigger: any of these functions in a query sent to either query route. A second, latent form: a
  function that opens a writer through a document's resource session and does not ask for the right
  itself. All functions shipped today do ask; a test function that does not was admitted and
  committed.
- Root cause: the right was checked by each function and store call that knew it writes. The set of
  effects was therefore the set somebody had thought of. Brackit predefines the functions of the
  namespace `io` for every compile chain, and nobody had listed them. The engine's own boundary,
  which already decides the preconditions of REST-212 for every write, was not told about rights.
  An updating query was guarded by one role for the whole server, which also refused a caller who
  holds the right on the one database the query changes.
- Why tests missed it: they enumerated the functions known to change a database and asserted a
  refusal for each. No test asked what else a query can do, and none used a function outside the
  list.
- What was tried and did not reproduce: that the query route evaluates the body of an updating query
  before it checks the right. The check came first. 56 functions and expressions and 17 routes that
  change a resource or a database refused a view-only user with 403 before the change as well.
- Regression test: `QueryRightsHttpTest`
  (`./gradlew :sirix-rest-api:offlineTest --tests '*QueryRightsHttpTest*'`). Before the change nine of
  its thirteen cases fail, among them `aQueryOpensNoFileOfTheServer` (200 instead of 403) and
  `aChangeByAnUnknownFunctionNeedsExactlyItsRights` (a writer admitted to a caller with `view`).
- Lesson: [put a right where the effect happens](../LESSONS.md).
