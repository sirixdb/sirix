# Bug: paging an updating query applied its updates once per page

- Fix / issue: branch `fm/sirix-query-paging-bugs`; requirement
  [REST-219](../../spec/REST-api.md#rest-219--no-result-window-on-a-mutating-query). Found by the
  large-query-results design comparison, which read the query path while planning revision-pinned
  paging.
- Symptom: a query request with `startResultSeqIndex` (and optionally `endResultSeqIndex`) whose
  query mutates answered 200 with an empty window and committed a new revision. Every window
  request evaluates the query anew, so a client paging the result applied the update again with
  each page it fetched. Expected: a request the client sends to read a window does not repeat a
  mutation; it is refused instead.
- Trigger: `POST /` with `{"query": "append json 4 into jn:doc('db','r').items",
  "startResultSeqIndex": 0, "endResultSeqIndex": 0}`, repeated with the next window; the same
  through the query string, XML output and the resource-scoped query read.
- Root cause: a window is served statelessly, by compiling and evaluating the query again and
  skipping to the window's start (`QuerySerializer.serializePaginated`). Evaluation goes through
  `PermissionCheckingQuery.run`, which, for an updating body, drains the result to collect every
  pending update and calls `applyUpdates()`, and the request's `CommitStrategy.AUTO` commits them.
  So re-evaluation, which is harmless for a read, is a repeated side effect for an update. Nothing
  connected the two decisions: paging assumed queries are pure, and the update path assumed each
  evaluation is the request's only one. The compiler's `isUpdating` flag is also only half of
  "this query mutates": `jn:store`, `jn:load`, `jn:replace-resource`, `jn:import`, `sdb:commit`,
  `sdb:rollback` and most of the index DDL mutate from an ordinary function call and declare no
  flag, so a first fix placed at that flag would have left the same mutation-per-page reachable.
  The boundary all of them do pass before any effect is the request's `MutationAuthorizer`
  (`SessionMutationAuthorizer`), reached through `MutationAuthorization` from the query context the
  REST layer feeds; marking the request there covers both kinds of mutation.
- Why tests missed it: the paging tests (`QuerySerializerLifecycleTest`) used mocked or read-only
  queries and checked windows and iterator cleanup, and the update tests ran without a window. No
  test combined an updating query with a window, and none counted revisions after a read-shaped
  request.
- Regression test: `UpdatingQueryResultWindowTest`
  (`./gradlew :sirix-rest-api:offlineTest --tests io.sirix.rest.crud.UpdatingQueryResultWindowTest`).
  `aResultWindowOnAnUpdatingQueryIsRefusedWithoutAnyEffect` requests two windows on every query
  route, output format and parameter carrier;
  `aResultWindowOnAMutatingFunctionCallIsRefusedWithoutAnyEffect` does the same for `jn:store`,
  `jn:load`, `jn:replace-resource`, `sdb:commit`, `sdb:rollback` and the CAS, path and name index
  DDL. Each asserts the resource list, revision count, content and index catalogue are unchanged,
  then 400 with a message that names `startResultSeqIndex` and says the query changes data or
  commits, and that names neither `endResultSeqIndex` — the refusal is about the window
  `startResultSeqIndex` opens, and a lone `endResultSeqIndex` has its own refusal — nor calls the
  query updating, which is false for a mutating function call. With the production change reverted (the
  message constant kept so the test compiles), the updating cases failed with
  `revisions of paging/doc ==> expected: <1> but was: <2>`; with only the `isUpdating`-gated half
  of the fix, the function-call cases still failed the same way. The controls
  `withoutAWindowTheSameMutatingFunctionCallTakesEffect`,
  `withoutAWindowTheUpdatingQueryCommitsOnce` and `aReadQueryStillPages` pass on both, so the
  refusal is not a broken query path. `endResultSeqIndexWithoutStartResultSeqIndexIsRefused` covers
  the incomplete pair, which used to be served as the whole result sequence and committed once per
  request.
- Lesson: a stateless continuation that re-executes its request is only safe for side-effect-free
  requests; mark the request read-only at the boundary every mutation already passes through,
  rather than at the nearest classification of "this mutates" ([Lessons](../LESSONS.md)).
