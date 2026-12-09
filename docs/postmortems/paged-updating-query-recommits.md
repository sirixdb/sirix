# Bug: paging an updating query applied its updates once per page

- Fix / issue: branch `fm/sirix-query-paging-bugs`; requirement
  [REST-219](../../spec/REST-api.md#rest-219--no-result-window-on-an-updating-query). Found by the
  large-query-results design comparison, which read the query path while planning revision-pinned
  paging.
- Symptom: a query request with `startResultSeqIndex` (and optionally `endResultSeqIndex`) whose
  query is updating answered 200 with an empty window and committed a new revision. Every window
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
  evaluation is the request's only one.
- Why tests missed it: the paging tests (`QuerySerializerLifecycleTest`) used mocked or read-only
  queries and checked windows and iterator cleanup, and the update tests ran without a window. No
  test combined an updating query with a window, and none counted revisions after a read-shaped
  request.
- Regression test: `UpdatingQueryResultWindowTest.aResultWindowOnAnUpdatingQueryIsRefusedWithoutAnyEffect`
  (`./gradlew :sirix-rest-api:offlineTest --tests io.sirix.rest.crud.UpdatingQueryResultWindowTest`)
  requests two windows on every query route, output format and parameter carrier and asserts the
  revision count and content are unchanged, then 400 with the refusal message. With the production
  change reverted (the message constant kept so the test compiles), all nine cases failed with
  `revisions of paging/doc ==> expected: <1> but was: <2>`; with it they pass. The controls
  `withoutAWindowTheUpdatingQueryCommitsOnce` and `aReadQueryStillPages` pass on both.
- Lesson: a stateless continuation that re-executes its request is only safe for side-effect-free
  requests; refuse or separate the side effect where the re-execution is decided
  ([Lessons](../LESSONS.md)).
