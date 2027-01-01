# Bug: an updating query was evaluated twice

- Fix / issue: no issue of its own; named as a residual by
  [REST-230](../../spec/REST-api.md#rest-230--a-query-request-that-fails-saves-nothing), closed by
  [QRY-813](../../spec/QRY-query-execution.md#qry-813--an-updating-query-is-evaluated-once) and
  [REST-232](../../spec/REST-api.md#rest-232--a-failed-request-that-has-saved-something-says-so).
- Symptom: a function with a side effect ran twice for one updating query. An error that only the second
  evaluation raised was answered as a failure although the change was saved. An index created together
  with an update was created a second time: the server saved it in a revision of its own, and an embedded
  caller was left with an open writer that blocked the next one.
- Trigger: any updating query whose result is written out: on the server, in the command line and its
  shell, and for an embedded caller who serializes or reads the result. `bit:eval` of an updating query
  did the same inside another query.
- Root cause: a lazy result is a recipe, not a value. The query library reads it once to collect the
  updates, applies them, and returns the recipe. The server had a copy of that code.
- Fix: a query compiled by `SirixCompileChain`, and one evaluated by `bit:eval`, keeps the items of its
  only evaluation when its body is an updating expression (`EvaluatedOnceModule`). The server's copy is
  gone, which also gives a declared variable one value per request. Queries that only read stay lazy.
- A saved change whose answer fails: an updating expression answers nothing, so writing its answer cannot
  fail on the result. A query that commits by a function can fail later. The answer now carries
  `commitOutcome` `"committed"` beside the status of the error.
- Applied twice: found while testing this repair. Under the explicit commit strategy the query context kept
  the updates it had applied. The next query of that context, or the outer query of a `bit:eval`, applied
  them to the same writer again. The context now lets go of the list once the writers hold them, as under the
  automatic strategy. `HeldWriterUpdateTest` fails without it with a value inserted twice.
- XML and MCP: the XML handler used the same copy and is repaired with it. The query tool of the MCP server
  refuses updating queries; its write tools evaluate none.
- Why tests missed it: the tests compared the answer, which is empty for an updating expression both times,
  and the content, which a repeated evaluation does not change unless it has a side effect of its own. One
  helper function of a test even let later calls pass, with a comment that the query is evaluated again.
- Regression test: `UpdatingQueryEvaluationTest` and `UpdatingQueryAnswerHttpTest` count the calls of a
  function and the revisions. Run with `./gradlew :sirix-query:test --tests
  '*UpdatingQueryEvaluationTest'` and `./gradlew :sirix-rest-api:offlineTest --tests
  '*UpdatingQueryAnswerHttpTest'`.
- Lesson: a result that is read after its side effects were applied has to be a value
  ([LESSONS](../LESSONS.md)).
