# Bug: a failed query request saved a part of its changes

- Fix / issue: no issue of its own; named as a residual by
  [REST-226](../../spec/REST-api.md#rest-226--a-querys-rights-are-decided-where-the-engine-writes), closed by
  [REST-227](../../spec/REST-api.md#rest-227--a-query-request-that-fails-saves-nothing).
- Symptom: a query request was answered with an error, and a resource it had changed before the error had
  a new revision with that change. The caller gained no right by it: the saved change was one the caller
  was allowed to make.
- Trigger: a request in which a function opens the writer of a JSON resource and leaves it open, as the
  index functions do, whose query then changes that resource and fails afterwards, in any way. A request
  that changes two resources did the same when the commit of the first one failed.
- Root cause: two owners of one rule. Applying updates releases the writers it opened itself and leaves a
  writer that was open before to whoever opened it. The close of the JSON store commits every writer an
  update has used, because an embedded caller who works through the store expects that. Each rule is right
  where the writer can belong to a caller. On the server it cannot: the stores are created for one
  request. Nobody told the store that the request had failed, and its close is called in both cases.
- Fix: the server tells it. The evaluation and serialization of a request run inside
  `savingNothingOnFailure`, which calls `JsonDBStore.rollbackWriters` when they end with any error, before
  the compile chain closes the stores. The store forgets its sessions first and rolls back then, so a
  failure to roll back cannot lead to a commit either. The close itself is unchanged.
- XML: `BasicXmlDBStore.close` closes its databases, and that discards open writers. The same requests over
  XML resources saved nothing before the fix; the tests now hold that.
- Not fixed, recorded in REST-227: what a function committed by itself stays; a request over several
  resources commits them one after the other; and the server evaluates an updating query again when it
  serializes the result, so an error of that second evaluation answers a failure for changes that are
  saved.
- Found beside it, not part of this fix: two query requests that change one resource at the same time and
  both succeed can lose a change. An update is made on the revision its query has read; when another
  request has committed in between, the writer goes back to that older revision first, which is meant for
  editing history. The other change then stays in the history and is missing from the newest revision. A
  request with `If-Match` is refused instead.
- Why tests missed it: the tests of a failed update looked at the writer that the update opens, and the
  tests of a refused request at the resource the refusal names. None asked what the whole request had left
  behind in every resource after its stores were closed, and none opened a writer before the update.
- Regression test: `FailedQueryRequestHttpTest` reads the revisions, the content and the indexes of every
  resource after a failing request on each query route, and `FailedQueryRequestProperty` compares random
  sequences of successful and failing requests with a model. Eleven of their thirteen tests fail before
  the fix; the two others are the controls that a successful request is saved. Run with
  `./gradlew :sirix-rest-api:offlineTest --tests '*FailedQueryRequest*'` and
  `./gradlew :sirix-query:test --tests '*StoreWriterRollbackTest'`.
- Lesson: when a close commits, the owner has to say whether the work succeeded, and the test of a failure
  reads everything the request could reach, after the close ([LESSONS](../LESSONS.md)).
