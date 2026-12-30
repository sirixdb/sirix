# Bug: HEAD and GET gave different answers to one request

- Fix / issue: follow-up of [#1659](https://github.com/sirixdb/sirix/issues/1659), after the
  [range selectors](rest-head-range-selectors.md) were repaired.
- Symptom: with the revision selectors aligned, HEAD still differed from GET. It answered 404 or 500
  for a resource GET serves, depending on `Accept`; it sent no `Content-Type`; it answered 200 for a
  body, window, `snapshot` or `If-Match` parameter GET refuses with 400; for a resource without a
  commit it returned the token of a revision that does not exist; and for a revision that retention
  had pruned it returned 200 and a token where GET answered 500. GET itself answered 500 for a
  database or resource that does not exist and for a pruned revision.
- Trigger: any of these requests on `/{database}/{resource}`, JSON or XML.
- Root cause: HEAD was a second implementation of GET's preparation. The router chose its handler by
  `Accept`, GET's by the stored format; each handler validated what it happened to read. The missing
  404 and 410 had the same root in GET: the engine's exceptions for an absent resource and a pruned
  revision had no status, so they fell through to 500.
- Fix: the steps both methods share are functions both call (`ReadResponse.kt`, `QueryRequest.kt`,
  `JsonReadShape.kt`), HEAD has one route and runs GET's order, and only the serialization is GET's own.
  A failure that reports a pruned revision is recognised by its cause: the history route loads its
  revisions on other threads, and their failure arrives wrapped, so the mapping of the direct
  failure alone left that route at 500.
- Why tests missed it: the parity tests of the first repair varied the revision selectors only, always
  sent the resource's own format in `Accept` and compared status and token, not the headers.
- Regression test: `ReadAnswerParityTest` states the answer of both methods for each group of requests,
  and `HeadGetSelectionProperty` now varies `Accept`, the preconditions, the shape and the window with
  GET as the oracle. Both fail before the fix and pass after. The property found one more difference
  while it was extended, a result window that ends before it starts. Run with
  `./gradlew :sirix-rest-api:offlineTest --tests '*ReadAnswerParityTest' --tests '*HeadGetSelectionProperty'`.
- Lesson: when one operation is defined as another without its body, share the code up to the body and let
  a property vary everything a request can carry ([LESSONS](../LESSONS.md)).
