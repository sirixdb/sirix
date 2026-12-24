# Bug: a missing `If-Match` on a hashed resource answered 500

- Fix / issue: this change; the interim requirement REST-218, retired into
  [RETIRED](../../spec/RETIRED.md) and replaced by
  [REST-204](../../spec/REST-api.md#rest-204--conditional-write-token-preconditions).
  Found by the full-spec design review while reconciling the OpenAPI text with the handlers.
- Symptom: `POST` (update of a node) or `DELETE ?nodeId=` on a resource created with a node hash
  and sent without `If-Match` or `ETag` returned `500 Internal server error`. The OpenAPI schema
  documents 400 for that request, and a stale hash already returned 400. A client could not tell
  its own omission from a server fault, and the error was logged as a server failure.
- Trigger: any JSON or XML update or delete of a non-root node on a `hashType=ROLLING`
  resource with neither header.
- Root cause: `checkNodeHashPrecondition` signalled the missing header with
  `IllegalStateException`. `routerFailureHandler` maps `IllegalArgumentException`, `QueryException`
  and `HttpException` to client errors and treats every other throwable as an internal failure,
  and `IllegalStateException` is deliberately not mapped (REST-209): it is also what the diff
  cache and database integrity checks throw for genuine server faults. The precondition code
  chose a type the mapping, by design, treats as a server error, and nothing connected the two.
- Why tests missed it: the only exercised outcomes of the precondition were a matching header and
  a stale one. No test sent the request without the header, and the spec's gap note recorded the
  500 as a known gap instead of a failing check.
- Regression test: `MissingNodePreconditionTest` (JSON and XML, update and delete) failed before
  the fix with `{"statusCode":500,"message":"Internal server error"}` instead of 400, and passes
  after. Its two control tests, a resource without hashes and a supplied hash, pass on both sides.
  `RequestFailureHandlingTest.preconditionFailureKeepsStatusAndTokenWhileIllegalStateStays500`
  (then named `missingPreconditionIs400WhileIllegalStateStays500`) pins that a plain
  `IllegalStateException` stays a 500. Run with `:sirix-rest-api:offlineTest --tests <class>`.
- Lesson: a client error needs its own exception type and a mapping test; do not reuse a type the
  failure mapping treats as a server error, and do not widen the mapping to the shared base type.
- Later: the node-hash precondition and `MissingNodePreconditionTest` were retired when the
  revision token replaced it (REST-204). The lesson still holds: the token's refusals have their own
  type, `PreconditionFailureException`, pinned by
  `RequestFailureHandlingTest.preconditionFailureKeepsStatusAndTokenWhileIllegalStateStays500`.
  Recorded in [LESSONS.md](../LESSONS.md).
