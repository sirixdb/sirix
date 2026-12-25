# Bug: a request with broken percent-encoding was refused in plain text

- Fix / issue: this change, found while implementing
  [#1623](https://github.com/sirixdb/sirix/issues/1623); requirement
  [REST-209](../../spec/REST-api.md#rest-209--error-status-and-safe-response).
- Symptom: `GET /db/res/pathSummary?revision=%zz` answered 400 with the body `Bad Request` and no
  content type instead of the JSON error envelope. The status was right; a client that parses the error
  body failed on it. Every parameterized route was affected.
- Trigger: a path or a query string that is not valid percent-encoding, such as `%zz` or a trailing `%`.
- Root cause: Vert.x reads the request parameters while it matches a route with path parameters. The
  decoder's `IllegalArgumentException` is raised there, before a route is current, so the failure handler
  registered with `route().failureHandler` never applies and the router writes its own default answer.
  Only a handler registered with `Router.errorHandler` sees such a failure, and none was.
- Why tests missed it: the failure-handler tests raise their failures inside route handlers, and no test
  sent a request that cannot be decoded.
- Fix: the router has an error handler for 400 that writes the envelope.
- Regression test: `UndecodableRequestTest` and
  `RestPathSummaryErrorConformance.invalidParametersAndAbsentTargetsHaveExplicitErrors`; before the fix
  the response check reports "400: undocumented body of type null: Bad Request".
- Lesson: a route failure handler does not cover the router itself; see [LESSONS](../LESSONS.md).
