# Bug: cross-origin clients could not read any documented response header, nor send the documented preconditions

- Fix / issue: branch `fm/sirix-query-paging-bugs`; requirement
  [REST-220](../../spec/REST-api.md#rest-220--cross-origin-header-access). Found by the
  large-query-results design comparison, which needs paging headers a browser can read.
- Symptom: the CORS handler set no `Access-Control-Expose-Headers`, so a browser on another origin
  gave scripts only the CORS-safelisted response headers. The `ETag` of a read or update and
  `Sirix-Diff-Source`, both documented in `openapi.yaml`, were invisible to a cross-origin web
  client, although the server sent them. The allowed request headers had the mirror-image hole:
  `If-Match` and `If-None-Match` were missing, so the preflight refused them and that client could
  not send a precondition back even once it could read an `ETag`.
- Trigger: any request with an admitted `Origin`, for example `HEAD /db/r` on a hashed resource
  from a web GUI served from another origin.
- Root cause: `SirixVerticle` configured allowed origins, request headers, methods and credentials
  on its `CorsHandler`, but no exposed headers, and its allowed request headers were a hand-written
  list from the first version of the API. Nothing tied either list to the published schema, so every
  header documented later — `ETag` handling, then `Sirix-Diff-Source`, and the `If-Match` and
  `If-None-Match` preconditions — was declared in `openapi.yaml` while the CORS configuration stayed
  as it was.
- Why tests missed it: the REST tests use a server-side HTTP client, which reads every header and
  ignores CORS, and no test sent an `Origin`.
- Regression test: `CorsExposedHeadersTest.everyDocumentedResponseHeaderIsExposed` reads the served
  `openapi.yaml`, collects every response header it declares and requires each in
  `Access-Control-Expose-Headers`; `theETagOfAResourceReadIsExposed` checks a real read
  (`./gradlew :sirix-rest-api:offlineTest --tests io.sirix.rest.CorsExposedHeadersTest`). Before the
  fix both failed with `a cross-origin response must carry Access-Control-Expose-Headers ==>
  expected: not <null>`; after it they pass. `everyDocumentedRequestHeaderIsAllowed` does the same
  walk for the schema's `in: header` parameters and preflights each one; before the fix it failed
  with `Access-Control-Allow-Headers must name "if-none-match"`. The allow-list is a superset of
  those parameters, so `theTransportRequestHeadersStayAllowed` pins the rest of it that the API
  depends on — the bearer token of the schema's `securitySchemes` and the media type of its request
  bodies — and, by asking for neither in its preflight, also shows the answer is the configured list
  rather than an echo of the request.
- Lesson: derive both CORS header checks from the published schema, so documenting a header without
  admitting it in its direction fails a test ([Lessons](../LESSONS.md)).
