# Bug: cross-origin clients could not read any documented response header

- Fix / issue: branch `fm/sirix-query-paging-bugs`; requirement
  [REST-220](../../spec/REST-api.md#rest-220--cross-origin-readable-response-headers). Found by the
  large-query-results design comparison, which needs paging headers a browser can read.
- Symptom: the CORS handler set no `Access-Control-Expose-Headers`, so a browser on another origin
  gave scripts only the CORS-safelisted response headers. The `ETag` of a read or update and
  `Sirix-Diff-Source`, both documented in `openapi.yaml`, were invisible to a cross-origin web
  client, although the server sent them.
- Trigger: any request with an admitted `Origin`, for example `HEAD /db/r` on a hashed resource
  from a web GUI served from another origin.
- Root cause: `SirixVerticle` configured allowed origins, request headers, methods and credentials
  on its `CorsHandler`, but no exposed headers. Exposure is the response-side half of CORS, and
  each response header added later (`ETag` handling, then `Sirix-Diff-Source`) was documented in the
  schema without anything tying it to the CORS configuration.
- Why tests missed it: the REST tests use a server-side HTTP client, which reads every header and
  ignores CORS, and no test sent an `Origin`.
- Regression test: `CorsExposedHeadersTest.everyDocumentedResponseHeaderIsExposed` reads the served
  `openapi.yaml`, collects every response header it declares and requires each in
  `Access-Control-Expose-Headers`; `theETagOfAResourceReadIsExposed` checks a real read
  (`./gradlew :sirix-rest-api:offlineTest --tests io.sirix.rest.CorsExposedHeadersTest`). Before the
  fix both failed with `a cross-origin response must carry Access-Control-Expose-Headers ==>
  expected: not <null>`; after it they pass.
- Lesson: derive the CORS exposure check from the published schema, so documenting a response
  header without exposing it fails a test ([Lessons](../LESSONS.md)).
