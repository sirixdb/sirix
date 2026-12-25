# Bug: `GET /user/authorize` never answers outside the authorization-code flow

- Fix / issue: [#1616](https://github.com/sirixdb/sirix/issues/1616)
- Symptom: the request hung until the client gave up. The schema documents a 400.
- Trigger: `GET /user/authorize` on a server whose `oAuthFlowType` is not `AUTH_CODE`, which is the default.
- Root cause: the handler assigned `response().statusCode = 400` and returned. Assigning a status only
  prepares a response; nothing ended it, and nothing handed the request to the failure handler that
  ends every other refusal.
- Why tests missed it: no test called the route. The failure handler has its own test, but a handler
  that never reaches it is outside that test, and no test asked the question of every route.
- Regression test: `RouteTerminationTest.authorizeIsRefusedOutsideTheAuthorizationCodeFlow`, one case for
  each OAuth2 flow. It times out on `0f01d501e` for the five flows that must be refused.
  `./gradlew :sirix-rest-api:offlineTest --tests '*RouteTerminationTest'`
- Lesson: [a status without an end is no answer](../LESSONS.md).

## The other handlers

`RouteTerminationTest.aMalformedRequestIsAnswered` calls every documented operation on a JSON resource, an
XML resource and names that do not exist, with one path segment, parameter, header or body malformed at a
time, and gives each request ten seconds; `RouteTerminationProperty` combines faults at random. The requests are generated from `openapi.yaml`, and
`RestOpenApiConformance.theServedRoutesAreTheDocumentedOperations` holds that file and the router
to the same set of routes. `/user/authorize` was the only route that did not answer.
