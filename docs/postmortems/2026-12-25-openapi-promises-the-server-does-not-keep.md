# Bug: `openapi.yaml` describes answers and requests the server does not know

- Fix / issue: [#1388](https://github.com/sirixdb/sirix/issues/1388)
- Symptom: a client generated from the schema failed against the server. `POST /logout` refused the
  documented body with 400; `POST /token` refused password credentials sent as the documented form with
  500; the description of `metadata.hash` still told clients to send it in `If-Match`;
  `GET /{database}` answered 404 without the documented body, and six operations gave statuses
  the schema does not list.
- Trigger: any request below that uses the schema as written.
- Root cause: the schema is written by hand. The check of [REST-101](../../spec/REST-api.md#rest-101--one-rest-schema-baseline)
  held each answer a test happened to receive against the schema, so it could only find an answer the
  schema omits. Nothing asked the opposite question: whether the server gives what the schema promises.
- Why tests missed it: no test sent the documented logout or form body, and the statuses no suite
  reached were not known to be unreached.
- Regression test: `RestOpenApiConformance`. It reads every operation and status from the schema and needs
  a live request for each, so documenting a status without one fails. It also builds the token and logout
  bodies from the schema and compares the router with the documented routes. On `0f01d501e` it fails for
  each symptom above.
  `./gradlew :sirix-rest-api:offlineTest --tests '*RestOpenApiConformance'`
- Lesson: [check a contract in both directions](../LESSONS.md).

## What was corrected, and where

| Place | The schema said | The server does | Corrected |
|---|---|---|---|
| `POST /logout` body | the object `POST /token` returned | reads `principal.access-token` and `principal.refresh-token` | schema |
| `POST /token` form body | username and password | reads the refresh and authorization-code members only | schema |
| `GET /user/authorize` | 400 without a body, no 500 | no answer at all; 500 without an identity provider | server and schema |
| `GET /{database}` | 404 with the `Error` object, no 400 | 404 without a body; 400 for an invalid name | server and schema |
| both `PUT` routes, `POST /{database}`, history, diff | no 404 | 404 for a `Content-Type` or `Accept` no route takes | schema |
| `metadata.hash` | a form of the `If-Match` token | refused as a token with 400 | schema |
| a body that is not well-formed | 400 everywhere | 500, except on `/token`, `/logout` and revert | schema |
| absent target of history and diff | 404 | 500 | schema |

The specification decides only the two server corrections (REST-209). In the other rows the server was
taken as right, which does not mean that its behaviour is the better one.

## The test harness hid the authenticated path

`OfflineRestServer` gave the router a Mockito spy of `Vertx`. A spy owns no context, so
`getOrCreateContext` on it created a second one, and every handler step ran behind the request's body
instead of before it. With authentication switched on, each `PUT` failed there with "Request has already
been read"; a deployed server answered 150 of 150. The harness paused the request to
hide the same effect without authentication. It now hands out the request's own context and needs no pause.
