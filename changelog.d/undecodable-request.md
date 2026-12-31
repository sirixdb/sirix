---
section: Fixed
---
- **A request with broken percent-encoding gets the JSON error body.** A path or query string such as
  `?revision=%zz` was answered with 400 and the plain text `Bad Request` on every REST route. The body
  is now `{"statusCode":400,"message":…}` like every other refusal,
  and the OpenAPI document lists the 400 of `GET` and `PUT /{database}`
  ([write-up](docs/postmortems/undecodable-request-plain-text.md),
  [REST-209](spec/REST-api.md#rest-209--error-status-and-safe-response)).
