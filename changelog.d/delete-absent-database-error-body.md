---
section: Fixed
---
- **A delete of a database that does not exist answers the documented error body.**
  `DELETE /{database}` and `DELETE /{database}/{resource}` answered 404 with an empty body and no
  media type, although the schema declares the `Error` object for that status. Both now carry the
  `statusCode`/`message` body every other refusal has; the status is unchanged
  ([REST-101](spec/REST-api.md#rest-101--one-rest-schema-baseline),
  [REST-209](spec/REST-api.md#rest-209--error-status-and-safe-response)).
