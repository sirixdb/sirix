---
section: Fixed
---
- **`openapi.yaml` describes what the server does.** Corrected are the body of `POST /logout`, the form body
  of `POST /token`, the description of `metadata.hash`, the 404 for an unsupported `Content-Type` or
  `Accept`, and the operations that answer a malformed body with 500. `GET /{database}` for a database
  that does not exist now carries the documented error object
  ([write-up](docs/postmortems/2026-12-25-openapi-promises-the-server-does-not-keep.md)).
