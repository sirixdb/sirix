---
section: Changed
---
- **A conditional-write token is refused, not dropped, where a request names no resource.** The
  multipart bulk creation `POST /{database}` and the database creation `PUT /{database}` accepted an
  `If-Match` (or the legacy request `ETag`) header and ignored it. An upload whose filename names an
  existing resource replaces that resource's whole history, so a stale token was silently overwritten
  there. Both routes now answer 400 with the documented error body, before an upload file is staged
  and before the database is created, as the delete of a whole database and the database-wide query
  route already did ([REST-210](spec/REST-api.md#rest-210--resource-creation-and-query-import-boundaries),
  [REST-212](spec/REST-api.md#rest-212--precondition-scope-for-root-and-query-mutations)). The same
  now holds for `If-None-Match` on every one of those routes: `If-None-Match: *` asks for a creation
  that replaces nothing, and an upload naming an existing resource replaced it all the same. Replace
  a single resource conditionally with `PUT /{database}/{resource}`, the one route that evaluates
  both headers.
