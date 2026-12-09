---
section: Fixed
---
- **Paging a query that mutates no longer applies its updates once per page.** Each
  `startResultSeqIndex` window re-evaluates its query, so an updating query committed a new
  revision for every page a client fetched. Such a request now fails with `400` before any effect,
  whether the query is updating or mutates through a function call such as `jn:store`,
  `jn:replace-resource` or `sdb:commit`; send it without a window
  ([REST-219](spec/REST-api.md#rest-219--no-result-window-on-a-mutating-query),
  [write-up](docs/postmortems/paged-updating-query-recommits.md)).
- **A result window in the JSON body is honoured on the resource-scoped query route too.** Only the
  global route read `startResultSeqIndex`/`endResultSeqIndex` from the body, so a body window sent to
  `POST /{database}/{resource}` was silently discarded: the response carried the whole result
  sequence, and a query that changes data was not refused. Such a request now gets the window it
  asked for, or the `400` above. The body carries the window on the `POST` query routes only, the
  only ones that read a request body; on a `GET` it is the query string that carries it, as before.
- **A malformed result-window value answers `400` naming the parameter instead of `500`.** A
  `startResultSeqIndex`/`endResultSeqIndex` that is not an integer — a JSON string, a boolean or a
  fraction in the body, an empty or non-numeric query parameter — became an internal error or, for
  a fraction, a silently truncated window. Both carriers are now parsed strictly
  ([REST-203](spec/REST-api.md#rest-203--serialization-revision-selection)).
- **Cross-origin web clients can read the documented response headers.** The CORS handler exposed
  none, so a browser on another origin could not read `ETag` or `Sirix-Diff-Source`. Every response
  header `openapi.yaml` declares is now listed in `Access-Control-Expose-Headers`
  ([REST-220](spec/REST-api.md#rest-220--cross-origin-readable-response-headers),
  [write-up](docs/postmortems/cors-unexposed-response-headers.md)).
