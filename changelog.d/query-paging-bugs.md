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
- **A malformed result-window value in the JSON body answers `400` instead of `500`.** A
  `startResultSeqIndex`/`endResultSeqIndex` sent as a JSON string or boolean became an internal
  error, and a fraction was truncated into a different window. The body is now parsed strictly, and
  the `400` names the offending JSON type rather than echoing the value. In the query string such a
  value already answered `400`; what is new there is that the message names the parameter instead of
  reporting `For input string: …`
  ([REST-203](spec/REST-api.md#rest-203--serialization-revision-selection)).
- **`endResultSeqIndex` without `startResultSeqIndex` is now refused with `400`** naming both
  parameters, for any query. It was ignored, so the response carried the whole result sequence —
  unbounded, which is what paging exists to avoid — and an updating query was evaluated and
  committed once per request. This tightens input the server used to accept: a client sending only
  the end bound must add `startResultSeqIndex`, or drop both
  ([REST-219](spec/REST-api.md#rest-219--no-result-window-on-a-mutating-query)).
- **Cross-origin web clients can read the documented response headers, and send the documented
  preconditions back.** The CORS handler exposed no response header, so a browser on another origin
  could not read `ETag` or `Sirix-Diff-Source`, and its allowed request headers omitted `If-Match`
  and `If-None-Match`, so that client could not make a conditional update or read either. Every
  response header `openapi.yaml` declares is now listed in `Access-Control-Expose-Headers`, and
  every request header it declares in the preflight's `Access-Control-Allow-Headers`
  ([REST-220](spec/REST-api.md#rest-220--cross-origin-header-access),
  [write-up](docs/postmortems/cors-unexposed-response-headers.md)).
