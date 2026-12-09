---
section: Added
---
- **Query results page through one snapshot, with a "more" signal.** A query request with
  `startResultSeqIndex` now answers `Sirix-Result-More: true|false`, telling whether an item
  follows the window, and every paged request answers a `Sirix-Snapshot` token. Sent back as
  `snapshot` with the next window, the token makes every `jn:doc` / `xn:doc` without a revision,
  and the context item of a resource query, read the revision the first window read, whatever was
  committed since. The server keeps no cursor: the token names the revisions, it never expires, and
  any server instance can continue it. A token whose resource was replaced or removed, or whose
  revision was pruned, answers 410 Gone. A query that changes data sent with `snapshot` is
  refused with 400, as one sent with a result window already is, and cross-origin browsers can read both
  headers ([REST-401 to REST-404](spec/REST-api.md#rest-401--query-result-window-and-continuation-signal)).
