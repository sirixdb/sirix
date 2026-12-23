---
section: Added
---
- **Query results page through one snapshot, with a "more" signal.** A query request with
  `startResultSeqIndex` now answers `Sirix-Result-More: true|false`, telling whether an item
  follows the window, and every paged request answers a `Sirix-Snapshot` token. Sent back as
  `snapshot` with the next window, the token makes every `jn:doc` / `xn:doc` without a revision,
  and the context item of a resource query, read the revision the first window read, whatever was
  committed since. The server keeps no cursor: the token names the revisions, it never expires, and
  any server instance can continue it. Send the token with the window it continues: `snapshot`
  without `startResultSeqIndex` is refused with 400. It belongs to a query: a read without `query`
  ignores it and is served at the revision `revision`, `revision-timestamp` or the head selects.
  A token whose resource was replaced or removed, or whose revision was pruned, answers 410 Gone,
  and a resource that held no document at the snapshot instant contributes none. A query that
  changes data sent with `snapshot` is refused with
  400, as one sent with a result window already is, and cross-origin browsers can read both
  headers ([REST-401 to REST-404](spec/REST-api.md#rest-401--query-result-window-and-continuation-signal)).
  The pin holds on every route the optimizer picks (index scans, projections, the vectorized
  executor), and under a token `sdb:most-recent-revision` answers the pinned revision while
  `jn:last-existing`, `jn:first-existing`, `sdb:item-history` and `sdb:is-deleted` stop at it.
  Forward temporal navigation stops there too: `jn:next`, `jn:last`, `jn:future` and `jn:all-times`
  answer nothing from a revision the snapshot does not include. These histories never open or
  prefetch readers beyond the pin, and early stream closure releases their pending readers.
  Removed-target continuations answer 410 before opening resource-scoped JSON/XML query contexts.
  Optimizer metadata probes do not pin solely explicit revision or timestamp reads, including
  dynamic operands and declined rewrites, and a resource query naming `revision` or
  `revision-timestamp` records no pin for the resource it addresses, so replacing that resource
  between windows leaves it served as the explicit read it is. Such a read also keeps the index
  route it takes without a token: a revision or instant that only resolves at runtime is planned
  against the resource's head, so `jn:open('db','res',xs:dateTime($t))` and `jn:doc('db','res',$r)`
  still reach the path, name, CAS and valid-time indexes. A pruned revision still answers 410, and
  the message no longer claims the snapshot pinned a revision the request named itself. Retained structural items navigate their own history after sibling reads. A resource that held no
  document at the snapshot instant supplies no resource-query context, even with `nodeId=0`.
  On XML nodes the XQuery temporal
  axes are the exception: `future::`, `next::`, `previous::`, `first::`, `last::` and `all-time::`
  read the most recent revision, the head, and not the pinned revision; bounding them by the pin is
  a recorded follow-up.
  Embedders get the same through the stores' `implicitRevisions` builder option, which is asked with
  the resource's session and decides the revision every selection without a revision reads
  ([QRY-801](spec/QRY-query-execution.md#qry-801--one-resolver-answers-every-implicit-revision)).

Explicit timestamp source bootstrap retains projection serving without adding snapshot pins.
Implicit revision zero also means no temporal head/history item, including node key zero.
A collection lookup that answers no document - an absent document under a pin, or a pin the resolver
refuses - opens no reader for the empty revision and leaves the resource session it asked about to
the database handle that owns it, so every borrower keeps using it.
A snapshot token naming a database or resource no request can address is refused as malformed, and a
request checks each resource its token records for existence once, afresh on every page. A token
names each target as the engine opened it, so a query that spells a source `./db` or `res/` pages on
like any other, on the one pin of the one target.

This is the server stage of the paging work. The Query view's "Load more" row and the keyed,
revision-pinned expansion of a single huge stored item are a follow-up in the `sirixdb-web-gui`
repository, which this API now supports.
