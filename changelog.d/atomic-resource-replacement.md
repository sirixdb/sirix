---
section: Added
---
- **Atomic resource replacement** — `jn:replace-resource`/`xn:replace-resource`, with
  `jn:replace-resource-from`/`xn:replace-resource-from` for a file or URI source, replace one named
  resource with a fresh history: the old revisions are discarded and the new content becomes
  revision 1. The replacement is atomic
  ([TXN-405](spec/TXN-transactions-durability.md#txn-405--atomic-resource-replacement)): the content
  is written beside the resource and published over it in one step, so the resource that was there
  stays complete and readable until then and survives a failed, abandoned or interrupted replacement
  unchanged; a publish interrupted by a crash is completed, and an unpublished one discarded, when
  the database is next opened. A replacement needs CREATE, MODIFY and DELETE, is refused while
  another caller holds the resource, and refuses an absent resource with `SIRIXDBF0007`. `PUT
  /{database}/{resource}` replaces atomically through the same mechanism, answers 201 for a creation
  and 200 for a replacement, and accepts `If-None-Match: *` (create-only) and `If-Match: *`
  (replace-only), each answered 412 without effect
  ([REST-217](spec/REST-api.md#rest-217--resource-create-or-replace-preconditions)). `xn:drop-resource`
  joins `jn:drop-resource` so the XML functions can remove a resource too, and both now require
  DELETE from an embedded caller's authorizer as well and refuse an absent database or resource with
  `SIRIXDBF0007` instead of "No valid arguments specified"
  ([specification](docs/STORE_LOAD_FUNCTIONS_SPEC.md)).
