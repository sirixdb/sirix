---
section: Fixed
---
- **A store or load that fails leaves nothing behind.** `jn:store`, `jn:load`, `xn:store`, `xn:load` and the
  collection calls that add content to an existing database create all resources of the call complete, or
  none. Until now malformed content left an empty or half-filled resource, and its name was taken for the next
  attempt. This also holds when the process ends in the middle: the next open of the database removes what was
  not finished ([TXN-407](spec/TXN-transactions-durability.md#txn-407--a-store-adds-its-resources-complete-or-not-at-all)).
  A resource becomes visible when it is complete, several of one call together. A content that is imported into
  a resource that exists already is now one transaction, without intermediate revisions; its memory stays
  bounded by the configuration, as it was with them, on the `FILE_CHANNEL` and `MEMORY_MAPPED` backends. `xn:store` and
  `XmlDBCollection.addAll` with several documents now save the commit message and timestamp they are given
  ([write-up](docs/postmortems/2027-01-failed-store-left-an-empty-resource.md)).
