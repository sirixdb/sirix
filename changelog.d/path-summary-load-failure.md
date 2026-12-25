---
section: Fixed
---
- **A path summary with an unreadable record is refused instead of being answered short.** When a
  path-summary record was absent or its page failed to load, opening the summary either never
  returned or yielded an empty summary and cached it for every later reader of the revision. The open
  now fails with a `SirixIOException` that names the node and the revision, caches nothing and releases
  its reader. A path lookup on an open summary fails in the same way when the root cannot be read;
  before, it could return part of the matching classes
  ([write-up](docs/postmortems/path-summary-load-failure.md),
  [TXN-911](spec/TXN-transactions-durability.md#txn-911--path-summary-consistency-after-every-write)).
