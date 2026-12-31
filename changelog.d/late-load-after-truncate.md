---
section: Fixed
---
- **A revision written after `truncateTo` no longer answers with the revision it replaced.** A thread
  that was reading a removed revision while another truncated could leave one of its pages in the
  cache. Readers of the next commits then got removed records or a checksum error, and a further
  commit could store the removed records again. The caches now tell the two histories apart
  ([TXN-404](spec/TXN-transactions-durability.md#txn-404--explicit-truncate)).
