---
section: Fixed
---
- **Committed revisions survive a second power loss.** With the default FILE_CHANNEL settings, a
  checksum-valid revision record left by an interrupted attempt could shadow a later acknowledged
  commit of the same revision number. The writer now makes the replacement record durable before
  publishing it. A revision that recovery accepted from one beacon copy could also roll back after
  a second crash. On that same profile, a writer now restores the second copy before its first
  commit ([FMT-106](spec/FMT-disk-format.md#fmt-106--revision-record-tail-log),
  [TXN-604](spec/TXN-transactions-durability.md#txn-604--recover-from-durable-disk-frontier)).
- **Internal multi-resource commit compensates every committed participant.** When a later
  participant failed, earlier ones kept their new revisions
  ([JAPI-108](spec/JAPI-java-api.md#japi-108--resource-local-transaction-scope)).
