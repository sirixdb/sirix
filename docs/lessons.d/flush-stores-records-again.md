---
kind: row
---
| The heap of a record page only grew, so a page of 100 short path records that changed at every flush counted as full, and each of them went to an overflow page at every later flush; the flush also wrote the pages the next records go to. Every value was right, and up to 41 % of a store had no reader. | Count what a file holds that no revision reaches, not only what a revision holds: decode every page and mark the ones the roots reach. Bytes that a page no longer needs must not count when it decides what fits. | [Flush stores records again](postmortems/flush-stores-records-again.md), `FlushWrittenPagesTest`, `RecordPageHeapReuseTest` |
