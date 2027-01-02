---
kind: row
---
| A test that holds one reader at a pause and truncates beside it ran both on the common pool. With four processors it passed; with two the pool has one thread, the paused reader had it, and the truncation never began: a timeout that read like a lock in the product. | A test that holds one thread back to watch another gives each of them a thread of its own. Before a timeout is called a deadlock, look whether the other side has started. | `TruncationAgainstOpeningReaderTest`, `OWN_THREAD`; run with `-XX:ActiveProcessorCount=2` |
