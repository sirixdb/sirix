---
section: Fixed
---
- **Imports with asynchronous flushes no longer store the same records at every flush** — a flush
  wrote the path summary, the names and the pages an import was still filling again each time, and
  after some flushes each path record went to an overflow page of its own, in the committed revision
  as well. A flush now holds back up to 16 pages that go on changing, and a page makes room by
  removing replaced records before it moves one out of line
  ([TXN-314](spec/TXN-transactions-durability.md#txn-314--what-a-flush-writes-before-the-commit)).
  The data file of 60,000 GitHub events shrinks from 157.8 to 94.4 MB, of 100,000 ClickBench rows from
  81.2 to 48.0 MB, and of 500,000 JSONBench posts from 183.8 to 124.3 MB. A plain transaction gains too:
  records changed many times in it stay on their page.
  The stored form is unchanged; an existing store keeps its size until it is imported again.
