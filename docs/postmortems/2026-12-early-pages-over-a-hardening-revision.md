# Bug: a bulk load wrote its long values over the revision before it

- Fix / issue: finding 8 of [the model-checking report](../model-checking/bug-report.md),
  [TXN-703](../../spec/TXN-transactions-durability.md#txn-703--depth-one-async-commit-pipeline).
- Symptom: none at the time of the load. The revision before it was acknowledged, and its pages held values of the load.
- Trigger: `KEEP_OPEN_ASYNC_COMMIT`. A commit is synced in the background; the program empties the document
  and starts `ParallelBulkJsonImporter` with more than 64 MiB of long values.
- Root cause: a writer appends where the last durable revision ends. While revision N is still synced, that is the
  end of N - 1, which is where the pages of N lie. The commit waits for N before it writes, and so did the
  projection indexes. The importer hands its long values to the storage writer before the commit and did
  not wait.
- Why tests missed it: the rule was in a comment at each caller that knew it. No test held a sync back
  while a load ran.
- Regression test: `SuccessorOfHardeningCommitTest`. It counts the writes during the sync: without the repair, 291.
- Repair: the load waits, because it opens a publication scope (finding 7). The storage writer itself keeps a page in
  memory that arrives while N is synced, so a caller that forgets to wait costs memory and not a
  revision. It asks before the first early page of a transaction, not for each page.
- Siblings: ordinary insertions write no page early in this mode. The storage epochs, which do, are off in it.
- Lesson: see [LESSONS.md](../LESSONS.md): the rule about a position in a file belongs to the code that takes the position.
