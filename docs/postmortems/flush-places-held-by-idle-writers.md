# Bug: Writers that did nothing kept another writer from its flush until it failed

- Fix / issue: TXN-708 clause 6.
- Symptom: with `KEEP_OPEN_ASYNC_FLUSH`, or with the storage epochs of a bulk load, a writer waited 120 seconds for a place in the queue of the
  flushes. Its transaction then failed with "Snapshot append admission made no progress", although nothing was wrong with it.
- Trigger: as many writers as the queue has places lose the thread of their flush before it begins, and then stand idle. With
  four processors these are two writers.
- Root cause: a flush gives its place back when it has been written. A lost flush is written by its own writer, and only when that
  writer waits for it. A third writer had no way around the places, and the stall time was its only end.
- Why tests missed it: the tests of lost threads had one writer, and the specification named the case as a gap.
- Regression test: `FlushWriterThreadLossTest#aWriterCommitsWhileIdleWritersHoldEveryPlace`, for each versioning type. On the old
  code each reaches its limit of 60 seconds inside the wait for the place.
- The repair: the writer writes its flush itself if no thread of the pool is at work at two looks, or if none has advanced for
  the stall time. It does not touch the flushes of the others: to find those that a lost thread took with it, each flush would have to be entered in a
  list, which costs every writer something. At most as many writers go on without a place as the pool has threads.
- Lesson: see [the lessons](../LESSONS.md), "A writer waited for a place that only other writers could free".
