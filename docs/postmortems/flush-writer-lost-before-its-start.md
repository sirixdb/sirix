# Bug: A lost writing thread kept the next flush waiting for two minutes and failed it

- Fix / issue: TXN-708 clause 4.
- Symptom: with `KEEP_OPEN_ASYNC_FLUSH`, or with the storage epochs of a bulk load in `KEEP_OPEN_ASYNC_COMMIT`, the thread that writes the flush
  ended before it took its task. The next flush, commit, rollback or close waited the whole stall time of 120 seconds. Inserts
  and commits then failed, although nothing was wrong with the pages.
- Trigger: a thread of the append pool that dies in its first allocation, with a task it has already taken from the queue.
- Root cause: the claim between the two sides existed, but only a cancellation used it. The waiting writer looked for progress of
  the flush and never asked whether anybody had begun it.
- Why tests missed it: the repair of the [lost serializer](flush-waits-for-a-lost-serializer.md) recorded this wait as bounded in
  the specification and tested only that it ends.
- Regression test: `FlushWriterThreadLossTest`, each case with a limit of 60 seconds. On the old code 9 of the
  10 cases reach it; the one that passes is a thread that is only late.
- A trap of the repair: the task of a writer is one object for all its flushes. A thread that took it and comes late can now claim the flush
  after the one it was given. That is harmless only if the flush is complete before it can be claimed, so the claim is opened as the
  last step in front of the submission.
- A second trap: the first form of the repair took over every flush that had not begun after 50 milliseconds, also one that only
  waited its turn behind the flush of another writer. That added a thread to the appends, whose number is bounded.
  `PinnedTrieProjectionSpillColdReopenTest` of the query module found it; no test of the core module had two writers on one busy
  pool, and `aFlushBehindAnotherOneIsLeftToThePool` is that test now.
- A third one: the stall time of a flush ran while it waited for its turn. With slow writers in front of it, or with threads there that stood still, its
  transaction failed although nothing was wrong with its pages. Steps of the pool count as progress now, and behind threads without any the writer writes the
  flush: `aFlushBehindAThreadThatAdvancesOutlastsTheStallTime`, `aFlushBehindThreadsThatStandStillIsWrittenByTheWriter`.
- A fourth one: a lost flush keeps its place in the queue of the pool until its own writer waits for it. When idle writers held all places in that way,
  another writer waited the stall time for a place and failed for threads that were not its own. A writer without a place now writes
  its flush itself. It looks for one 50 milliseconds first and then twice at the pool, so a flush that finds a place does not pay for it.
  `aWriterDoesNotFailForThePlacesOfLostFlushes` reached its limit of 60 seconds on the old code.
- Lesson: see [the lessons](../LESSONS.md), "A bounded wait was taken for a repaired one".
