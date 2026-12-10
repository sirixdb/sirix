# Bug: the field-history benchmark leaves 5,001 transactions open per call

- Fix / issue: found while adding `VersionedDocWorkloadBenchmark.w4FieldHistoryAxis` to the nightly
  set (stage 1c of the nightly redesign); fixed in the same change.
- Symptom: a JMH trial of `w4FieldHistoryAxis` fails at about its fourteenth call with
  `IllegalStateException: No free slots in RevisionEpochTracker (max=65536). Too many concurrent
  transactions.` The allocation leg of the nightly recorder (single-shot batches of 10) died in its
  second measured iteration; a timed leg would die within its first second-long iteration. The
  benchmark, added on 2026-08-01, could never finish a trial of more than 13 calls.
- Trigger: any trial of more than 13 calls, on the 5,001-revision history the benchmark builds.
- Root cause: `AllTimeAxis` opens one read-only transaction per revision and hands every
  transaction that holds the node to its caller, who owns it and must close it (the axis closes only
  the ones it does not return). The benchmark read each transaction and dropped it. An open
  transaction holds one of the session's 65,536 revision-epoch slots until it is closed, so each call
  kept 5,001 slots and the fourteenth call found none.
- Why tests missed it: no test or smoke ran the method more than once per JVM, and the benchmark was
  not in any scheduled set, so nothing ran it at all until it was added to the nightly.
- Regression test: `:sirix-benchmarks:verifyNightlyReadBenchmarks` (`NightlyReadBenchmarksSmoke`) runs
  `w4FieldHistoryAxis` 16 times in one trial. With the method as it was it fails with the slot error
  above; with each yielded transaction closed it passes (both runs recorded in the pull request).
- Lesson: a temporal axis yields transactions its caller owns; close each one, and smoke-run a
  benchmark for more calls than any per-session resource it consumes per call can cover. Recorded in
  [the lesson fragment](../lessons.d/temporal-axis-yields-owned-transactions.md)
  (see the [fragment convention](../../changelog.d/README.md)).
