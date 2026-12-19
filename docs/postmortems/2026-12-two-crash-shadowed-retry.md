# Bug: a stale revision record shadowed an acknowledged retry

- Fix / issue: branch `fm/sirix-two-crash-recovery-tests`, found by a TLA+ model of commit and
  crash recovery (two crashes, default FILE_CHANNEL settings: lazy revision records, buffered
  beacons).
- Symptom: after a second power loss, opening an acknowledged revision failed with
  `SirixCorruptionException: Page corruption detected ... (compressed)`. The revision had been
  returned to the client as committed.
- Trigger: attempt A for revision N writes its 32-byte revisions-file record, and only that record
  reaches the device before power loss; the commit marker is lost too, so recovery does not trim.
  Attempt B commits revision N with other content and is acknowledged. Its buffered record is lost
  in a second power loss, while its forced tail-log entry and both beacons survive.
- Root cause: the reader trusts a checksum-valid directory record and consults the beacon tail log
  only when that record is missing or torn
  ([FMT-106](../../spec/FMT-disk-format.md#fmt-106--revision-record-tail-log)). The lazy profile
  makes B's record durable through the tail log alone, which is enough when the slot held zeros
  before. It is not enough when the slot holds an abandoned attempt's valid record: losing B's
  buffered write resurrects A's identity, which names pages that never became durable. The writer
  never checked what the slot held before reusing the revision number.
- Why tests missed it: `PowerLossSimulationTest` crashes once per sampled state. No test fed the
  crash image of one attempt into a recorded second attempt.
- Regression test: `TwoCrashRecoveryTest.acknowledgedRetrySurvivesValidOldRecord` and
  `retryBeforeBeaconBarrierSurvivesValidOldRecord` failed on unchanged main with the corruption
  above and pass after the fix. `crashesAcrossAttemptsKeepHistoryAndFrontier` (jqwik, random crash
  images) failed in 3 of 3 runs with the force disabled. The controls `invalidOldRecordAllowsRingRecovery`,
  `survivingMarkerTrimsOldRecord` and `orderedWritesProtectBothHistories` passed before and after.
- Fix: `FileChannelWriter` reads the record slot before staging a lazy record (one 32-byte pread
  into the scratch it already borrows). If the slot holds a different checksum-valid record, the
  beacon phase forces the revisions file ahead of the write-ahead barrier. A slot past a truncation
  needs no check: the next commit zero-fills and forces it while extending the preallocated region.
- Lesson: a salvage copy that only fills gaps cannot outvote stale valid data, so a write path
  that reuses a slot must make the replacement durable whenever the slot held valid bytes. See
  [Lessons](../LESSONS.md).
