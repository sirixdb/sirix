# Bug: a writer that waits holds what others need

- Fix / issue: [#1697](https://github.com/sirixdb/sirix/issues/1697); the reported part was repaired
  by [#1353](https://github.com/sirixdb/sirix/pull/1353), the rest by the change that adds this file.
- Symptom: with 1.0.0-beta7 a commit took 4.5 s instead of 0.02 s while a second `beginNodeTrx` on
  the session waited its five seconds. On `main` the same program commits in 0.01 s. Looking for the
  pattern elsewhere found, on `main`: writers overtaken until they timed out; `hasRunningNodeWriteTrx()`
  answering `true` without a writer; a timeout on a closed session reported as a transaction left open;
  a backup's interruption lost; `DELETE /{database}` stopping the whole REST server while an import into
  that database was running; reads that waited for updates and updating queries.
- Trigger: any two writers of one resource. For the server: a `PUT` whose body is still arriving and a
  `DELETE` of its database; or as many waiting updating queries as the server has worker threads.
- Root cause: a call that waited for the writer permit, or for the hold of a running create, kept
  something the owner needs to finish. In beta7 this was the session's monitor, because `beginNodeTrx`
  was `synchronized` around the wait and `commit` takes the same monitor. In the server it was the
  thread: the event loop reads the body of the import being waited for, and `executeBlocking` without
  `ordered = false` is one queue for all requests. The permit was an unfair semaphore, so whoever
  released it could take it again ahead of the queue, and the probe answered by taking the permit.
- Why tests missed it: tests of a refused writer looked at the refused call only, never at what the
  other calls could do during the wait. The REST tests sent one request at a time, or raced requests
  that all finish by themselves.
- Regression test: `WriterAdmissionWaitTest`, `WriterPermitOrderPropertyTest` (`:sirix-core:test`),
  `WaitingWriteRequestTest` (`:sirix-rest-api:offlineTest`). `.github/evidence/waiting-writer.json`
  records that the two core suites fail on the base and pass with the change; the cases for what #1353
  repaired pass on both and are guards. `fail_before.py` cannot judge the REST module, because other
  tests of the module name classes this change adds. `WaitingWriteRequestTest` alone, added to the
  base, fails in 8 of its 10 cases there.
- Lesson: list what a waiting call holds, threads included, against what the call it waits for needs;
  [`../LESSONS.md`](../LESSONS.md) is the permanent destination
  (see the [fragment convention](../../changelog.d/README.md)).
