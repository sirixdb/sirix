# Bug: Bulk insertion switched on by the caller committed zero hashes and counts

- Fix / issue: descendant counts, step 2 (TXN-901); `AbstractNodeTrxImpl.setBulkInsertion` keeps
  per-insert maintenance on while the switch is on, with or without an auto-commit threshold.
- Symptom: A JSON resource replaced through `PUT /{database}/{resource}` held a descendant count
  of 0 on every container and, with `hashType=ROLLING`, a stored hash of 0 on every container (a
  leaf still answers a hash, which is derived from its own content on read). The same request
  body sent to create the resource gave correct values.
- Trigger: `setBulkInsertion(true)`, record-by-record inserts and `setBulkInsertion(false)` in a
  transaction opened without an auto-commit threshold. The REST streaming import does exactly this;
  it opens a transaction with a threshold to create a resource and one without to replace one.
- Root cause: Bulk-insertion mode skips per-insert hash and count maintenance because the subtree
  imports that use it internally run a pass over the imported records afterwards. A caller that
  switches the mode on itself has no such pass. `setBulkInsertion` re-enabled per-insert maintenance
  only for an auto-committing transaction, so a transaction without a threshold maintained nothing
  and nothing repaired it.
- Why tests missed it: The tests of the streaming import created resources and never replaced one
  with content, and the replacement tests compared content and settings, not hashes or counts.
- Regression test: `JsonNodeTrxImplTest.cursorInsertsInSwitchedBulkModeAreMaintained` in sirix-core
  (thresholds 0 and 3, with and without node hashes, against the same inserts in an ordinary
  transaction) and
  `RestReplacementCountsAndHashesTest` in sirix-rest-api (a replaced resource against a created
  one). `./gradlew :sirix-core:test --tests 'io.sirix.access.trx.node.json.JsonNodeTrxImplTest'`.
  Before the fix both threshold-0 cases fail with a stored count of 0 on the document root where 8
  is expected, and both cases of the REST test fail the same way; with the fix all pass.
- Lesson: A mode that defers work is safe only for the callers that also run the deferred work. A
  switch other code can flip keeps the result correct on its own, and its tests cover every kind
  of transaction that can reach it. See [LESSONS.md](../LESSONS.md).
