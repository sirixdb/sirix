# Bug: A full disk left a resource that could not be opened

- Fix / issue: [issue 1695](https://github.com/sirixdb/sirix/issues/1695);
  [TXN-706](../../spec/TXN-transactions-durability.md#txn-706--a-failing-disk-costs-no-committed-revision).
- Symptom: small transactions ran until the disk was full. The last commit failed or returned, and
  from then on the resource could not be opened, also after space was free again, although hundreds of
  revisions had been committed before.
- Trigger: three causes were found, of which the first is the one of the report.
  1. Release 1.0.0-beta7, `FILE_CHANNEL`, a `tmpfs` of 64 MB: 279 commits return, then the open
     fails with "Truncated revision-root length header at offset 872248". `sirix.data` has 868352
     bytes, and both beacons are intact and name revision 281 at that offset. 190 of 190 runs end
     so.
  2. The version before this fix: the first commit that writes an index catalogue meets the full
     disk. It returns, and the next open for writing fails with "Index definitions couldn't be
     deserialized!".
  3. The version before this fix: the removal of a commit marker, or the diff file of a derived
     aggregate's commit, fails. `Database.close()` and `Databases.removeDatabase` then throw
     "Transaction is terminal after a durable commit cleanup failure", and so does every later
     attempt. With `KEEP_OPEN_ASYNC_COMMIT` neither `rollback()` nor `close()` of such a writer
     worked, so its resource admitted no other writer until the session was closed.
- Root cause:
  1. `FileChannelWriter` called `FileChannel.write` once and ignored how many bytes it had stored. A
     write that meets the end of the space stores what fits and returns normally; the error comes with
     the next attempt. The writer advanced by the full length and published beacons for a root that was
     never stored. The change that moved these writes to `writeFully` (pull request 1570) had already
     removed the cause on the main branch.
  2. `AbstractIndexController.serialize` printed into a `PrintStream` over the file. A `PrintStream`
     swallows every `IOException` of its stream and only sets a flag that nobody read, so the commit
     made an empty or cut catalogue durable and published the revision that needs it.
  3. TXN-307 ends a writer when a cleanup after the commit point fails, and such a writer refuses
     `rollback()`. `DerivedIndexMaintainer` ended its writers with a rollback in every case, and the
     close of a pipelined writer demanded one for changes it could not take back.
- Why tests missed it: the fault injection replaced the `Writer`, above the calls that can be cut
  short, and it threw instead of storing a part. No test looked at a file written past the `Writer`.
  The tests of a finished writer asserted that its close throws, not that it is closed.
- Regression test: `./gradlew :sirix-core:test --tests '*FailedWriteConformanceTest' --tests
  '*FailedWritePropertyTest' --tests '*FullDiskTest' --tests '*NodeTransactionAbortLifecycleTest'`.
  A file system fails at each file operation of a commit in turn: refused, cut short, full from there
  on. `FullDiskTest` fills a real `tmpfs`. The [original fail-before runs](https://github.com/sirixdb/sirix/blob/a5cb5e914882557867437d469eb601ab76f184c9/.github/evidence/full-disk.json)
  compared `e1dd4214c` with `d90bb48de`. The former failed 8 of 41 cases in
  `FailedWriteConformanceTest`, 2 of 4 in `UnfinishedCommitLogTest`, 4 of 151 in
  `NodeTransactionAbortLifecycleTest` and 1 of 4 in `FullDiskTest`. All 200 passed on the latter.
  These counts describe the original change only. After integration with main, the combined test
  sources require both the new `DurabilityFence` missing from main and `ValidTimeSplitPlanner`
  missing from `e1dd4214c`. Neither base can compile that entire set for a new CONV-308 proof.
- Lesson: a write has two failures, the exception and the short count, and an object that hides either
  must not stand between a commit and its file. See [LESSONS.md](../LESSONS.md).
