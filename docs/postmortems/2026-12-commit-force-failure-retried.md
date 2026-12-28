# Bug: a failed commit force was reported as a failed commit and then forced again

- Fix / issue: issue 1619, requirement
  [TXN-705](../../spec/TXN-transactions-durability.md#txn-705--unknown-durability-outcome-and-no-fsync-retry);
  branch `claude/txn-705-commit-outcome-unknown-bqoy07`.
- Symptom: when the force of a commit failed, `commit()` threw a plain `SirixIOException` and the
  writer went back to `RUNNING`. The caller was told that the commit had failed, although the
  revision could be on the device. A second `commit()`, a `rollback()`, the writer's `close()`,
  the next writer that borrowed the pooled channels, or the shutdown of the channel pool then
  forced the same file again. A force that succeeds after one that failed proves nothing: the
  kernel may have dropped the dirty pages of the first attempt and cleared the error. The commit
  could so return normally for data that never reached the device. Above the engine, REST
  answered 400 or a generic 500 and removed the resource a PUT had created, an MCP tool answered
  "Operation failed", and the query store committed again at its close.
- Trigger: any failing `FileChannel.force` or write-through write of a commit, on FILE_CHANNEL or
  MEMORY_MAPPED. With the force of barrier 1 of an explicit JSON commit failing once, the engine
  before the fix issued `force sirix.data` again from the close.
- Root cause: no state above one force call recorded that durability had been lost.
  `DataAllocationDurability.force` deliberately re-armed its dirty flag on failure "so that the
  next force retries", `FileChannelWriter.close` and `FileChannelStorage.closeSharedWriterChannels`
  forced whatever was still marked dirty, and `AbstractNodeTrxImpl.commitInternal` restored
  `RUNNING` for every failure that was not a known durable commit. Each layer treated an I/O
  error like an operation that had not happened, which is true for a write and false for a force.
  The requirement existed as one paragraph without the cases a caller meets (which failures,
  what close does, when the fence ends, how the outcome is resolved), so nothing was derived
  from it.
- Why tests missed it: the tests pinned the retry as the wanted behaviour
  (`failedMetadataForceKeepsTheUpgradeArmedForRetry`,
  `failedCloseForceIsInheritedByTheNextPooledWriter`). The fault injection threw before or after
  a writer operation instead of failing the force itself, no test counted the forces that
  followed a failure, and none reopened the store and compared it with what the caller had been
  told.
- Regression test: `UnknownCommitOutcomeConformanceTest` and `UnknownCommitOutcomePropertyTest`
  (`./gradlew :sirix-core:test --tests 'io.sirix.access.trx.node.UnknownCommitOutcomeConformanceTest' --tests 'io.sirix.property.UnknownCommitOutcomePropertyTest'`).
  They were committed with the requirement text before the fix (commit `39fa9aa`): on the
  unchanged engine 334 cases ran and 333 failed, with a plain `SirixIOException` instead of the
  report and with "force sirix.data AFTER THE FAILURE"; the one that passed asks a history without
  a failure. After the fix all pass. The four tests of `FileChannelWriterDeferredMetadataForceTest`
  that pinned the retry now assert its absence, and `PostDurableCleanupFailureTest` asserts the
  unknown outcome for a failure inside hardening.
- Fix: a per-resource `DurabilityFence` records the first failed barrier. The storages hand a
  writer only channels guarded by that fence (`StorageChannels.writerChannel`), so every force
  and write-through write is refused afterwards, also at close and at pool shutdown, and no call
  site can go around it. The commit throws `CommitOutcomeUnknownException` with the candidate revision
  and its commit timestamp, the writer becomes terminal, and every writer admission of the
  resource is refused with the same report until the open database closes.
  `ResourceSession.resolveCommitOutcome` tells the outcome after the reopen. The callers report
  the unknown outcome and neither retry nor clean up destructively.
- Second pass over the fix, before it was merged. `UnknownCommitOutcomeRecoveryTest` adds a model of
  the page cache that a power failure empties, and found what the first tests could not see:
  1. After the reopen the candidate revision was served from the operating system's cache and
     reported as `COMMITTED`, and a later power failure removed it, although the next commit had built
     on it. The first recovery now writes and forces both beacons of the accepted frontier again.
  2. A truncation whose barrier failed left no recovery marker, so nothing did that for it.
  3. The failure of a timed commit reached no caller, and close discarded the work silently.
  4. An interrupt closed the writer's channel; the closed channel stayed in the pool, and the refused
     force of a closed channel fenced a resource that had lost nothing.
  5. The commit timestamp of the unknown revision selected that unpublished revision for reads.
  6. A pipelined writer was marked as committed before it was marked as terminal, which left a moment
     in which a mutation could start (found by reading; no test reproduces the moment).
  7. A caller whose write was refused could not tell that from its own commit being in doubt, and the
     exception did not name the resource.
  8. While another request kept the database open, REST and MCP histories did not list the revision
     and did not say that its outcome was open.
  9. `awaitPendingAsyncCommit()` returned normally for a pipelined commit with an unknown outcome once
     another operation had reported it, although its normal return means that the commit is durable.
     A surviving mutant of the mutation lane led to it.
  The guard also hid the file descriptor from the writer's read-ahead advice.
- Siblings with the same cause, fixed here: the force at writer close; the force a pooled
  successor inherited; the force at pool shutdown; the rollback after a failed commit, which
  truncated and forced; the retry of `commit()` on the restored writer; the pipelined commit's
  foreground-failure path, which reported the foreground failure and hid the hardening failure;
  publication of the beacon head at writer close; and in the callers the removal of an existing
  resource's replacement target, the dropped exception type in the query store's document
  failures, and the store close that logged the report away. Named and left: a failed force of an
  index catalogue or a directory makes the outcome unknown but is not itself fenced against a
  later call on that path.
- Lesson: a failed durability barrier is a state of the file, not of the call. See
  [Lessons](../LESSONS.md).

## Interrupts during size queries and truncation (TXN-705 clause 1)

On JDK 25, interrupting a thread before it asked for the file size or truncated a file closed
the underlying channel while the guard still reported it open. The pool could then hand a dead
channel to the next writer. The interrupt tests exercised reads, writes and forces alone. Both
metadata operations can also throw `ClosedByInterruptException`. The guard now closes itself
on either closed-channel exception and leaves the resource available.

Run `./gradlew :sirix-core:test --tests '*DurabilityFenceTest.anInterruptedSizeOrTruncation*'`.
Before the fix both operations left `isOpen()` true. Both must leave it false and record no failed
barrier. Exercise every interruptible operation when testing a pooled channel's lifetime.

## Command ownership (TXN-705 clause 7)

The CLI assumed that one process per command meant every unknown outcome belonged to that
command. It omitted the database and told even a refused caller to check for its own revision.
The original end-to-end update test covered only a command's own force failure. The wrapped
exception and refusal cases in `UnknownCommitOutcomeCliTest` reproduced both omissions.
The CLI now identifies the database and preserves the refusal's instruction to reopen before
repeating the operation. Test both ownership states at each boundary that translates the error.

## Recovery after an interrupted truncation (TXN-705 clause 5)

A failed last barrier of `truncateTo(2)` left a cached primary naming revision 2 while the device
still named revision 4. Recovery truncated both files before forcing the cached frontier. After a
second failed force and power loss, the original primary reappeared without its pages or revision
record. Both persistent backends refused the open. Earlier tests lost power only after successful
recovery or retried recovery while the cached primary was still readable.

`UnknownCommitOutcomeRecoveryTest.aFailedRecoveryOfATruncationKeepsTheHistoryOnTheDevice`
reproduces this order on both backends. Recovery now validates the frame and forces the other
beacon before rewriting the source. Only then may it shorten either file. Test recovery as another
fallible write and lose power before giving it a second chance.

`FailedRecoveryConformanceTest` fails every step of the recovery after every failed barrier of a
commit and of a truncation, and lets each beacon copy on the device be old, new or damaged. Its first
version could not see some of these faults: the test storage forgot the older device bytes of a page
whose second force failed, and it counted a page that a failed force had left clean as covered by the
next force. Check such a storage model against the rule it stands for: after a failed force a page
reaches the device only when it is written again and forced.

## Writes on a history in doubt (TXN-705 clauses 1 and 3)

A failed barrier of `truncateTo` recorded the failed force but not that the history was in doubt; only
an unknown commit outcome refused the writers. Three things followed in the same process. The close or
the rollback of the writer read the beacons back and published the target as the newest revision,
although the device might still name the old one. The next writer started a recovery and wrote a
beacon copy before its first force was refused. And if an earlier recovery had settled the frontier of
that instance, the recovery needed no force at all and shortened the files.

The existing tests closed the database after the failure, where recovery is correct. They never asked
the same process for a writer. `FailedTruncationConformanceTest` does, compares the bytes of both
files before and after each refusal, and reads the published history again. A failed truncation now
refuses every write until the reopen, at the same places as an unknown commit outcome. When a failure
leaves a resource unusable for writes, test each operation the process can still call, not only the
reopen.
