# TXN — Transactions, durability and recovery

Spec target: **1.0.0**. Chapter status: **Draft for adoption before the approximately
9 December 2026 freeze**. Code baseline: `13f65148b117b9c8e1858a7f1510d2f65501bad9` (17 November 2026).
[Conventions](CONV-conventions.md) define requirement status, evidence and conformance.
Existing test links are evidence inventories, not assertions that tests passed in this task.

## Scope

Node and page writers, persistent FILE_CHANNEL/MEMORY_MAPPED resources, IN_MEMORY exceptions, recovery, async modes, lifecycle hooks, backup consistency, the maintenance of stored descendant counts by ordinary transactions and streaming imports (TXN-901 to TXN-908), the consistency of the path summary after every write (TXN-911), that a write takes effect or is refused (TXN-912), and restricted index membership after a retained-class rename (TXN-913). Existing sample IDs TXN-101 through TXN-705 retain their subject; new decisions extend the chapter, among them TXN-405 for atomic resource replacement.

## Requirements

### TXN-101 — Process ownership

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [DatabaseLock.java](../bundles/sirix-core/src/main/java/io/sirix/access/DatabaseLock.java); [DatabaseHandle.java](../bundles/sirix-core/src/main/java/io/sirix/access/DatabaseHandle.java):`close`
- **Verified by:** [DatabaseOwnershipTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/DatabaseOwnershipTest.java)
- **Evidence class:** code+test (source inspection)
- **Gap/note:** Source/test mapping inspected; execution and full conformance remain to be established.

Only one operating-system process MUST own a database at a time. A second process open MUST fail with `SirixDatabaseLockException`; process exit or crash MUST release the operating-system lock. Multiple handles inside the owner process MUST share ownership safely.

### TXN-102 — Exclusive and bounded writer admission

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [WriteLocksRegistry.java](../bundles/sirix-core/src/main/java/io/sirix/access/WriteLocksRegistry.java); [AbstractResourceSession.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/node/AbstractResourceSession.java):`beginNodeTrx`; [AbstractResourceSession.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/node/AbstractResourceSession.java):`beginStorageEngineWriter`
- **Verified by:** [ResourceSessionTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/node/json/ResourceSessionTest.java); [AbstractResourceSessionWriteFailureCleanupTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/node/AbstractResourceSessionWriteFailureCleanupTest.java) **Planned:** WriterAdmissionConformance: same resource through two handles, independent resource progress, timeout and interruption on both admission paths.
- **Evidence class:** code+test (source inspection)
- **Gap/note:** Current timeouts are 5 s for node writers and 20 s for independent page writers. Unifying/configuring them is deferred API work; this chapter does not silently change the existing bounds.

At most one node-bound or independent page writer MUST hold the resource writer permit. Admission MUST be bounded and fail explicitly with `SirixUsageException` if the permit cannot be acquired. Failure during admission MUST leave the permit reusable.

What a call that waits for the permit may hold, the order of turns and the ways a wait ends are TXN-105.

### TXN-103 — Recovery before writer construction

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [AbstractResourceSession.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/node/AbstractResourceSession.java):`createPageTransaction`
- **Verified by:** [CrashRecoveryOrderingTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/CrashRecoveryOrderingTest.java):`recoveryTruncatesBeforeTheRecoveringTransactionReadsAnything`
- **Evidence class:** code+test (source inspection)
- **Gap/note:** Source/test mapping inspected; execution and full conformance remain to be established.

Required recovery MUST finish before constructing a new writer or reading resource pages through its caches. Recovery failure MUST prevent that writer from becoming observable.

### TXN-104 — Async mode admission

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [AbstractResourceSession.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/node/AbstractResourceSession.java):`beginNodeTrx`
- **Verified by:** [AsyncCommitTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/AsyncCommitTest.java); [AsyncAutoCommitTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/AsyncAutoCommitTest.java) **Planned:** AsyncAdmissionConformance: every storage/mode/timer combination, assert unchanged head and reusable permit on rejection.
- **Evidence class:** code+test (source inspection)
- **Gap/note:** Source/test mapping inspected; execution and full conformance remain to be established.

KEEP_OPEN_ASYNC_COMMIT MUST be accepted only for FILE_CHANNEL; KEEP_OPEN_ASYNC_FLUSH only for FILE_CHANNEL or MEMORY_MAPPED. Either async mode with timed auto-commit MUST fail with `IllegalArgumentException` before acquiring ownership or mutating data.

### TXN-105 — Waiting for the writer permit

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [WriteLocksRegistry.java](../bundles/sirix-core/src/main/java/io/sirix/access/WriteLocksRegistry.java):`getWriteLock`; [AbstractResourceSession.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/node/AbstractResourceSession.java):`beginNodeTrx`, `beginStorageEngineWriter`, `awaitWriterPermit`, `hasRunningNodeWriteTrx`; [AbstractNodeTrxImpl.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/node/AbstractNodeTrxImpl.java):`startTimedCommits`; [BackupSnapshot.java](../bundles/sirix-core/src/main/java/io/sirix/backup/BackupSnapshot.java):`start`
- **Verified by:** [WriterPermitOrderPropertyTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/WriterPermitOrderPropertyTest.java) (clauses 2 and 3 against a plain queue); [WriterAdmissionWaitTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/node/WriterAdmissionWaitTest.java) (clauses 1 to 5); [NodeTransactionAbortLifecycleTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/node/NodeTransactionAbortLifecycleTest.java):`queuedWriterAdmissionDoesNotHoldTheSessionMonitor` (clauses 1 and 4); [TimedWriterOpeningTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/node/TimedWriterOpeningTest.java) (clause 6)
- **Evidence class:** code+test (local execution)
- **Gap/note:** The bounds stay 5 s for node writers and 20 s for independent page writers (TXN-102). A close does not wake a waiter whose permit another session holds: the waiter learns of the close when its turn comes or its bound ends (clause 4). The hidden derived resource has one writer, its maintainer, so nobody waits for its permit.

A *waiting writer* is a call to `beginNodeTrx` or `beginStorageEngineWriter` that has passed its argument, authorization and lifecycle checks and does not yet own the resource's writer permit.

1. **What it holds.** A waiting writer MUST NOT hold the session's or the database's lifecycle monitor, the commit lock, a storage lock or any lock another call on the resource needs. While it waits, these calls MUST proceed as if it did not exist: every operation of the permit's owner, including commit, rollback, index creation, truncate and close; opening, using and closing read transactions and sessions through every handle; closing its own session; the maintenance of derived indexes; and writers of other resources. A caller that itself holds a lock when it asks for the permit keeps that lock for at most the bound of TXN-102.
2. **Order of turns.** The permit MUST pass to waiting writers in the order in which they began to wait, across all sessions and handles of the resource. A call that arrives while others wait MUST queue behind them, also when it comes from the thread that just released the permit. A writer that repeats its call after a refusal takes a new place at the end. Every writer therefore gets its turn once those ahead of it have finished or given up, provided that happens within its bound.
3. **What a wait that fails leaves behind.** A waiting writer that times out or is interrupted MUST leave no permit, no place in the queue, no transaction and no registration, and MUST NOT change the order of the others. A timeout is reported as `SirixUsageException`. An interruption is reported as `SirixThreadedException` whose cause is the `InterruptedException`. As with a method that throws `InterruptedException`, the exception is the report and the thread's interrupt status is clear afterwards, so the thread can still close its session, which refuses an interrupted thread. A backup that is interrupted while it waits for a writer MUST restore the interrupt status at its outer boundary, after its cleanup, as TXN-613 states for derived quiescence.
4. **Close while waiting.** Closing a session MUST NOT wait for its waiting writers and MUST NOT admit them afterwards. A writer waiting on a session that closes MUST fail with `IllegalStateException` when its turn comes, passing the permit on at once, or when its bound ends, whichever is first; it MUST NOT report that a transaction has to be closed.
5. **Asking is not taking.** `hasRunningNodeWriteTrx` MUST NOT take the permit. It MUST answer `false` while no writer is admitted, however many threads ask at once, and MUST NOT delay or refuse a writer.
6. **The timer starts last.** A writer that commits after a time MUST NOT make its first timed commit before `beginNodeTrx` has made and registered it: that commit replaces what the opening still works with. The time counts from there. A time above zero and below one millisecond is refused with `IllegalArgumentException`, and leaves no writer and no permit.

### TXN-201 — Snapshot reads

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [AbstractResourceSession.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/node/AbstractResourceSession.java):`beginNodeReadOnlyTrx`
- **Verified by:** [JsonConcurrentAccessTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/node/json/JsonConcurrentAccessTest.java):`testSnapshotIsolation`; [JsonConcurrentAccessTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/node/json/JsonConcurrentAccessTest.java):`testWriterModifiesReaderUnaffected`; [CrashRecoveryTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/CrashRecoveryTest.java):`concurrentReader_survivesWriterCrashAndRecovery`
- **Evidence class:** code+test (source inspection)
- **Gap/note:** Source/test mapping inspected; execution and full conformance remain to be established.

A read-only transaction MUST remain bound to its selected committed revision for its lifetime. Later commits, rollback, revert or recovery MUST NOT change its visible node values or identity. Explicit truncate MUST reject removal of a revision held by an open reader under TXN-404. General automatic pruning remains outside this P0 contract.

### TXN-202 — Private uncommitted changes

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [AbstractResourceSession.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/node/AbstractResourceSession.java):`beginNodeReadOnlyTrx`; [AbstractNodeReadOnlyTrx.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/node/AbstractNodeReadOnlyTrx.java):`bindWritePageSlot`; [AbstractNodeTrxImpl.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/node/AbstractNodeTrxImpl.java):`commitInternal`
- **Verified by:** [JsonConcurrentAccessTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/node/json/JsonConcurrentAccessTest.java):`testReadOnlyDuringWrite`; [JsonConcurrentAccessTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/node/json/JsonConcurrentAccessTest.java):`testReadBeforeCommit`; [JsonConcurrentAccessTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/node/json/JsonConcurrentAccessTest.java):`testReadAfterCommit`; [WriterReadsEveryRecordFormTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/node/WriterReadsEveryRecordFormTest.java)
- **Evidence class:** code+test (source inspection)
- **Gap/note:** Source/test mapping inspected; execution and full conformance remain to be established.

Uncommitted changes MUST be visible only through their owning writer. A new ordinary reader MUST observe the latest published committed revision, not the pending writer lineage.

The owning writer MUST read every node of its revision as it is, changed or not, in whichever form the page stores its record. A change that starts from a node, such as removing it, MUST start from these values.

### TXN-203 — Durable before visible

- **Level:** MUST
- **Status:** designed
- **Since:** 1.0
- **Code:** [AbstractNodeTrxImpl.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/node/AbstractNodeTrxImpl.java):`commitInternal`; [AbstractNodeTrxImpl.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/node/AbstractNodeTrxImpl.java):`hardenAndPublish`
- **Verified by:** [AsyncCommitTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/AsyncCommitTest.java):`asyncCommit_createsQueryableRevisions`; [AsyncCommitFrontierOrderingTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/node/AsyncCommitFrontierOrderingTest.java) **Planned:** PublicationBarrierConformance: pause before record durability, repeatedly open readers, cross the commit point, inject cleanup failure and verify exactly the old then new committed view.
- **Evidence class:** code+test (source inspection); decided target has unverified implementation gaps
- **Gap/note:** Current publication follows hardenCommit returning after cleanup; it does not isolate a successful durable-record outcome from cleanup failure.

A pending revision MUST NOT become the latest revision for unrelated readers before the revision-record commit point in TXN-302. Phase-one bytes accessible to a pipelined successor MUST NOT be exposed as committed data to unrelated readers. Once N is known committed, post-point cleanup failure MUST NOT hide or discard N.

### TXN-204 — Immutable historical content

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [VersioningType.java](../bundles/sirix-core/src/main/java/io/sirix/settings/VersioningType.java); [AbstractNodeTrxImpl.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/node/AbstractNodeTrxImpl.java):`revertTo`
- **Verified by:** [JsonRoundTripPropertyTest.java](../bundles/sirix-core/src/test/java/io/sirix/property/JsonRoundTripPropertyTest.java):`committingNewRevisionsNeverAltersEarlierRevisions`; [JsonModelBasedOracleTest.java](../bundles/sirix-core/src/test/java/io/sirix/property/JsonModelBasedOracleTest.java):`fixedSeedOperationSequenceMatchesOracle`
- **Evidence class:** code+test (source inspection)
- **Gap/note:** Source/test mapping inspected; execution and full conformance remain to be established.

Committing, rollback, revert and recovery MUST leave every retained reachable historical revision unchanged. Removal of reachability by explicit truncate or retention MUST NOT alter another revision to simulate the removed one.

### TXN-205 — A failed reader open leaves the session usable

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [AbstractResourceSession.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/node/AbstractResourceSession.java):`beginStorageEngineReader`, `openPathSummary`; [FileChannelStorage.java](../bundles/sirix-core/src/main/java/io/sirix/io/filechannel/FileChannelStorage.java):`createReader`; [MMStorage.java](../bundles/sirix-core/src/main/java/io/sirix/io/memorymapped/MMStorage.java):`createReader`
- **Verified by:** [FailedReaderOpenTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/node/FailedReaderOpenTest.java)
- **Evidence class:** code+test (CI verification pending)
- **Gap/note:** Added on 2026-12-24 with the change of QRY-801 ([write-up](../docs/postmortems/2026-12-24-failed-lookup-closes-session.md)). Partial until the tests have passed in a default CI lane. Not covered: Java closes a file channel when a thread is interrupted while it reads through it. Readers of the FILE_CHANNEL backend share at most eight channel pairs for a resource, so an interrupted read can fail the open readers that share its channel. Those readers have to be opened again; the session does not.

Opening a read-only transaction, a path summary or a storage engine reader that fails MUST release
everything the attempt acquired - the page reader with its share of the storage's channels or mappings, its
revision-epoch slot and its registrations - and MUST raise the failure of the open, with a failure
of the release attached to it. The session's number of open node transactions and of open storage
readers MUST equal the numbers before the attempt, however often it fails. The session, its other
readers and an open writer MUST stay usable.

A storage MUST NOT hand a file channel that is already closed to a new reader. After a reader failed
because its thread was interrupted, the next reader opened on the same session MUST read, whether or
not other readers are open. An open channel MUST be lent again: readers MUST NOT make the
FILE_CHANNEL backend hold more channels of a resource than the channel pairs it shares - one pair
per stripe, and at most eight - however many are open and however often they are opened.

When the MEMORY_MAPPED backend cannot map a file that has grown, the mapping it had MUST stay the
current one: readers that use it read on, the next open maps the file again, and each mapping is
released exactly once, so the session can still be closed.

### TXN-206 — A closed resource opens and creates nothing

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [FileChannelStorage.java](../bundles/sirix-core/src/main/java/io/sirix/io/filechannel/FileChannelStorage.java):`createReader`; [MMStorage.java](../bundles/sirix-core/src/main/java/io/sirix/io/memorymapped/MMStorage.java):`createReader`
- **Verified by:** [LateReaderAfterRemovalTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/node/LateReaderAfterRemovalTest.java)
- **Evidence class:** code+test (CI verification pending)
- **Gap/note:** Added on 2026-12-29 ([write-up](../docs/postmortems/2026-12-29-late-reader-recreates-removed-database.md)). Partial until the tests have passed in a default CI lane. Writers are opened under the session's own monitor, which close holds.

A query may read ahead on threads that nobody waits for, so a thread can ask a resource for a
reader after the resource was closed. Once the storage of a persistent resource is closed, opening a
reader on it MUST fail and MUST NOT open a channel, map a file, or create a file or a directory. A reader that
was opened before the close stays covered by TXN-205. A close that has returned therefore
guarantees that no later open puts back anything a removal of the resource or of its database
deletes. The name of a removed database or resource MUST be free for a new one when the removal
returns, whatever reads were running before it.

### TXN-301 — Revision allocation

- **Level:** MUST
- **Status:** designed
- **Since:** 1.0
- **Code:** [NodeTrx.java](../bundles/sirix-core/src/main/java/io/sirix/api/NodeTrx.java):`commit`; [UberPage.java](../bundles/sirix-core/src/main/java/io/sirix/page/UberPage.java):`getRevisionNumber`; [AbstractNodeTrxImpl.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/node/AbstractNodeTrxImpl.java):`commitInternal`
- **Verified by:** [CommitSafetyTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/node/CommitSafetyTest.java):`failedCommitKeepsTransactionUsableAndGuardsClose`; [MultipleCommitTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/node/xml/MultipleCommitTest.java) **Planned:** RevisionOutcomeAllocationConformance: empty commits, known pre-point failure plus rollback/retry, known durable cleanup failure and unknown outcome resolved both present and absent; assert revision numbers and no duplicate retry.
- **Evidence class:** code+test (source inspection); decided target has unverified implementation gaps
- **Gap/note:** Maintainer decision 17 November 2026 replaces the prior durable-failure exception design. Current success/exception paths do not consistently distinguish the three outcomes.

Bootstrap MUST be revision 0. A successful commit, including an empty commit, MUST append the next revision number N. A failure known to precede the commit point MUST mean nothing committed and MUST NOT consume a committed revision number; rollback/retry remains available. A known durable N follows TXN-307 and MUST NOT be retried as failed. An unknown outcome follows TXN-705: writes stop until reopen/recovery determines whether N exists completely or not at all.

### TXN-302 — Revision-record commit point and acknowledgement

- **Level:** MUST
- **Status:** designed
- **Since:** 1.0
- **Code:** [NodeStorageEngineWriter.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/page/NodeStorageEngineWriter.java):`hardenCommit`; [FileChannelWriter.java](../bundles/sirix-core/src/main/java/io/sirix/io/filechannel/FileChannelWriter.java):`writeUberPageReference`
- **Verified by:** [PowerLossSimulationTest.java](../bundles/sirix-core/src/test/java/io/sirix/crash/PowerLossSimulationTest.java):`anyPowerLossInstantPreservesAcknowledgedCommits`; [CrashRecoveryInjectionTest.java](../bundles/sirix-core/src/test/java/io/sirix/crash/CrashRecoveryInjectionTest.java):`killedWriterNeverCorruptsAcknowledgedData` and [DerivedIndexCrashRecoveryTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/aggregate/DerivedIndexCrashRecoveryTest.java):`restartsAtDurableDerivedFrontier` **Planned:** CommitPointOutcomeConformance: inject before/at/after revision-record durability with independent crash storage; verify complete N after every success, no N for known pre-point failure, and both atomic recovery outcomes for uncertainty. Include synchronous/asynchronous and all persistent profiles.
- **Evidence class:** code+test (source inspection); decided target has unverified implementation gaps
- **Gap/note:** Current hardenCommit treats writeUberPageReference return as acknowledgement; directory records can be written earlier and lazy profiles use a tail log. The durable revision-record publication protocol must be reconciled with data/index/beacon ordering before implementation can claim this contract. The [durability workflow](../.github/workflows/durability.yml) exercises the existing crash scenarios. It does not establish full protocol conformance.

For persistent backends, the commit point MUST be when the new revision record is durable and establishes the complete revision N. Its referenced pages and required index metadata MUST already be durable. Normal return from explicit commit MUST report committed revision N; known post-point cleanup failures MUST NOT change that success (TXN-307). Failure known to be before this point MUST report the ordinary failure with nothing committed; uncertainty during durability establishment MUST follow TXN-705. Background async scheduling is not an acknowledgement. With a filesystem/device honoring force and DSYNC, later crashes MUST preserve N unless explicitly removed by later truncate/retention. IN_MEMORY remains exempt from persistence durability.

The release workflow MUST run the power-loss, process-kill and derived-index recovery harnesses on the release commit with `sirix.crash.run=true` before publication. A missing, empty, skipped or failing harness MUST block release. The same check MUST run weekly and be available on demand. These checks cover TXN-302 and TXN-303 within the scenarios exercised.

### TXN-303 — Atomic unacknowledged outcome

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [FileChannelWriter.java](../bundles/sirix-core/src/main/java/io/sirix/io/filechannel/FileChannelWriter.java):`writeUberPageReference`; [AbstractReader.java](../bundles/sirix-core/src/main/java/io/sirix/io/AbstractReader.java):`readUberPageReference`
- **Verified by:** [PowerLossSimulationTest.java](../bundles/sirix-core/src/test/java/io/sirix/crash/PowerLossSimulationTest.java):`anyPowerLossInstantPreservesAcknowledgedCommits` and [CrashRecoveryInjectionTest.java](../bundles/sirix-core/src/test/java/io/sirix/crash/CrashRecoveryInjectionTest.java):`killedWriterNeverCorruptsAcknowledgedData`
- **Evidence class:** code+test (source inspection)
- **Gap/note:** The process-kill harness traverses every visible revision after restart, including unacknowledged revisions. These scenarios cover a subset of the persistent profiles.

After a crash during an unacknowledged persistent commit, the candidate revision MUST be wholly absent or wholly readable with the intended content; no partial revision may become visible. A lost response MUST NOT be interpreted as proof that no revision committed.

### TXN-304 — Write-ahead protocol

- **Level:** MUST
- **Status:** designed
- **Since:** 1.0
- **Code:** [NodeStorageEngineWriter.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/page/NodeStorageEngineWriter.java):`commitWritePages`; [NodeStorageEngineWriter.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/page/NodeStorageEngineWriter.java):`hardenCommit`; [FileChannelWriter.java](../bundles/sirix-core/src/main/java/io/sirix/io/filechannel/FileChannelWriter.java):`writeUberPageReference`
- **Verified by:** [PowerLossSimulationTest.java](../bundles/sirix-core/src/test/java/io/sirix/crash/PowerLossSimulationTest.java)
- **Evidence class:** code+test (source inspection); decided target has unverified implementation gaps
- **Gap/note:** The current writer stages directory records before the beacon-owned data barrier. Exact record/tail-log/beacon publication mechanics need revision to implement the decided commit point; early record bytes alone do not establish a complete durable revision. Marker-directory-loss crash coverage is also incomplete.

A persistent commit MUST establish recovery responsibility before append and make revision pages plus required changed index metadata durable before publishing the new durable revision record that commits N. Beacon maintenance MUST preserve that committed outcome; SECONDARY MUST precede PRIMARY where the dual-beacon protocol is used. No committed record or durable beacon may reference unforced page data. A failed durability force MUST NOT be retried to turn an unknown result into apparent success (TXN-705).

### TXN-305 — Known pre-commit-point failure

- **Level:** MUST
- **Status:** designed
- **Since:** 1.0
- **Code:** [AbstractNodeTrxImpl.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/node/AbstractNodeTrxImpl.java):`commitInternal`; [AbstractNodeTrxImpl.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/node/AbstractNodeTrxImpl.java):`markRollbackOnly`; [NodeStorageEngineWriter.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/page/NodeStorageEngineWriter.java):`prepareAndNoteKeyValuePage`
- **Verified by:** [CommitSafetyTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/node/CommitSafetyTest.java):`failedCommitKeepsTransactionUsableAndGuardsClose`; [AsyncFlushFailurePathTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/page/AsyncFlushFailurePathTest.java); [FailedPageWriteRetryTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/node/FailedPageWriteRetryTest.java): each page write of a commit fails in turn, before and after it reached the storage, and the same transaction goes on after a rollback, or repeats the commit without one, and keeps no page frame. **Planned:** KnownPrePointFailureConformance: pre-hook, serialization and known-not-durable publication failures, retained edits, rollback then retry, and an uncertainty control that must instead stop resource writes.
- **Evidence class:** code+test (source inspection); decided target has unverified implementation gaps
- **Gap/note:** Existing pre-hook retry tests cover part of this contract. The broad commitInternal catch no longer restores RUNNING for a known-durable cleanup failure (TXN-307 owns that case), and a failure inside hardening, or a failed durability barrier in any phase, is no longer this case: TXN-705 claims it, and the writer is then terminal instead of RUNNING. For checked storage-write failures before hardening, rollback and retry through the same writer are covered by [TXN-706](#txn-706--a-failing-disk-costs-no-committed-revision). The remaining reuse gap is proceeding without rollback: the writer reports RUNNING after a late pre-point storage failure without establishing that its retired epoch is safe to reuse. Immediate mutation should be refused until rollback reconstructs the writer.

A failure known to precede the commit point MUST mean nothing committed and MUST throw its ordinary failure; the transaction MUST support rollback and retry. Recoverable pre-hook/serialization failures MUST retain modifications and a usable writer; dirty close remains refused. If a partially applied mutation requires rollback first, the API MUST preserve that rollback path rather than permit unsafe immediate reuse. A commit repeated after such a failure MUST store the same changes as the first attempt would have, and no attempt may leave a page frame that nobody returns. A durability error whose outcome is uncertain MUST NOT be classified as this recoverable case; TXN-705 applies.

### TXN-306 — Index catalogue ordering

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [NodeStorageEngineWriter.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/page/NodeStorageEngineWriter.java):`serializeIndexDefinitions`; [AbstractResourceSession.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/node/AbstractResourceSession.java):`initializeIndexController`; [AbstractResourceSession.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/node/AbstractResourceSession.java):`invalidateIndexCataloguesAfter`
- **Verified by:** [WriterCatalogueRecoveryTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/page/WriterCatalogueRecoveryTest.java); [IndexCatalogueUnchangedCommitTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/page/IndexCatalogueUnchangedCommitTest.java)
- **Evidence class:** code+test (source inspection)
- **Gap/note:** Current catalogue ordering is before the beacon write. Reconciliation with the decided durable-record point is part of TXN-304; earlier directory writes cannot be mistaken for the new commit point. Its contents are forced and, since TXN-616, its name in `indexes/` too, before the beacon ([DirectoryEntryDurabilityTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/DirectoryEntryDurabilityTest.java):`catalogueOfACommittedRevisionSurvivesACrash`).

Changed index catalogue `{N}.xml` MUST be durable before N reaches the revision-record commit point, not merely before success is returned. Reading revision r MUST use the most recent catalogue at or below r; an explicitly empty catalogue MUST override older definitions. Recovery MUST invalidate catalogues beyond the resolved durable frontier.

### TXN-307 — Known durable commit survives cleanup failure

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [AbstractNodeTrxImpl.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/node/AbstractNodeTrxImpl.java):`commitInternal`; [AbstractNodeTrxImpl.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/node/AbstractNodeTrxImpl.java):`hardenAndPublish`, `awaitPendingAsyncCommit`, `assertNotTerminal`, `completeCommitAfterPostDurableCleanupFailure`; [NodeStorageEngineWriter.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/page/NodeStorageEngineWriter.java):`hardenCommit`; [NodeStorageEngineWriter.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/page/NodeStorageEngineWriter.java):`recordPostDurableCleanupFailure`; [CommittedWriter.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/node/CommittedWriter.java) for a call that commits and closes
- **Verified by:** [CommittedWriterTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/node/CommittedWriterTest.java), [JsonNewVersionFailureTest.java](../bundles/sirix-core/src/test/java/io/sirix/service/json/JsonNewVersionFailureTest.java), [ImportCommitFailureTest.java](../bundles/sirix-core/src/test/java/io/sirix/diff/importing/ImportCommitFailureTest.java), [ImportCloseFailureTest.java](../bundles/sirix-query/src/test/java/io/sirix/query/function/ImportCloseFailureTest.java), [CloseFailureRestTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/crud/CloseFailureRestTest.kt) and [CloseFailureToolTest.java](../bundles/sirix-mcp/src/test/java/io/sirix/mcp/CloseFailureToolTest.java) (the close after a commit, through each interface); [PostDurableCleanupFailureTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/node/PostDurableCleanupFailureTest.java), including `postBeaconReportingFailurePreservesDurableSuccess` and `predecessorAcknowledgementFailureRejectsTheWaitingOperation`; [PostDurableStorageCleanupTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/page/PostDurableStorageCleanupTest.java); [NodeTransactionAbortLifecycleTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/node/NodeTransactionAbortLifecycleTest.java):`failedMarkerDeletionPreservesPublishedRevisionAndBlocksFalseCleanAdmission`, `pendingRootCleanupRetainsFirstFailure`; [FaultInjectingWriterTest.java](../bundles/sirix-core/src/test/java/io/sirix/io/fault/FaultInjectingWriterTest.java) **Planned:** PostDurableCleanupConformance: inject each intent-log clear, marker deletion, guard cleanup and rebind failure after proven record durability; assert normal result N, logged cause, immediate repair flag, closed writer, preserved N and repair on reopen; combine cleanup failures without masking success.
- **Evidence class:** code+test (source inspection and focused execution: 42 durability cases plus 147 abort-lifecycle cases; async ordering and sidecar controls passed in the preceding review round)
- **Gap/note:** This maintainer decision supersedes the earlier distinct post-durability exception. Both commit orchestration paths preserve known durability across publication, sidecar publication, successor rebinding and retirement. A separate irreversible terminal condition rejects mutation, commit, rollback, revert and history maintenance, including after automatic rotation and predecessor waits. Storage cleanup failures run independent cleanup steps and retain the first cause by reference, without exception wrapping or suppressed-exception allocation. Post-beacon debug/error reporting is guarded; repair is attempted before error logging, and secondary diagnostic failures are best-effort. Known durable failures flag repair and attempt logging even when reporting itself fails. Async orchestration consumes recorded post-durable causes directly, including original checked marker errors, instead of rethrowing them through an unchecked-failure catch. A pipelined successor may already hold speculative edits when its predecessor fails cleanup; its close follows [TXN-706 clause 3](#txn-706--a-failing-disk-costs-no-committed-revision). `PostDurableCleanupFailureTest` maps lifecycle admission, all three rotation accounting paths, synchronous predecessor close/successor open, inline hardening after successor/submission failure, async publication/pending-root cleanup/retirement/catalogue acknowledgement/sidecar publication, and ordinary successful continuation. `postBeaconReportingFailurePreservesDurableSuccess` additionally injects runtime and out-of-memory failures in cleanup-error reporting, marker-deletion reporting and phase-two debug reporting in both commit modes; all 12 additional cases passed focused execution. Direct storage hardening now has ownership checks for captured heap records, durable cursor pages, cursor guards and intent-log entries, including an intent-log page-close error and combined spill/marker failures; cold reopen verifies revision N independently of node orchestration. Remaining planned fault injection includes failures originating inside private snapshot, read-page and guard cleanup. `AFTER_UBER_PAGE_REFERENCE_WRITE` remains TXN-705 uncertainty, not a post-durable injection. Current Java commit signatures return a writer; a revision-N success receipt and the durable-record protocol remain unfinished.

After the commit point is known crossed, commit() MUST return revision N normally. Intent-log clear, marker deletion, rebind and other post-durable cleanup failures MUST NOT be reported as commit failures. They MUST be logged, the resource MUST immediately be flagged for repair to run immediately or on next open, and the affected writer MUST be closed cleanly. It MUST never return to RUNNING with dirty work. Cleanup MUST preserve the committed N and unresolved repair responsibility; it MUST NOT convert a known success into CommitOutcomeUnknownException. Safe worker ownership fences still apply during close.

The close of a writer whose last commit returned is a cleanup step too. `close()` itself reports its
failure ([TXN-706](#txn-706--a-failing-disk-costs-no-committed-revision), step 12), because the program
that calls it knows that its commit returned. A call that commits and closes for its caller MUST NOT
pass that failure on, because the caller would store the same content a second time. It MUST log the
failure with the number of the stored revision, MUST leave the resource flagged for repair and no write
transaction open, and MUST answer as after any other success, with N where its answer names a revision.
This holds for the imports ([JAPI-118](JAPI-java-api.md#japi-118--a-new-version-in-one-call),
[JAPI-310](JAPI-java-api.md#japi-310--an-import-ends-and-holds-exactly-the-imported-document)), for the
REST requests that insert into, replace, delete from or revert an existing resource, and for the write
tools of the MCP server. A close that is refused and leaves the writer open, for example because changes
are pending, is no cleanup and MUST be reported. A creation that removes what it wrote when it fails MAY
report the failure, because then nothing is stored.

### TXN-308 — Atomic operation guard

- **Level:** MUST
- **Status:** gap
- **Since:** 1.0
- **Code:** [AbstractNodeTrxImpl.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/node/AbstractNodeTrxImpl.java):`commitInternal`; [AbstractNodeTrxImpl.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/node/AbstractNodeTrxImpl.java):`assertNotRollbackOnly`
- **Verified by:** [AbstractNodeTrxImplTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/node/AbstractNodeTrxImplTest.java):`onlyARollbackLetsAWriterWorkAfterAFailedRemoval` for "A rollback-only writer MUST refuse mutation/commit until successful rollback reconstructs a safe lineage": after a removal that failed half-way a revert returns, a mutation and a commit are refused, and only the rollback lets the writer work again; [XmlImportFailureRollbackTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/node/XmlImportFailureRollbackTest.java):`anImportThatFailsPartWayCommitsNothing` carries the same sentence for an XML subtree import that fails part-way, where the commit and a further mutation are refused and the rollback leaves the writer able to insert and to import again; the single insert it makes before that import is what shows the failed import left no bulk mode behind, since an import switches that mode on itself; [MutationAdmissionTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/node/MutationAdmissionTest.java): every mutating call of both writers is refused by a rollback-only writer and changes nothing **Planned:** AtomicCommitGuardConformance: attempt sync/async commits inside nested scopes, inject post-publication failure, assert rejection then successful rollback recovery.
- **Evidence class:** code+test for the rollback-only sentence; code-only (implementation inspected) for the atomic-scope sentence
- **Gap/note:** Source/test mapping inspected; execution and full conformance remain to be established.

Commit inside an atomic publication scope MUST fail with `SirixUsageException`. A rollback-only writer MUST refuse mutation/commit until successful rollback reconstructs a safe lineage.

### TXN-309 — Compound mutation boundary

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [AbstractNodeTrxImpl.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/node/AbstractNodeTrxImpl.java):`beginCompoundOperation`; [JsonNodeTrxImpl.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/node/json/JsonNodeTrxImpl.java):`replaceObjectRecordValue`; [XmlNodeTrxImpl.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/node/xml/XmlNodeTrxImpl.java):`mergeAdjacentTexts`; [JsonNodeTrxImpl.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/node/json/JsonNodeTrxImpl.java):`runBulkLoad`; [AbstractNodeTrxImpl.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/node/AbstractNodeTrxImpl.java):`isLoadStepDue`
- **Verified by:** [ParallelBulkImportAutoCommitTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/node/json/ParallelBulkImportAutoCommitTest.java); [CommitSafetyTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/node/CommitSafetyTest.java):`autoCommitDoesNotSplitJsonReplaceObjectRecordValue`; [CommitSafetyTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/node/CommitSafetyTest.java):`autoCommitDoesNotSplitXmlMoveSubtree`; [XmlAutoCommitMoveAndImportTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/node/xml/XmlAutoCommitMoveAndImportTest.java):`removalThatMergesTextsAcrossAnAutoCommit`; [BulkLoadMemoryBoundTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/page/BulkLoadMemoryBoundTest.java); [BulkLoadCrashTest.java](../bundles/sirix-core/src/test/java/io/sirix/crash/BulkLoadCrashTest.java); [IndexCreationMemoryBoundTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/node/IndexCreationMemoryBoundTest.java):`theIndexesOfABulkLoadHoldABoundedNumberOfLeaves`; the boundary itself, where the next accepted call publishes the pending mutation: [HalfSurrogatePairTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/node/json/HalfSurrogatePairTest.java):`anAcceptedTextPublishesThePendingMutation`, `aReplacementOfTheSameKindPublishesThePendingMutation`; [XmlImportExactnessTest.java](../bundles/sirix-core/src/test/java/io/sirix/service/xml/shredder/XmlImportExactnessTest.java):`anAcceptedNamespacePublishesThePendingMutation`; [MutationAdmissionTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/node/MutationAdmissionTest.java); [XmlImportPositionTest.java](../bundles/sirix-core/src/test/java/io/sirix/service/xml/shredder/XmlImportPositionTest.java)
- **Evidence class:** code+test (source inspection)
- **Gap/note:** Source/test mapping inspected; execution and full conformance remain to be established.

Count-based auto-commit MUST NOT split a compound node move or replacement, or a removal that merges the two texts around the removed node, into committed intermediate trees. It MUST defer publication until a complete top-level mutation boundary.

A bulk load (`BulkJsonTreeAssembler`, `ParallelBulkJsonImporter`) is one mutation: what it has written is
no document until it returns. Neither the node count nor the timer of its transaction may commit in between, in
any `AfterCommitState`; the caller's commit publishes the whole load. A load that is refused before it
writes MUST leave the transaction usable. A load that fails later MUST leave the transaction
rollback-only (TXN-308), as a failed subtree insertion does.

The memory of a load MUST NOT grow with its size, in every `AfterCommitState` and with every automatic
commit, on `FILE_CHANNEL` and `MEMORY_MAPPED`: its pages go to the disk in storage epochs, which publish nothing. For the leaves
of the indexes that it builds, TXN-711 holds in every `AfterCommitState`. `KEEP_OPEN_ASYNC_COMMIT`
bounds its memory by revisions outside such a mutation and by these epochs inside. A process that ends in the middle of a load leaves the
last committed revision; nothing of the load is visible, and the load starts again from its beginning.
The written pages still take their place on the disk: those in the data file (`KEEP_OPEN_ASYNC_FLUSH`,
`KEEP_OPEN_ASYNC_COMMIT`) until later commits write over them (TXN-702), those in `sirix.spill`
(`KEEP_OPEN`) until the next transaction that spills empties the file. They MUST NOT add to the
size of a later load.

*What this takes from an automatic commit.* A transaction with a node count or a timer publishes a
revision when the count is reached or the time is over, but not before the mutation in progress has ended. Until
2026-12-31 this text did not name bulk loads, so the promise "one durable revision for each count, a crash loses at
most one" could be read to hold inside them. It never did: the first such commit ended both loaders
with an internal error or, by the timer, failed itself, and the revision it had published showed an
empty document, because a container gets the links to its children when it is closed. A program that
wants durable parts of its input loads each part as a mutation of its own, with `insertSubtreeAs…`,
whose automatic commits are unchanged.

### TXN-310 — Strictly increasing commit timestamps

- **Level:** MUST
- **Status:** designed
- **Since:** 1.0
- **Code:** [PageKind.java](../bundles/sirix-core/src/main/java/io/sirix/page/PageKind.java); [RevisionRootPage.java](../bundles/sirix-core/src/main/java/io/sirix/page/RevisionRootPage.java):`setCommitTimestamp`; [NodeStorageEngineWriter.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/page/NodeStorageEngineWriter.java):`assignCommitMetadata`; [AbstractNodeTrxImpl.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/node/AbstractNodeTrxImpl.java):`commitInternal`
- **Verified by:** [CommitTimestampPrecisionConformanceTest.java](../bundles/sirix-core/src/test/java/io/sirix/io/CommitTimestampPrecisionConformanceTest.java):`aTieAndABackwardsClockStepAreAdjustedToOneMicrosecondAfterThePredecessor`, `revertUsesTheLatestCommittedTimestamp` (JSON/XML, both persistent backends, warm and cold), `wallClockCommitsStrictlyIncreaseAndKeepMicrosecondPrecision`, `retryUsesItsTimestampAfterSyncOrAsyncPhaseOneFailure`, `retryAfterAutomaticAsyncPhaseOneFailureUsesExplicitTimestamp`; [CommitTimestampLateFailureTest.java](../bundles/sirix-core/src/test/java/io/sirix/io/CommitTimestampLateFailureTest.java) (post-root final-flush failures, warm index, history and lookup before cold reopen, both persistent backends and synchronous/asynchronous phase one); [RevisionIndexIntegrationTest.java](../bundles/sirix-core/src/test/java/io/sirix/io/RevisionIndexIntegrationTest.java); [AsyncCommitTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/AsyncCommitTest.java) **Planned:** StrictCommitTimestampConformance: controlled repeating/regressing live clocks and max(previous+1us,clock) oracle; import equal/decreasing/increasing source sequences with conditional adjustment oracle; original metadata queryability, preserved order, first and unchanged timestamps, live commit after import, sync/async and JSON/XML reopen/recovery without wall-clock timing assertions.
- **Evidence class:** code+test (source inspection); decided target has unverified implementation gaps
- **Gap/note:** Live commits now assign `max(supplied or wall clock, predecessor + 1 microsecond)` once per commit attempt in `RevisionRootPage.assignCommitTimestampMicros`, with the predecessor seeded from the last committed revision of the timeline rather than from the revision a reverting writer represents, and the microsecond unit of VER-201 makes that increment representable. Historical-import evidence and remaining gaps are owned by [FMT-402](FMT-disk-format.md#fmt-402--history-preserving-export-and-import). Maintainer decisions 002 and 010 define the separate live-clock and historical-import assignments under the same strict-order invariant.

A failed attempt before publication MUST NOT become a timestamp predecessor: a retry MUST recompute its effective timestamp from the retry input (or current wall clock) and the original committed predecessor. Repeated serialization within one attempt MUST preserve identical timestamp bytes. Before retrying logical revision R, the in-memory revision index MUST discard abandoned entries at or above R while retaining the original predecessor prefix. The retry MUST write its reassigned timestamp into a new root image even if the failed attempt completed the prior root reference. A successful retry MUST occupy exactly slot R: warm history and exact timestamp lookup MUST expose the retry timestamp without an abandoned timestamp or a revision number above the published head, including failure after the root write in the final phase-one flush on either persistent backend.

For each new live commit on a resource timeline, its commit timestamp MUST equal `max(candidate, previous commit timestamp + 1 microsecond)`, where candidate is the wall clock unless the caller supplies an enabled custom timestamp. A custom timestamp in the future MUST be rejected before adjustment; accepted inputs follow VER-201's conversion rules. Commit timestamps MUST strictly increase even when the wall clock repeats or moves backwards. This applies to explicit, automatic and asynchronous commits, empty commits and commits after revert or reopen. History import instead MUST process source revisions in order: preserve the first source timestamp; preserve a later source timestamp if it is greater than the preceding effective timestamp; otherwise assign the preceding effective timestamp plus 1 microsecond and retain the original as queryable metadata (FMT-402). Import MUST adjust only where needed and MUST NOT replace historical timestamps with import-time wall-clock values. Subsequent live commits MUST use the final effective imported timestamp as their predecessor. The predecessor MUST come from the same resource timeline, not an unrelated resource or a historical state restored by revert. Effective timestamps MUST be stored in the epoch-microsecond unit of VER-201, so the one-microsecond increment is exactly representable and MUST NOT be rounded to a coarser unit; they MUST survive persistence/recovery at that precision, so time lookup selects exactly one revision.

### TXN-311 — Conditional write preconditions

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [NodeTrx.java](../bundles/sirix-core/src/main/java/io/sirix/api/NodeTrx.java):`checkPrecondition`; [WritePrecondition.java](../bundles/sirix-core/src/main/java/io/sirix/api/WritePrecondition.java); [SirixPreconditionFailedException.java](../bundles/sirix-core/src/main/java/io/sirix/exception/SirixPreconditionFailedException.java); [AbstractNodeTrxImpl.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/node/AbstractNodeTrxImpl.java):`checkPrecondition`, `subtreeFailure`, `insertionPointFailure`, `resourceFailure`; [XmlNodeTrxImpl.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/node/xml/XmlNodeTrxImpl.java):`ownedRecordsChangedSince`; [NodeDelegate.java](../bundles/sirix-core/src/main/java/io/sirix/node/delegates/NodeDelegate.java):`getLastModifiedRevisionNumber`
- **Verified by:** [JsonConditionalWriteConformanceTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/node/json/JsonConditionalWriteConformanceTest.java) (every target kind against touching and non-touching foreign commits, a reorder and a move, a deleted target, both ends of a container, empty containers, moved and absent insertion context, document-root targets, an empty foreign commit, a mismatched incarnation id, a truncate, a token above the head and below the last revert, a rejected check followed by a successful retry, each under ROLLING and NONE with the same verdict); [XmlConditionalWriteConformanceTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/node/xml/XmlConditionalWriteConformanceTest.java) (attribute and namespace membership, retained attribute edits, a same-depth move, insertion-context membership, a guarded replace); [ConditionalWritePropertyTest.java](../bundles/sirix-core/src/test/java/io/sirix/property/ConditionalWritePropertyTest.java) (random edit scripts: an accepted subtree serializes identically at the token revision and at the head, every verdict is the same with and without hashes, the resource target is accepted exactly at the head); [ConditionalWritePreconditionBudgetTest.java](../bundles/sirix-core/src/test/java/io/sirix/budget/ConditionalWritePreconditionBudgetTest.java) (record-visit bounds for a scalar target, the insertion points, the resource target and a 300-record subtree in a 1,000-sibling, 32-revision resource, CONV-301) **Planned:** ConditionalWritePreconditionConformance remainder: a node inserted after a revert, which gets a new key and never a reused one (VER-104), a token from before a resource replacement, a database recreation and a backup restore with coincident revision numbers, and a pruned token revision.
- **Evidence class:** code+test (source inspection)
- **Gap/note:** Implemented on the write transaction and evaluated from the head alone, with no dependency on node hashes. Three decisions are deliberately conservative: the document root keeps no last-modified stamp, so a document-root subtree and an insertion into an empty document are decided as the resource-level case; the writer's own uncommitted changes and an uncommitted revert count as changes; and XML, which has no last-child insertion, refuses a last-child insertion point as unsupported instead of walking the children. A fresh writer checking a token of the head revision accepts an existing target without walking it. The cases listed as planned are not yet covered. The predicate depends on VER-206 stamping and on the [FMT-209 metadata](FMT-disk-format.md#fmt-209--conditional-write-resource-metadata); that requirement owns the metadata implementation evidence and remaining gaps.

A write transaction MUST offer a conditional check that takes a token and a target and fails the write when the target changed since the token. The token MUST consist of the resource's incarnation id and a revision number `R` in the history identified by that id, on every resource; it MUST NOT carry a node hash, and a stored node hash MUST NOT decide any precondition, for the reason given in the rationale below. The check MUST be evaluated by the single admitted writer (TXN-102) against the head revision its pending revision is based on, after writer admission and before the mutation it guards; because one writer exists per resource, no concurrent commit can intervene between the check and the guarded mutation, so there is no time-of-check/time-of-use window. A failed check MUST leave the transaction, the resource, its metadata and its visible history unchanged, MUST NOT consume a revision number, and MUST report the resource's current incarnation id and head revision so the caller can re-read and retry. The conflict predicates in the table below are incorporated into this requirement. The following gates MUST precede them for every target kind: the check MUST fail when the token's incarnation id differs from the resource's current incarnation id (FMT-209), which is how truncate, resource replacement and backup restore invalidate tokens issued against the history they ended, subject to the 2^-64 reproduction bound of FMT-209, and it MUST fail when `R` is greater than the head revision of that history. It MUST also fail, for every target kind, when `R` is less than the resource's last-revert revision (FMT-209), because a revert republishes older records with their older stamps, so a record that the revert changed back can carry a stamp that is not greater than `R`. The revert does not restore the older node-key frontier (VER-104): a node key allocated after it never denotes a node of an earlier revision. The predicates MUST be identical on resources with and without node hashing; derived hash, descendant-count and child-count updates alone MUST NOT affect stamps (VER-206). The check MUST NOT require revision `R` itself to be readable: a pruned token revision (VER-303) MUST still be evaluable, failing only where the predicates say so. The check MUST be sound — it MUST NOT accept a write whose target changed since the token — and MAY be conservative where it cannot distinguish a change from a non-change, provided each conservative case is documented. Its work MUST be bounded by the target: at most the records of the target subtree in the head revision plus a constant, O(1) records for a record-sized target and for an insertion point, with no scan proportional to resource size, revision count or the distance between `R` and the head; that bound is an official work budget under CONV-301. An implementation MAY use any cheaper equivalent evidence that yields the identical verdict.

### TXN-313 — A commit stores no HOT page that did not change

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [AbstractHOTIndexWriter.java](../bundles/sirix-core/src/main/java/io/sirix/index/hot/AbstractHOTIndexWriter.java); [HOTIncrementalInsert.java](../bundles/sirix-core/src/main/java/io/sirix/index/hot/HOTIncrementalInsert.java):`splitOffNewKey`; [HOTIndexWriter.java](../bundles/sirix-core/src/main/java/io/sirix/index/hot/HOTIndexWriter.java); [ProjectionIndexHOTStorage.java](../bundles/sirix-core/src/main/java/io/sirix/index/projection/ProjectionIndexHOTStorage.java); [HOTLeafPage.java](../bundles/sirix-core/src/main/java/io/sirix/index/hot/page/HOTLeafPage.java); [PageKind.java](../bundles/sirix-core/src/main/java/io/sirix/page/PageKind.java):`serializeHOTLeaf`; [VersioningType.java](../bundles/sirix-core/src/main/java/io/sirix/settings/VersioningType.java):`combineHOTLeafPagesForModification`
- **Verified by:** [HOTUnchangedPageCommitTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/hot/HOTUnchangedPageCommitTest.java) (every index kind and versioning type: small commits and one large commit store exactly the changed pages); [HOTCarryForwardAllocationBudgetTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/hot/page/HOTCarryForwardAllocationBudgetTest.java) (the same walk allocates one key, however many entries); [HOTAscendingSearchPropertyTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/hot/page/HOTAscendingSearchPropertyTest.java) (which entries of the oldest fragment are carried forward, against a plain model); [HOTUnchangedPageEdgeCaseTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/hot/HOTUnchangedPageEdgeCaseTest.java) (restore windows 1, 2, 3 and 8, a passed leaf's chain, passing and changing in either order, operations without effect, rollback, revert, truncation, a crash before publication, automatic commits, structure changes and consolidation under eviction; every stored form of a posting, a full leaf beside the next key, splits through a full root, postings on a page of their own, a leaf evicted while it is copied, a copy that fails; no page read twice, no stored node written to, no frame or guard left behind); [HOTUnchangedPagePropertyTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/hot/HOTUnchangedPagePropertyTest.java) (random operations against a model; the stored pages equal the changed pages, computed without the writer); [HOTStoredLeafReuseTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/hot/HOTStoredLeafReuseTest.java) (a split and a rebuilt frontier keep the stored leaves they contain whole; the leaf that holds the added key stays the rebuilt one; retiring an unpublished rebuild leaves the stored leaves open); [HOTStoredNodeSpliceTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/hot/HOTStoredNodeSpliceTest.java) (a key spliced between stored nodes, a split at a bit of a stored node: the new nodes are built from copies, a node on one side of the key is kept); [HOTLeafPostingUnionTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/hot/page/HOTLeafPostingUnionTest.java) (whether a posting already holds a node key, in every stored form); [HOTTraversalResolutionTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/hot/HOTTraversalResolutionTest.java) (a leaf in the slot of a merged-away one is stored whole for every versioning type, eviction between the writer's check and the log, a log that refuses the leaf); [HotWriterLeafRetentionAllocationBudgetTest.java](../bundles/sirix-core/src/test/java/io/sirix/budget/HotWriterLeafRetentionAllocationBudgetTest.java) (a put that changes nothing allocates the same on a stored and on a logged leaf; for an opaque value it stays under one smallest object per put on a stored leaf, against a put of a key that leaf does not hold, which must copy it); [HOTLeafUnchangedImageTest.java](../bundles/sirix-core/src/test/java/io/sirix/page/HOTLeafUnchangedImageTest.java) (the check, with assertions on: which leaves without a changed entry may be stored, and that nothing is written before the serializer stops); [HOTLeafUnchangedImageWithoutAssertionsTest.java](../bundles/sirix-core/src/test/java/io/sirix/page/HOTLeafUnchangedImageWithoutAssertionsTest.java) (with the assertion off, in a child JVM: the copy is stored as an image of all its entries, and every entry of a chain of four revisions reads back under all four versioning types); [HOTLeafValueEqualsTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/hot/page/HOTLeafValueEqualsTest.java) (whether an opaque value is the stored one, over every stride and tail position); [HOTStoredRouteWorkTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/hot/HOTStoredRouteWorkTest.java) (the first put into a stored leaf: the merged posting list is written once, no other child of a copied node is asked for its page, and the leaf is searched once, for a stored leaf and for one the transaction owns); [HOTLeafKnownPositionTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/hot/page/HOTLeafKnownPositionTest.java) (a change at the place the decision found is the change of a leaf that searches; with assertions on, any other place is refused)
- **Evidence class:** code+test (focused execution of the mapped tests; not yet passed in a default CI lane for this baseline)
- **Gap/note:** The tests evict on the writing thread; a second thread that evicts while the writer decides is part of the case FMT-304 still plans. One operation stores more than a comparison of contents would: a projection value kept on a segment page counts as replaced when it is put again with equal bytes, because finding out would cost a page read. The page that holds an index's root reference, one level below the revision root, is no page of the trie and is outside this requirement.

A commit MUST NOT store a page of a HOT index that the transaction did not change. The new revision MUST name the stored page by the reference it had: the same key, the same checksum and the same fragment chain. The rule holds for the leaf pages and the indirect pages of every index kept in a HOT trie (path, name, CAS, valid time, projection, temporal aggregate, change log), for every versioning type and restore window, and for explicit, automatic, asynchronous and empty commits. It also forbids storing the unchanged content under another page key.

**What changes a leaf.** A leaf is changed when an operation of the transaction

- adds an entry, removes an entry or writes its tombstone, or replaces the value of an entry by a different value;
- moves entries into the leaf or out of it (split, merge, migration between two leaves);
- adds, removes or replaces a reference of its segment reference map. Putting a segment page replaces the reference; its bytes are not compared.

A leaf is not changed by a search that ends at it, by putting a value equal to the stored one (for a posting index: a node key the posting already holds), or by removing a key, a node key or a segment reference that is absent. The common prefix is derived from the keys: it changes only together with an entry and is no change of its own. A leaf that is changed and changed back within one transaction counts as changed; the commit does not compare contents.

**What changes an indirect page.** An indirect page is changed when a child is added, removed or gets another place in the node, when the discriminative bits, the node type or the height of the node change, or when a child reference gets a new key at the commit because the child itself is stored. It follows that a commit stores exactly the changed leaves, the indirect pages on the paths from the root to them, and the indirect pages whose own shape changed.

**What a changed leaf stores** is decided by the versioning type alone. The restore window is `w`; the chain is the list of older fragments the leaf's reference names.

| Versioning type | Entries in the stored image | Chain after the commit |
|---|---|---|
| FULL | all entries | empty |
| INCREMENTAL | the entries changed by the transaction; all entries when the chain already holds `w - 1` fragments | one longer; empty after an image of all entries |
| DIFFERENTIAL | the entries changed since the last image of all entries; all entries when that image is `w` or more revisions old | that image alone; empty after an image of all entries |
| SLIDING_SNAPSHOT | the entries changed by the transaction, and the live entries whose newest copy is in the fragment that leaves the window | one longer, at most `w - 1` |

With `w = 1` every changed leaf stores all its live entries. A leaf that did not exist before (created by a split, a branch or a bulk load) stores all entries, for every type, and starts without a chain. So does the leaf that takes the slot of one which the transaction merged away, whether or not an entry of it changes afterwards: the slot has no older fragments of that leaf. A leaf in which only the segment reference map changed stores the entries the versioning type asks for in the table, and all entries when it asks for none. Every stored image carries the entire current segment reference map (FMT-211). An unchanged leaf takes no part in this: its chain does not grow, and no fragment of it leaves the window, however many revisions pass.

**Decide before copying.** An operation MUST find the place of its key on the pages as they are and copy into the transaction only the pages it changes. The search holds the leaf it decides on by the guard protocol of FMT-304, so eviction cannot take the page between the decision and the copy, and no concurrent reader loses a page to it. An operation that changes nothing MUST leave the transaction's pages, the page cache and every reference as they were. The decision MUST NOT read a page that the operation did not read before, MUST NOT search the trie or the leaf a second time where the key goes into the leaf the search ended at, neither to decide nor to change the leaf or its copy, MUST NOT write out a merged value that the change writes again, and MUST NOT allocate per operation. Copying a node on the way to one leaf MUST NOT visit the references to its other children beyond the copy itself, unless the writer has loaded a page that is not on that way; then the copy MUST know the nodes already resolved below it, so that none is read again.

The no-top-tier opaque-put budget exercises the shared writer with full pages and a shallow trie of
at most eight children. This keeps the routing kernel allocation-free in that compiler tier
(CONV-310), while retaining the same churn, stored-value comparison and positive copy control.
FMT-604 separately verifies the aggregate writer's production leaf byte limit, including consolidation.

**Check.** A leaf about to be stored without a changed entry, which is not new, for which the versioning type did not ask for all entries and whose segment reference map did not change, is a defect of the writer. While Java assertions are on for the serializer, serialization MUST stop with an error that names the leaf, before a byte of it is written. With assertions off, which is how a user's JVM runs, the leaf MUST be stored as an image of all its entries, exactly as a leaf for which the versioning type asks for all entries: no commit fails because a page is written for nothing. The check MUST cost no more than constant work per stored leaf.


### TXN-314 — What a flush writes before the commit

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [TransactionIntentLog.java](../bundles/sirix-core/src/main/java/io/sirix/cache/TransactionIntentLog.java):`holdChangingRecordPages`; [NodeStorageEngineWriter.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/page/NodeStorageEngineWriter.java):`asyncFlush`; [KeyValueLeafPage.java](../bundles/sirix-core/src/main/java/io/sirix/page/KeyValueLeafPage.java):`reclaimHeap`
- **Verified by:** [SymbolTableSamplesOfAPageTest.java](../bundles/sirix-core/src/test/java/io/sirix/page/SymbolTableSamplesOfAPageTest.java) (which texts of a page are samples, and that the page keeps nothing of them); [FlushWrittenPagesTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/page/FlushWrittenPagesTest.java) (the pages an import leaves in the file, JSON and XML, every versioning type); [RecordPageHeapReuseTest.java](../bundles/sirix-core/src/test/java/io/sirix/page/RecordPageHeapReuseTest.java) (records written again and again against a model; which of them go to an overflow page); [RecordPageHeapReclaimTest.java](../bundles/sirix-core/src/test/java/io/sirix/page/RecordPageHeapReclaimTest.java) (the limits of garbage and room, the frames the page holds, bound nodes, a damaged directory); [TransactionIntentLogHeldPagesTest.java](../bundles/sirix-core/src/test/java/io/sirix/cache/TransactionIntentLogHeldPagesTest.java) (which pages a flush takes and which it leaves, the bound); [CapturedRecordOfPinnedPageTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/page/CapturedRecordOfPinnedPageTest.java) (changes of a record on a page that stays in the log, against the same changes without a flush); [SymbolTableSampleOfLongValuesTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/page/SymbolTableSampleOfLongValuesTest.java) (loads with FSST text and long values, flushed before the commit; how many long values the flushes write); [HeldRecordPagesAllocationBudgetTest.java](../bundles/sirix-core/src/test/java/io/sirix/budget/HeldRecordPagesAllocationBudgetTest.java) (the choice allocates nothing); [FlushHistoryPropertyTest.java](../bundles/sirix-core/src/test/java/io/sirix/crash/FlushHistoryPropertyTest.java) (random histories with flushes at random places against a model outside the store; every revision and its path summary after a reopen); [FlushPowerLossSimulationTest.java](../bundles/sirix-core/src/test/java/io/sirix/crash/FlushPowerLossSimulationTest.java) (such histories with a power loss at every write and every sync; opt-in like the test of TXN-302)
- **Evidence class:** code+test
- **Gap/note:** HOT pages are outside this requirement. The writer puts them into the file ahead of the commit to bound the memory the log pins, and a page of a large index that random keys return to is then stored more than once. TXN-313 covers what the commit stores of them.

A flush (TXN-701) writes pages of the transaction into the data file before the commit. No revision reaches them until the commit names them. A page that the transaction changes after it was written has to be written again, and the former image stays in the file without a reader. This requirement bounds what a transaction leaves behind that way. It changes neither what a revision holds nor the form of any stored page.

**A page that goes on changing is held.** At a flush every record page the transaction changed since the last flush is either written or held in memory. The flush MUST hold

- a page this transaction has written before and has changed again since;
- the last two pages of the document and the last page of the record revisions, because the next inserts change them: a flush often starts with a new page, and the nodes the insert has open are on the one before.

A held page and its overflow pages are not written. A held page that no change reached between two flushes MUST be written by the second one, unless it is a page at the end that did change. The commit writes the pages that are still held, once.

A page whose overflow pages a flush still has to write goes back into the log and follows with the next flush. It counts as changed for that one, so a page at the end can be held once more. Its overflow pages are in the file by then, so this happens once and no page stays in the log up to the commit because of its overflow pages.

It follows that a page which changes between every two flushes of an import stands in the file at most twice: as its first image and as the image of the revision. A page at the end stands there once for the time it is held. A page that rests for a whole epoch and is changed later is written once more for each such return.

**The bound.** At most 16 record pages are held at a time. If more qualify, those the transaction touched first in this epoch are held and the others are written as before. A held page counts for the number of log entries that starts a flush from the moment the transaction changes it again, as a copy of a written page does. Pages that only rest in the log do not count. The flushes of an import therefore come neither more often nor later than they would if every page were written.

**A record page reuses its heap.** Bytes of a record that was replaced or resized on a page are garbage. Garbage MUST NOT push a record out of line: a record of at most 1,023 bytes stays on its page when the live records and it fit into the largest frame, except that up to one eighth of the frame may be lost to garbage. The records take their place in the order of their slots: one that the same commit deletes or shrinks in a later slot still counts as live for those before it. Before a flush or the commit places a record on a page, fewer than 2,046 bytes (a record and its second copy with the DeweyID) left in the largest frame and at least one eighth of the frame garbage make the page remove its garbage by moving the live records to a new frame. The guarantees of TXN-912 for a page that grows hold for this move as well. An operation of the transaction MUST NOT cause the move, because it can hold a node that is bound to its place on the page. An update that finds no room leaves its record in memory for the flush or the commit.

**A page that stays in the log answers for itself.** A flush leaves a page in the log for the rest of the transaction if it cannot write one of its overflow pages. Such a page goes on changing in place. From the flush that leaves it there, every read of one of its records MUST come from the page. A copy of a record that index maintenance took before (TXN-914) MUST NOT answer for it, however late it was taken.

**An overflow page is written once per state of its record.** While the record does not change, the page of the record keeps naming the overflow page it has, whether a flush or the commit wrote it. Whatever a flush reads for another purpose, such as the samples for the symbol table, MUST leave the page and its references as they are. A page written by a flush MUST NOT hold a reference without a place.

**Nothing of it is visible.** A page written before the commit MUST NOT be reachable from an older revision, and a rollback, a failed flush or a crash leaves the state TXN-303 and TXN-702 describe.

**Cost.** The decision is a constant number of field reads for a record page of the epoch. It MUST NOT cost anything per record and MUST NOT allocate. Removing garbage copies at most the largest frame and happens only in the largest frame, after at least one eighth of it was written since; a smaller frame grows.

**Choices.** Each can be decided differently without a change to the stored form.

| Choice | Price of the other one |
|---|---|
| 16 held pages, the size of an epoch | an unbounded number would leave no page twice, and keep every page of a large path summary in memory for the whole import |
| A page is held after it came back once, not from its first change | holding every changed page is what a plain transaction does; a rule by index kind would save one image per page and would have to be kept for every new kind |
| HOT pages keep their own rule | holding the leaves that come back would shrink an import that maintains CAS or name indexes further; it needs a memory bound of its own, because random keys return to every leaf |
| Records take their place in the order of their slots | placing deleted and smaller records first would keep a few more records on a page that was full and lost many records in the same transaction; it needs a second pass over the records of every page |
| One eighth of a frame may be garbage | no garbage at all would copy up to 256 KiB for every record of an almost full page |

### TXN-315 — A load that fails commits no part

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [FailedLoad.java](../bundles/sirix-core/src/main/java/io/sirix/service/FailedLoad.java):`forbidCommit`; [XmlNodeTrxImpl.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/node/xml/XmlNodeTrxImpl.java):`endContentInsertion`, `copy`; [JsonNodeTrxImpl.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/node/json/JsonNodeTrxImpl.java):`copy`; [AbstractShredder.java](../bundles/sirix-core/src/main/java/io/sirix/service/xml/shredder/AbstractShredder.java):`contentFailed`
- **Verified by:** [FailedLoadTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/node/FailedLoadTest.java) (every loader and copy that takes the writer of its caller); [FailedContentOfAnOpenWriterTest.java](../bundles/sirix-query/src/test/java/io/sirix/query/node/FailedContentOfAnOpenWriterTest.java) (the calls of `XmlDBNode`); [XmlTopLevelHistoryPropertyTest.java](../bundles/sirix-core/src/test/java/io/sirix/property/XmlTopLevelHistoryPropertyTest.java) (random histories); [FailedStreamingLoadTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/FailedStreamingLoadTest.kt) (the loader of the REST server)
- **Evidence class:** code+test (CI verification pending)
- **Gap/note:** Partial only until the tests have passed in a default CI lane. Until this requirement a caller that caught the exception of a failed load could commit what the load had inserted before it failed ([write-up](../docs/postmortems/2027-01-half-a-load-could-be-committed.md)).

A load is a call that inserts several nodes through a write transaction that its caller opened: the
XML and JSON loaders (`XmlShredder`, `XMLUpdateShredder`, `JsonShredder`, `JacksonJsonShredder`,
`JsonItemShredder`, `JsonResourceCopy`, the streaming loader of the REST server), a handler derived
from `AbstractShredder`, the calls of `XmlDBNode` that take a node or a parser, the subtree copies of
both formats, and the JSON difference import.

1. When a load fails after it changed the document, for whatever reason, the transaction MUST be
   rollback-only ([TXN-308](#txn-308--atomic-operation-guard)). The part that was inserted can then
   not be committed, and a rollback makes the writer usable again. The caller gets the failure of
   the load itself.
2. When a load fails or is refused before it changed the document, the transaction MUST stay usable,
   and the changes its caller made before the load can be committed. `insertSubtreeAs…` is the
   exception: it leaves the transaction rollback-only after every failure once it has begun.
3. A transaction that commits automatically may have published a part of the content before the load
   failed, where [TXN-905](#txn-905--commit-boundaries-inside-an-import) allows it. Clause 1 then
   holds for what was inserted since the last automatic commit.
4. A load that succeeds does no work for this rule beyond one read of the transaction's mutation
   count.

**Choice.** The transaction becomes rollback-only and the load does not take back its own part. Taking
it back would keep the caller's other changes, but it needs a second way to undo beside the rollback,
for nodes, names, path classes and every index, on the path where something has just failed. The price
of the choice is that a caller loses the changes it made in the same transaction before the load. A
caller that wants to keep them commits before it loads.

### TXN-401 — Rollback state

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [AbstractNodeTrxImpl.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/node/AbstractNodeTrxImpl.java):`rollback`, `requireNodeAtCursor`; [NodeStorageEngineWriter.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/page/NodeStorageEngineWriter.java):`rollback`
- **Verified by:** [RollbackCursorConformanceTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/node/RollbackCursorConformanceTest.java) (the cursor); [RollbackStateTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/node/json/RollbackStateTest.java); [AsyncFlushFailurePathTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/page/AsyncFlushFailurePathTest.java) **Planned:** RollbackMatrixConformance: JSON/XML, all versioning types, sync/async failure, compare serialization, indexes and diff after retry.
- **Evidence class:** code+test (source inspection)
- **Gap/note:** Source/test mapping inspected; execution and full conformance remain to be established.

Successful rollback MUST discard uncommitted node changes, diff tuples, pending side batches and load-time index state, and reconstruct the writer on its last committed lineage. Later commits MUST NOT include discarded work.

After every call that puts a write transaction of a JSON or an XML resource back on a retained revision, its cursor MUST stand on a node of that revision, and every accessor MUST answer from it:

1. `rollback()`, and the rollback of a `Transaction` over several resources, leave the cursor on the node it stood on if the restored revision has a node with that key, and on the document node otherwise. It makes no difference what came before: uncommitted changes, a commit that failed, with or without a message, an automatic commit that failed, by count or by time, or an operation that left the transaction rollback-only.
2. `revertTo(r)` leaves the cursor on the document node.
3. `truncateTo(r)` is no rollback: until one follows, the transaction refuses every change ([TXN-404](#txn-404--explicit-truncate)). That rollback puts it on revision r, and the cursor stands as in clause 1.

Every `insertSubtreeAs…` and `insertLdjsonAs…` call MUST check once, before it changes anything, that the cursor stands on a node. Without one it MUST fail with an `IllegalStateException` that names the node key. It MUST NOT search for a place, and it MUST NOT run without end.

### TXN-402 — Rollback failure

- **Level:** MUST
- **Status:** designed
- **Since:** 1.0
- **Code:** [AbstractNodeTrxImpl.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/node/AbstractNodeTrxImpl.java):`rollback`
- **Verified by:** [AsyncFlushFailurePathTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/page/AsyncFlushFailurePathTest.java); [NodeTransactionAbortLifecycleTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/node/NodeTransactionAbortLifecycleTest.java):`closedRollbackCannotMarkAnotherWritersResourceForRecovery`, `failedRollbackRejectsMutationUntilReconstructionSucceeds` **Planned:** RollbackMarkerConformance: failure at every reconstruction stage, closed rollback while a new writer owns the resource, marker and permit assertions.
- **Evidence class:** code+test (source inspection); decided target has unverified implementation gaps
- **Gap/note:** Rollback now retains recovery responsibility through reconstruction and rejects closed writers before recovery handling. See NodeTransactionAbortLifecycleTest; the unknown outcome, for which rollback is refused, is TXN-705.

Successful rollback MUST clear the recovery marker only after safe reconstruction. Failed rollback MUST preserve the first failure, keep the writer rollback-only and preserve recovery responsibility. Calling rollback on an already closed transaction MUST NOT touch a subsequent writer’s marker.

### TXN-403 — Revert appends without rewriting history

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [AbstractNodeTrxImpl.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/node/AbstractNodeTrxImpl.java):`revertTo`; [RevertHandler.kt](../bundles/sirix-rest-api/src/main/kotlin/io/sirix/rest/crud/RevertHandler.kt):`handle`; [ToolHandlers.java](../bundles/sirix-mcp/src/main/java/io/sirix/mcp/ToolHandlers.java)
- **Verified by:** [XmlRevertTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/node/xml/XmlRevertTest.java); [JsonIdentityHistoryTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/node/json/JsonIdentityHistoryTest.java); [RevertHandlerTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/RevertHandlerTest.kt):`optionalHeadAndMessageAndRevertToHeadAppendARevision`; [RevertHandlerTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/RevertHandlerTest.kt):`prunedTargetFailsWithoutAppendingOrReplacingTheTarget`; [FailedRevertConformanceTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/node/FailedRevertConformanceTest.java): each read of a revert failed in turn; [WriterAfterRevertTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/node/WriterAfterRevertTest.java); [TruncationAgainstOpeningReaderTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/node/TruncationAgainstOpeningReaderTest.java):`aRevertCopiesTheReissuedRevision` **Planned:** RevertParityConformance: Java/REST/MCP, JSON/XML, current head/old head/pruned target, unchanged history after cold reopen.
- **Evidence class:** code+test (source inspection)
- **Gap/note:** Maintainer call 9 is decided. REST implements current-head append; inspect MCP guard as a known cross-interface implementation gap, not authorization for a no-op.

revertTo(r) MUST stage the content of retained revision r and require commit. That commit MUST append head+1, even when r is the current head; intermediate historical revisions MUST remain unchanged. Pruned targets MUST fail with `SirixRevisionPrunedException`, with no substitution. REST and MCP whole-resource revert MUST follow the same append rule. A revertTo that fails after it has given up the staged state MUST leave the transaction rollback-only: nothing can be committed, no revision changes, and a rollback or a close brings back a usable writer (TXN-308). One that is refused because r is not readable MUST leave the staged state as it was. A commit that publishes a revert MUST record its own revision number as the resource's last-revert revision (FMT-209), because reverted records are republished with the stamps they carried in r, which makes a revert invisible to the per-record evidence TXN-311 otherwise relies on. The revision root a revert stages MUST take its content from r and its node-key frontier from the last committed revision (VER-104).

### TXN-404 — Explicit truncate

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [TruncationFence.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/node/TruncationFence.java); [AbstractResourceSession.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/node/AbstractResourceSession.java):`beginStorageEngineReader`; [SirixRevisionInUseException.java](../bundles/sirix-core/src/main/java/io/sirix/exception/SirixRevisionInUseException.java); [NodeStorageEngineWriter.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/page/NodeStorageEngineWriter.java):`truncateTo`; [ResourceConfiguration.java](../bundles/sirix-core/src/main/java/io/sirix/access/ResourceConfiguration.java):`getCacheIdentity`; [FileChannelWriter.java](../bundles/sirix-core/src/main/java/io/sirix/io/filechannel/FileChannelWriter.java):`truncateTo`; [MMStorage.java](../bundles/sirix-core/src/main/java/io/sirix/io/memorymapped/MMStorage.java):`mayRefuseToShortenFiles`; [JsonDiffSidecar.java](../bundles/sirix-core/src/main/java/io/sirix/diff/JsonDiffSidecar.java):`removeAbove`
- **Verified by:** [ReissuedRevisionCacheTest.java](../bundles/sirix-core/src/test/java/io/sirix/cache/ReissuedRevisionCacheTest.java); [PathSummaryReissuedRevisionTest.java](../bundles/sirix-core/src/test/java/io/sirix/cache/PathSummaryReissuedRevisionTest.java); [ExplicitRollbackCrashSimulationTest.java](../bundles/sirix-core/src/test/java/io/sirix/crash/ExplicitRollbackCrashSimulationTest.java); [NodeStorageEngineWriterTruncateToRevisionIntegrationTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/page/NodeStorageEngineWriterTruncateToRevisionIntegrationTest.java); [RAMStorageTruncateToTest.java](../bundles/sirix-core/src/test/java/io/sirix/io/ram/RAMStorageTruncateToTest.java); [IndexMemoryAfterTruncationTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/IndexMemoryAfterTruncationTest.java); [PathSummaryInvalidationTest.java](../bundles/sirix-core/src/test/java/io/sirix/cache/PathSummaryInvalidationTest.java); [SharedReadersAfterTruncationTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/node/SharedReadersAfterTruncationTest.java); [RevisionMetadataAfterTruncationTest.java](../bundles/sirix-core/src/test/java/io/sirix/io/RevisionMetadataAfterTruncationTest.java); [SparseRevisionHistoryTest.java](../bundles/sirix-core/src/test/java/io/sirix/io/SparseRevisionHistoryTest.java); [JsonDiffSidecarIdentityTest.java](../bundles/sirix-core/src/test/java/io/sirix/diff/JsonDiffSidecarIdentityTest.java); [TruncateReaderFenceConformanceTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/node/TruncateReaderFenceConformanceTest.java); [TruncateReaderFencePropertyTest.java](../bundles/sirix-core/src/test/java/io/sirix/property/TruncateReaderFencePropertyTest.java); [PathSummaryAfterTruncationPropertyTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/path/summary/PathSummaryAfterTruncationPropertyTest.java); [ReaderOpenWorkBudgetTest.java](../bundles/sirix-core/src/test/java/io/sirix/budget/ReaderOpenWorkBudgetTest.java); [ReaderAdmissionAllocationBudgetTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/node/ReaderAdmissionAllocationBudgetTest.java); [DerivedIndexTruncateFenceTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/aggregate/DerivedIndexTruncateFenceTest.java); [MappedTruncateRefusalConformanceTest.java](../bundles/sirix-core/src/test/java/io/sirix/io/memorymapped/MappedTruncateRefusalConformanceTest.java); [SirixRevisionInUseExceptionTest.java](../bundles/sirix-core/src/test/java/io/sirix/exception/SirixRevisionInUseExceptionTest.java); [TruncatedHistoryReadPropertyTest.java](../bundles/sirix-core/src/test/java/io/sirix/property/TruncatedHistoryReadPropertyTest.java); [ProjectionTruncateRaceConformanceTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/projection/ProjectionTruncateRaceConformanceTest.java); [PageSkipRegistryTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/pageskip/PageSkipRegistryTest.java); [TruncatedHistoryQueryConformanceTest.java](../bundles/sirix-query/src/test/java/io/sirix/query/TruncatedHistoryQueryConformanceTest.java); [TruncatedHistoryQueryPropertyTest.java](../bundles/sirix-query/src/test/java/io/sirix/query/TruncatedHistoryQueryPropertyTest.java); [NamesReissuedRevisionTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/node/json/NamesReissuedRevisionTest.java); [ProjectionReissuedRevisionTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/projection/ProjectionReissuedRevisionTest.java); [FailedTruncationConformanceTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/node/FailedTruncationConformanceTest.java): a truncation undisturbed, and with every file operation refused, cut short or on a full disk, then the next commit of the same writer, of a new writer or after a reopen; every answer of two handles that had read all revisions, against those of a process without memory; [WriterAfterTruncationTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/node/WriterAfterTruncationTest.java); [InterruptedTruncationFrontierTest.java](../bundles/sirix-core/src/test/java/io/sirix/crash/InterruptedTruncationFrontierTest.java); [ReissuedRecordPowerLossTest.java](../bundles/sirix-core/src/test/java/io/sirix/crash/ReissuedRecordPowerLossTest.java); [VectorizedAnswersAfterTruncateTest.java](../bundles/sirix-query/src/test/java/io/sirix/query/VectorizedAnswersAfterTruncateTest.java); [TruncationAgainstOpeningReaderTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/node/TruncationAgainstOpeningReaderTest.java); [IndexPageCacheIdentityTest.java](../bundles/sirix-core/src/test/java/io/sirix/io/filechannel/IndexPageCacheIdentityTest.java); [ReadersDuringTruncationTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/node/ReadersDuringTruncationTest.java); [IndexCatalogueAfterTruncationTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/IndexCatalogueAfterTruncationTest.java); [StoreTruncatedElsewhereTest.java](../bundles/sirix-core/src/test/java/io/sirix/io/StoreTruncatedElsewhereTest.java); [ReissuedRevisionSharedReaderTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/node/ReissuedRevisionSharedReaderTest.java); [ReissuedRevisionAnswersTest.java](../bundles/sirix-query/src/test/java/io/sirix/query/ReissuedRevisionAnswersTest.java); [WarmCachesAgainstAFreshProcessPropertyTest.java](../bundles/sirix-query/src/test/java/io/sirix/query/WarmCachesAgainstAFreshProcessPropertyTest.java)
- **Evidence class:** code+test
- **Gap/note:** The fence is process-local. Another process cannot hold a reader, because opening the database there is refused while this process owns it (`Databases` holds the operating-system lock on `.lock`); there is no fence against a process that reads the files without that lock. A storage provider outside this repository is covered by the same fence once it reports truncate support, and is untested here. Values that a caller copied out of a reader before closing it are not readers and are not tracked. Named snapshots that the MCP server stored for a removed revision number are not dropped and name the revision that reuses it. The incarnation-id generation is implemented: after validation and before the beacons are downgraded, truncate draws a new id and publishes it by a forced, atomic settings replace ([IncarnationIdConformanceTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/IncarnationIdConformanceTest.java), [IncarnationIdTruncateCrashOrderTest.java](../bundles/sirix-core/src/test/java/io/sirix/crash/IncarnationIdTruncateCrashOrderTest.java)). The next commit still reissues a removed revision number, which is permitted (VER-101) only because the incarnation id, not the revision number, carries token identity across a truncate. `TruncateReaderFenceConformanceTest` checks both sides of that rule with the token of TXN-311: a refused truncation keeps a token valid, and a successful one makes it fail although later commits reissue its revision number. The settings replace that publishes the new id is durable on return on every platform through TXN-616 (`DurableFiles`), before the beacons are downgraded. Update-diff cache maintenance follows [FMT-218](FMT-disk-format.md#fmt-218--update-diff-sidecar-identity). Crash recovery (TXN-604) needs no such removal: a sidecar is published only after its own revision has been acknowledged, so the recovery frontier never lies below a published sidecar's new revision. The rule about loads that are still running was written with its repair and awaits the maintainer's review; the other way, letting every load register so that a truncation can wait for it, would cost each page load two atomic writes. The order of the writes and the outcome rules were written with their repairs and await the maintainer's review. Two choices: a failure while the beacons are written fences the resource until the reopen, where writing the old beacons back would keep the process writing but would need two more writes on a device that has just refused one; and a truncation whose files could not be shortened returns, where an ordinary failure would tell a caller that nothing happened while the resource shows the target.

truncateTo(r) MUST generate and durably publish a new resource incarnation id (FMT-209) before removing any data, so that conditional-write tokens issued against a removed revision fail under TXN-311 even though later commits reissue its revision number, subject to the 2^-64 reproduction bound of FMT-209. Publishing the incarnation id before the removal is required rather than convenient: a crash between the two leaves the new incarnation id with the old data, which only rejects tokens that would otherwise have been accepted, whereas the opposite order could accept a token from a destroyed timeline. truncateTo(r) MUST validate that r is retained. If any open reader holds a revision that truncation would remove, it MUST fail immediately with an error identifying those readers and their revisions, without waiting for them and without changing transaction state, metadata, files or visible history. Reader admission and the eligibility check MUST be coordinated so a new reader cannot enter the removed range between validation and mutation. Readers at or below r MUST NOT be rejected solely for being open. When eligible, truncate MUST durably publish the retained frontier before removing later data/directory records; a crash MUST leave the old head or r, never a partly readable history. Unsupported backends MUST reject before mutation. truncateTo(r) MUST apply the update-diff cache lifecycle specified by [FMT-218](FMT-disk-format.md#fmt-218--update-diff-sidecar-identity). Later commits take the revision numbers that a truncate frees. Whatever the process keeps in memory under a revision number of the resource - pages, names, path summaries, path classes, decoded projections, remembered lookups - MUST NOT answer for a revision that a later commit publishes under a freed number, whether this process truncated or another one did while the resource was closed here.

**Holders.** A removed revision is held by any open reader of the resource that this process opened
at it, whatever object wraps the reader: a node read transaction, a storage engine reader, a path
summary, an index reader, the per-thread shared read transactions of a session, the view a
post-commit hook or revision listener receives, and the readers the engine itself opens for history
queries and derived maintenance. All of them come into being in one place, the opening of a storage
engine reader of a committed revision, which is therefore the only point the fence needs. Readers of
every user session count, those of a second session and of a second database handle included, because
all handles of one process share the resource's session. A session MUST NOT keep an idle reader of
its own open that no caller holds. A query compile chain is a caller: the read transactions it keeps
for the results of its queries count as readers until the chain is closed or its session is. So is a
running backup, which holds each resource at the revision it pinned until it ends (TXN-614). The
writer that truncates is not a reader of the resource, and neither is a notification that has been queued but not delivered: it opens its view on delivery, and
truncation keeps the quiescence rules it already has for it.

**Refusal.** The refusal is `SirixRevisionInUseException`. It MUST carry the target revision and, for
every blocking reader, its kind (node read transaction or storage engine reader), its ID and its
revision, in ascending order of revision and then ID; the message MAY abbreviate a long list and MUST
then state how many readers it leaves out. A holder may never have seen the reader it is blocked by,
so the message MUST also say that closing the session or the query compile chain that opened a reader
closes it, and that a running backup closes its readers when it ends. A reader nobody closes blocks truncation until its session is closed. A first check
precedes every wait of the call except the wait for the calling writer's own pending commit; the check is repeated, atomically with the start of
the removal, after those waits. A refused call MUST leave the calling transaction usable,
its uncommitted changes and index maintenance included. Closing the named readers MUST make the same
call succeed, and MUST leave the session or the chain that kept such a reader usable: it opens a new
one when it needs one. Refusal of an invalid target and of an unsupported backend precedes the reader check.

**Platforms that lock mapped files.** Truncation shortens the data and the revisions file after the
retained frontier has been published. A platform that refuses to shorten a file while any part of it
is mapped (Windows) therefore cannot truncate a `MEMORY_MAPPED` resource: the mapping is shared by all
readers of the resource, and readers at or below r, which the truncation must admit, keep using it.
There the call MUST be refused with an `UnsupportedOperationException` that names the reason, before
anything is changed and whether or not a reader is open. The mapping MUST NOT be released under a
reader. Other platforms and other backends are not affected. The platform is decided in one place,
`MMStorage`. Crash recovery (TXN-604) does not ask it: recovery publishes no frontier before it
shortens a file, so a refusal by the platform fails that recovery with the files as they were.

**Admission.** A reader takes no lock and waits for nothing while no truncation runs. It observes the
state of the fence before it reads its revision root, registers itself, and observes the state again;
if the state changed in between, it closes itself and starts over. A truncation changes the state
first and enumerates the registered readers second, so of a racing pair at least one sees the other:
either the truncation finds the reader and refuses, or the reader finds the truncation. A reader that
asks for a revision above the target while the check runs waits only for that in-memory check. Once
the truncation has decided to remove the revision, the reader MUST fail as it would for a revision
that does not exist, without waiting. A reader MUST NOT return for a removed revision, nor for the
revision that later reuses its number with the content of the removed one. The coordination MUST NOT
add an allocation or a storage read to the opening of a reader.

**State kept per revision.** A process keeps results it derived from a revision beyond the life of
the reader it derived them with: names, path summaries, index definitions, decoded projections,
answers of a query executor, the pages a field occurs on. Such state MUST NOT be used for any revision but the one it was derived
from. After a truncation the number of a removed revision may name another one, so the revision number
alone does not identify the revision: the state is either dropped by the truncation, with nothing
derived from the removed revision being kept afterwards, or carries the incarnation id of FMT-209 and
is used only under the same id. A process that has read a revision before a truncation MUST therefore
answer every later query about its number as a process that starts after it.

**Loads that are still running.** A page load can begin before a truncation and end after it, also one
nobody waits for any more: its session may have been closed by another thread, so its reader holds
nothing and does not refuse the truncation. What such a load puts into a cache that outlives its reader MUST NOT be found
by a reader that opens after the truncation, and MUST NOT be stored again by a later commit. Dropping
what the caches hold is not enough, because the load inserts afterwards. The keys of the process-wide
caches therefore name the resource by its *cache identity* and not by its persistent id: the
incarnation id of FMT-209, which every reader takes once, when it opens, and uses for each page it
reads and each reference it hands on. A truncation puts the new incarnation id in place after the
files are cut and before a reader may open a revision under a freed number, so the two histories share no key. A reader that stays open across the
truncation keeps the old identity; the cached roots of the removed revisions are removed one by one
under it, which waits for a root that is being loaded. The change of identity costs a truncation the
cached pages of the retained revisions. It MUST NOT cost a read, a commit or the opening of a reader
anything.

**Internal truncations.** Rewinding a derived resource after its source was truncated is subject to
the same fence. A reader of the derived resource above the rewind target MUST postpone the rewind,
not fail derived maintenance. Compensation of a multi-resource commit (JAPI-108) waits, within the
notification close timeout, for the views its own commits caused, and reports the refusal of any other
reader as incomplete compensation.

**Outcomes.** Whatever happens in a truncation, the same writer, another writer and a new process MUST read
exactly the revisions of one history, and MUST write on top of that history:

1. **Known not to have happened.** A failure before the first write of a beacon MUST be thrown and
   MUST leave the whole history. The next writer extends it.
2. **In doubt.** After any failure while the beacons are written - refused, cut short, a full disk,
   a failed barrier - the device may name either history. The truncation MUST throw an ordinary
   failure and the recovery marker MUST stay, the process keeps showing the whole history, and
   every write is refused until the resource has been reopened
   ([TXN-705](#txn-705--unknown-durability-outcome-and-no-fsync-retry) clause 1).
3. **Happened.** Once both beacons durably name r, the truncation has happened. Every handle of the
   resource in the process MUST show r as the newest revision, and MUST have dropped what it keeps
   in memory under a removed number, also when a step after the beacons fails. Shortening the files
   MAY then fail: the truncation returns, and the next writer that is admitted MUST remove what is
   left before it writes. A fatal `Error` of such a step propagates after the remaining steps.

**The transaction that truncates.** Once a truncation has happened, its transaction stands on a revision
that is gone. Until its rollback or its close it MUST refuse every change and every commit with
`SirixUsageException`, and its timed commit MUST pass without a commit, a failure or the end of its
schedule: the timer cannot know that a rollback is due. A further truncation needs no rollback in
between. After the rollback the transaction stands on the target and goes on.

**Order of the writes.** A truncation is the one operation that moves the frontier back, onto pages
that a commit then writes over. It MUST therefore

1. establish the recovery marker before it writes a beacon, and remove it only after the beacons are
   durable and both files are cut. If the process ends in between, the operating system may hold beacons that the
   device does not have: the next writer MUST find the marker and settle one history on the device
   (TXN-604) before it writes a page where a removed revision was;
2. make both beacon copies name the present frontier, durably, before it overwrites one of them. A
   power failure may have left one copy damaged or one revision behind (FMT-103). Without this step a second one
   could damage the only good copy, or leave the copy that is behind to name a
   history that is neither the whole one nor the target.

Whatever single write of a truncation a power failure tears, and wherever it or the end of the
process interrupts a truncation and the commit after it, the resource MUST open and hold the whole
history, the target, or the target with that commit. The marker costs a truncation one file; the
second copy costs it one write and one force, only when the copies differ. Neither concerns a commit.

### TXN-405 — Atomic resource replacement

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [LocalDatabase.java](../bundles/sirix-core/src/main/java/io/sirix/access/LocalDatabase.java):`createResource`; [LocalDatabase.java](../bundles/sirix-core/src/main/java/io/sirix/access/LocalDatabase.java):`removeResource`; [LocalDatabase.java](../bundles/sirix-core/src/main/java/io/sirix/access/LocalDatabase.java):`listResources`; [AbstractCreateHandler.kt](../bundles/sirix-rest-api/src/main/kotlin/io/sirix/rest/crud/AbstractCreateHandler.kt):`createAndWriteResource`; [ResourceReplacement.java](../bundles/sirix-core/src/main/java/io/sirix/api/ResourceReplacement.java):`publish`; [LocalDatabase.java](../bundles/sirix-core/src/main/java/io/sirix/access/LocalDatabase.java):`publishResourceReplacement`, `requireUnchangedTarget`
- **Verified by:** [ResourceReplacementForkedJvmTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/ResourceReplacementForkedJvmTest.java) (small-common-pool progress); [ResourceReplacementTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/ResourceReplacementTest.java); [JSON ReplaceResourceTest.java](../bundles/sirix-query/src/test/java/io/sirix/query/function/jn/io/ReplaceResourceTest.java); [XML ReplaceResourceTest.java](../bundles/sirix-query/src/test/java/io/sirix/query/function/xml/io/ReplaceResourceTest.java); [CreateOrReplacePreconditionTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/crud/CreateOrReplacePreconditionTest.kt) (the conditional publish over the REST boundary: a commit during the staged import answered 412 and kept, a matching token published); [ResourceReplacementTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/ResourceReplacementTest.java):`aConditionalPublishRefusesACommitThatLandedOnTheTarget`, `aConditionalPublishRefusesAnotherIncarnationOfTheTarget`, `aConditionalPublishCarriesAnUnchangedTargetThrough` (JSON and XML) **Planned:** ResourceReplacementAtomicityConformance: injected failure before, during and after the staged write and between the publish steps, plus a simulated crash at each of them, each followed by cold reopen asserting the old resource's revisions, content, configuration, indexes and derived state are complete and that no staged resource is listed, openable or counted; a replacement refused while a reader or writer session holds the target, naming the holders and changing nothing; concurrent replacements of one name, which serialise on the target so that the database ends with one complete resource and no leftover, whichever of them published last; a published replacement whose history starts at revision 1 with a new incarnation id, after which a token from the replaced resource fails under TXN-311; the replaced resource's buffer-manager, revision-index, projection and superblock state not being served to the new incarnation; and a reopen that removes leftovers of an interrupted publish without touching either resource.
- **Evidence class:** doc-only (unverified); decided target has unverified implementation gaps
- **Gap/note:** The staged name, the publish decision record, the two renames and the reopen cleanup are implemented in `LocalDatabase` behind `Database.beginResourceReplacement`, which the query replace functions and REST PUT both call; the interrupted publishes are specified against on-disk state built between two database instances rather than against a real crash, because this repository runs no crash harness in CI. Its classification in the stable-API manifest is still to be added. A resource's logical name is derived from its directory rather than a serialized name field; path-bound encryption handlers follow the ownership rule below. The incarnation-id clause is met by construction now that FMT-209 is implemented (#1507): the staged resource is a newly created resource, so its settings carry a fresh `incarnationId` and `resourceUuid` written durably before the replaced resource is touched. Token invalidation across the replacement holds: the check of TXN-311 refuses a token whose incarnation id is not the resource's, and the route is covered by [ConditionalWriteRouteTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/crud/ConditionalWriteRouteTest.kt):`aTokenOfAReplacedResourceIsRefusedAsAnotherIncarnation`; a core conformance case that replaces a resource and then presents the old token remains planned. An IN_MEMORY resource is refused: its committed state lives in the process keyed by its path and does not move with the directory (TXN-615). The hold orders operations on the target's name, not writers inside the target, so a caller that decided a precondition before staging can require the target's state again at the publish (`publish(long, int)`); the query replace functions publish unconditionally, as they always did.

Replacing a resource MUST publish a complete new history or change nothing observable. The new
content MUST be written under an internal staged name in the same database, and MUST become the
target name through one atomic publish step; a crash, failure or abort at any point MUST leave
either the replaced resource or the published replacement complete and readable, never a name
holding partial content, no content, or revisions of both histories. The replacement MUST be
refused before anything is written while any other session holds the target resource, with an
error naming that resource and without changing state, which is the same fail-fast protection
TXN-404 gives truncate. A staged resource MUST NOT be listed as a resource of its database, MUST
NOT be openable as a user session, and MUST NOT be left behind. Every rename and removal the
publish performs MUST be durable before the step that follows it (TXN-616), so the state a crash
leaves is always one of the states below.

A caller that decided a precondition against the target before staging MAY require the target to be
at that state still — the same incarnation id (FMT-209) and the same most recent revision — when the
replacement is published. That comparison MUST run inside the same exclusion as the publish it
guards, after the target is known to hold no session and before anything is recorded or moved, so no
commit can land between them. A mismatch MUST publish nothing: the target keeps its content, its
history, its metadata and its indexes, only the staged content is discarded, and the refusal MUST
name the target's current incarnation id and head revision so the caller can re-read exactly that
state. An unconditional publish MUST keep its behaviour.

Concurrent replacement MUST make progress even when its callers occupy every worker of the
ForkJoin common pool (including parallelism 1 and 2). A synchronously resolved revision cache
MUST NOT require work scheduled on that pool while the caller holds resource or mutation locks.

Internal staged and superseded names MUST have bounded length independent of the target name:
`$replace-<sha256-target>-<random>` and `$replaced-<sha256-target>-<random>`, respectively,
using the 64 lowercase hexadecimal digits of SHA-256 over the exact UTF-8 target and 16 random
hexadecimal digits. Appending `$derived` MUST also fit within the supported component limit.
Every resource name accepted for creation MUST remain replaceable. The exact target MUST come
from a durable record inside the staged or superseded source, never by decoding its directory
name; the digest MUST agree with the recorded name. Before moving the old target aside, its
record MUST be installed atomically and durably too. A record left in an unmoved target is
cleanup only and does not decide a replacement. There is one naming format, with no pre-1.0
compatibility reader.

An interrupted publish MUST be resolved when the database is next opened, from what is on disk
alone. Exactly these states are legal, and each MUST yield one complete resource under the target
name with no staged resource, no superseded resource and no publish record left:

| On disk | Resolution |
|---|---|
| a staged resource, no publish record | the publish was never decided: discard the staged resource, keep the target |
| a staged resource with a publish record, target present | complete the publish: the target becomes the staged content |
| a staged resource with a publish record, target absent, superseded resource with its target record present | complete the publish and remove the superseded resource |
| no staged resource, target present, superseded resource with its target record present | the publish got through: remove the superseded resource |
| no staged resource, target absent, superseded resource with its target record present | nothing was published: restore the superseded resource under the target name |
| a publish or superseded-target record inside the target | preserve the complete target and remove the record |

A publish decision MUST appear atomically as a complete record; an interrupted temporary record
MUST be treated as no decision. Each complete replacement record MUST be a UTF-8 JSON object
with `target` (the exact target string) and `companion` (that source's companion resource UUID
string, or JSON null for explicit absence). The companion identity is
captured before either member moves and MUST NOT be re-inferred from an absent directory during
replay. A new live publication captures current ownership after quiescence, replacing any completed
publication's leftover target record before installing the staged publish decision; replay retains
its existing snapshot. Recovery MUST reattach displaced companions by that recorded UUID before publishing or
restoring a source, including when old and new configurations differ in companion presence. A
recorded companion required for publication or restoration that cannot be located MUST fail
recovery rather than be rebuilt or attributed to another source. Superseded history being discarded
may already have lost its companion through completed cleanup; it MUST NOT be restored for deletion. Record removal follows complete source/companion relocation. A partially moved
pair is the same table state as its source's location, with the companion at either rename endpoint;
its recorded identity determines the owner, including during rollback and restoration. Every recovery directory scan MUST succeed
before a database handle is admitted. Notification callbacks MUST quiesce before publication or
discard acquires the database monitor, so supported callback metadata reads can finish.

Staging MUST use persistent storage. Resource-owned encryption key resolution MUST follow a
resource and its derived companion through publication and recovery. Only keys owned by the same
resource family in the same database may be rebound; explicit external key paths MUST be preserved.
Decision records MUST preserve the exact target name and agree with the digest in each internal source name before any relocation. Resource listings and name/id lookups
MUST observe a complete publication. A live relocation failure MUST restore the old resource before
admitting more operations; if restoration fails, the database MUST refuse further access until reopen.

A reader MUST NOT be able to observe an unresolved state: resolution happens before the database
serves a resource. The published
replacement MUST draw and durably publish a new incarnation id (FMT-209) before any part of the
replaced resource is removed, so tokens from the replaced history fail under TXN-311 even when the
new history reissues their revision numbers, subject to the 2^-64 reproduction bound. The replaced
resource's files, and the derived resource paired with it, MUST be removed only after the publish,
and every cached state keyed by the replaced resource's path or id — page buffers, revision index,
superblock validation, derived and projection state — MUST be discarded so no part of the old
incarnation is served to the new one. A reader MUST NOT observe a resource paired with the other
incarnation's derived state. Replacement MUST NOT be represented as a transaction spanning the two
resources: it publishes one new resource and retires one old one, in that order.

### TXN-406 — A history copy carries the last-revert revision

- **Level:** MUST
- **Status:** proposed
- **Since:** 1.0
- **Code:** [JsonNodeTrxImpl.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/node/json/JsonNodeTrxImpl.java):`importRevisionLocked`; [JsonResourceCopy.java](../bundles/sirix-core/src/main/java/io/sirix/service/json/shredder/JsonResourceCopy.java):`copyRevisionHistory`; [RevisionRootPage.java](../bundles/sirix-core/src/main/java/io/sirix/page/RevisionRootPage.java):`markRevertPublished`; [JsonReplayHistory.java](../bundles/sirix-core/src/main/java/io/sirix/service/json/replay/JsonReplayHistory.java):`importChanges`; [JsonReplayEarlierStates.java](../bundles/sirix-core/src/main/java/io/sirix/service/json/replay/JsonReplayEarlierStates.java):`map`
- **Verified by:** [HistoryCopyLastRevertConformanceTest.java](../bundles/sirix-core/src/test/java/io/sirix/revert/HistoryCopyLastRevertConformanceTest.java) (every versioning strategy: the last-revert revision of every copied revision, the store feature bit, node histories and temporal axes of the copy equal to the source, the conditional-write verdict of TXN-311 for every token revision and node equal to the source, a copy that starts after a revert (last-revert revisions and an axis), a source without a revert, cold reopen); [NodeHistoryAcrossRevertsPropertyTest.java](../bundles/sirix-core/src/test/java/io/sirix/revert/NodeHistoryAcrossRevertsPropertyTest.java) (random histories, copied and compared); `aCopyNamesTheRevisionInWhichARevertBringsBackAStateFromBeforeItsStart` in the same class (copies that start after the state a revert brings back); [RevertReplayModelPropertyTest.java](../bundles/sirix-core/src/test/java/io/sirix/revert/RevertReplayModelPropertyTest.java) (full and partial copies against the model, and writes into the copy); [JsonIdentityHistoryTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/node/json/JsonIdentityHistoryTest.java) (the stored entry of every node in copies that start at revisions 1, 3 and 4, against a walk over the source)
- **Evidence class:** code+test (local execution; not yet passed in a default CI lane)
- **Gap/note:** The history copy exists for JSON only; XML has none. An export states which commits published a revert, and its import marks the copied revision (FMT-701, FMT-703). The last-modified and previous revision of a record (VER-206) that the copy brings in from before its start are 1 and -1, as before this requirement, also when a revert brought the record back; only the stored history is exact for such a state. The requirement awaits the maintainer's decision.

A copy that replays the committed revisions of a resource one by one into a new resource (the identity history copy) MUST publish, for every source revision that published a revert (TXN-403), the copied revision as one that published a revert: the revision root of the copy records its own revision number as last-revert revision (FMT-209), later roots of the copy carry it forward, and the copy sets the store feature bit of FMT-205 with the first such commit. A source revision that published no revert MUST NOT set it. So the last-revert revision of copied revision d is that of its source revision, in the revision numbers of the copy, and 0 when that revert lies before the first copied revision.

A copy that starts after source revision 1 is a resource whose first commit created every node the first copied revision holds. The history of a node in it (VER-207) MUST be the one a walk over the revisions of the copy finds, also when a copied revert republishes a state from before the first copied revision: such a state has no revision of its own in the copy, and its first revision there is the revert that published it. A record-to-revisions entry of the copy MUST name the last write of the state it stands for apart from every other state, and its first entry MUST be the first revision of the copy that holds the node. A node that such a revert brings into the copy MUST have an entry, so that the copy can go on being written.

The copy needs this for three readers that otherwise answer differently in the copy than in the source: the conditional-write gate of TXN-311, the node history of [VER-207](VER-versioning-bitemporal.md#ver-207--node-history-across-reverts) and the temporal axes of [VER-208](VER-versioning-bitemporal.md#ver-208--temporal-axes-across-reverts). A copy of a resource that never published a revert MUST write no last-revert entry and MUST NOT set the feature bit.

The name dictionary of a copied revision MUST have the entries of its source revision, with the kept ones of [FMT-503](FMT-disk-format.md#fmt-503--the-entry-of-a-removed-name).

### TXN-407 — A store adds its resources complete or not at all

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [ResourceCreation.java](../bundles/sirix-core/src/main/java/io/sirix/api/ResourceCreation.java); [LocalDatabase.java](../bundles/sirix-core/src/main/java/io/sirix/access/LocalDatabase.java):`beginResourceCreation`, `publishCreation`, `completeCreation`, `recoverInterruptedReplacements`; [ReplacementNames.java](../bundles/sirix-core/src/main/java/io/sirix/access/ReplacementNames.java):`creationName`, `writeCreationRecord`; [JsonDBCollectionImpl.java](../bundles/sirix-query/src/main/java/io/sirix/query/json/JsonDBCollectionImpl.java):`addAll`, `importResource`; [XmlDBCollectionImpl.java](../bundles/sirix-query/src/main/java/io/sirix/query/node/XmlDBCollectionImpl.java):`addAll`, `importResource`
- **Verified by:** [ResourceCreationTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/ResourceCreationTest.java) (publication, refusal, and a cold open after a power loss at every directory barrier and after the end of the process at every step); [FailedStoreTest.java](../bundles/sirix-query/src/test/java/io/sirix/query/FailedStoreTest.java) (every store and load function and every collection call); [FailedQueryRequestHttpTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/crud/FailedQueryRequestHttpTest.kt) (over the REST server); [ImportMemoryBoundTest.java](../bundles/sirix-query/src/test/java/io/sirix/query/ImportMemoryBoundTest.java) (clauses 3 and 10: the changed pages an import holds, its failure and its end in the middle)
- **Evidence class:** code+test (CI verification pending)
- **Gap/note:** Added on 2027-01-01. Until then the resource was created under its name first and filled afterwards, and a failure left it behind empty: the store could not be repeated, because the name was taken. `Database.createResource` still makes an empty resource under its name, which is what it is asked for; a caller that fills it afterwards in a transaction of its own, as REST `PUT`, the command line and the MCP server do, removes it on a failure but leaves it empty when the process ends in between. Clause 10 covers the store calls only: a caller with a plain transaction has the bound of the storage epochs, a number of pages that does not regard the heap, and so has a replacement (TXN-405). A replacement with 2 GB of JSON ended a process with a heap of 512 MB before this clause was written, and still does (measured through the JSON store, on both versions). REST `PUT`, the command line and the MCP server fill a resource in a plain transaction too; that is read in the code, their memory was not measured.

`store`, `load` and every call that adds content to an existing database as a new resource MUST add all
resources of the call, each complete with the indexes the call asks for, or none. This holds for
malformed content, for a failure of the storage, and for a process that ends at any point of the call.

1. While the call runs, and after it failed, no listing, lookup, query or document count MUST show a
   resource of it. An `IN_MEMORY` resource is the exception while the call runs: its state belongs to its
   path, so it is filled in place, and it MUST be gone when the call has failed.
2. After a failure a resource name of the call MUST be as free as before it. This includes a name that
   belonged to a resource removed earlier. The next store under it MUST succeed, and its history MUST hold
   nothing of the failed call.
3. A resource whose name is taken MUST stay as it was: content, revisions and settings. A call that writes
   into an existing resource MUST do so in one transaction and roll it back on a failure. It commits no
   intermediate revision, however large the input is.
4. The content MUST be written under an internal name of the form `$create-<sha256-target>-<random>`, built
   as the names of TXN-405 are, and hidden like them. Only a name of exactly this form is internal.
5. One resource without a derived companion is published by one durable rename. When more has to move, a
   record in the first resource of the call MUST name every internal name with its target, and MUST be
   durable before the first rename: it is the decision for all of them. That resource is renamed last and
   the record is removed after it. Opening a database MUST NOT look into any resource for a record but one
   with an internal name, and a record that stayed in a published resource MUST have no effect.
6. An interrupted call MUST be resolved when the database is next opened, before anything is served. With a
   record the remaining renames are carried out. Without one every internal resource of the call is removed.
7. A publication that fails while the database is open MUST move everything back and remove the record
   before the failure is reported. If that fails too, the database MUST refuse further access until it is
   opened again, which then decides by clause 6.
8. The names a running call will publish MUST NOT be given to anybody else. A store under such a name waits
   for the call; an automatic name passes over it.
9. Removing what a failed call wrote needs no right to delete: the caller made it, and nobody saw it. A
   request that fails so has saved nothing ([REST-232](REST-api.md#rest-232--a-failed-request-that-has-saved-something-says-so)).
10. The memory a call needs MUST be bounded by the configuration, not by the size of its input. On the
   `FILE_CHANNEL` and `MEMORY_MAPPED` backends a call that writes into an existing resource MUST write its
   pages to the data file while it reads, in the epochs of
   [TXN-701](#txn-701--async-flush-semantics): they publish no revision, so clause 3 holds as well. An
   epoch ends after as many nodes as the store's automatic commit allows, and at the latest at the limits
   of that mode. What a failure or a crash leaves behind the last revision is unreachable and is
   cut off or used again by [TXN-702](#txn-702--abandoned-prewrites). The content of a new resource has an internal name until it is
   complete, so its import MAY commit intermediate revisions instead. A backend without such epochs keeps
   the changes of a call into an existing resource in memory until its commit: there clause 3 goes first.
11. A process that ends during a call, or during the open that resolves one, MUST leave one of the states
   below. The next open MUST resolve each as the table says, and MUST come to the same result when it is
   itself interrupted and repeated. Afterwards no internal name, no companion under one and no removal
   that was begun is left in `resources/`.

| Step | On disk | What the next open does |
|---|---|---|
| a. the resources are created and filled | directories `$create-…`, each perhaps incomplete, perhaps with its companion `$create-…$derived` or intermediate revisions; no record | removes them: nothing was decided |
| b. the record is written | as a., and in the first resource `.sirix-create-publish.tmp` | removes them: an unfinished record is none |
| c. the record is there | every resource under its internal name, `.sirix-create-publish` in the first one | gives every resource its name, the first one last, and removes the record |
| d. a companion has moved | as c., one companion under its public name and its resource under the internal one | moves the resource after it, then the rest |
| e. some resources have their names | as c. or d. for the first resource and perhaps others | as c., for what is left |
| f. every resource has its name | the record in the first resource, no internal name | nothing: the record is not looked at, and removing that resource or storing again is not affected |
| g. the call is done; or the one rename of a single resource without a companion, which has no record | the resources, no record | nothing |
| h. a failed publication moves back | as e., and while a resource moves back its companion MAY be the only one of the two under an internal name | as c.: the failure was not reported yet, and the record still decides. A companion that is alone follows its resource |
| i. a failed publication has moved back and removed the record | as a. | as a. |
| j. a failed or undecided call is removed | `$retired-…`, perhaps half deleted ([TXN-616](#txn-616--directory-entry-durability)) | deletes it |
| k. a call writes into an existing resource | pages behind the last revision in `data/sirix.data` | serves the last revision; the next writer uses that space again ([TXN-702](#txn-702--abandoned-prewrites)) |
| l. that call commits | as for any commit | [TXN-604](#txn-604--recover-from-durable-disk-frontier) |

The steps a. to j. are covered by [ResourceCreationTest](../bundles/sirix-core/src/test/java/io/sirix/access/ResourceCreationTest.java): `aProcessThatEndsAtAnyStepLeavesAStateTheNextOpenDecides` stops the
process before and after every durable step of a store, of its withdrawal and of the open that resolves it,
and asserts that it met each of these states; `aCrashAtAnyBarrierLeavesAllOrNothing` does the same for a
power loss, which keeps only what a barrier made durable. f. is also covered by
`aRecordThatStaysDoesNotUndoTheStore`, h. by `aStoreThatCannotBeWithdrawnIsDecidedByTheNextOpen`, and a. with
content and intermediate revisions by [FailedStoreTest](../bundles/sirix-query/src/test/java/io/sirix/query/FailedStoreTest.java):`aProcessThatEndsInTheMiddleLeavesNothingBehind` and
`aProcessThatEndsInTheMiddleOfAnXmlStoreLeavesNothingBehind`. k. is covered by
[ImportMemoryBoundTest](../bundles/sirix-query/src/test/java/io/sirix/query/ImportMemoryBoundTest.java):`aProcessThatEndsInTheMiddleOfAnImportLeavesTheRevision`
and l. by its `aPowerLossAtAnyBarrierOfAnImportLeavesAllOrNothing`. A record that names anything else than the
resources of a store is no state a call leaves: the open refuses it (`aRecordOfSomethingElseRefusesTheDatabase`).

### TXN-501 — Dirty transaction close

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [AbstractNodeTrxImpl.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/node/AbstractNodeTrxImpl.java):`close`
- **Verified by:** [CommitSafetyTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/node/CommitSafetyTest.java):`failedCommitKeepsTransactionUsableAndGuardsClose`
- **Evidence class:** code+test (source inspection)
- **Gap/note:** Source/test mapping inspected; execution and full conformance remain to be established.

Public NodeTrx.close with uncommitted modifications MUST throw `SirixUsageException` and leave the caller able to commit or rollback. Close MUST NOT silently commit pending modifications. Session-driven abort follows TXN-505.

### TXN-502 — Close preserves the classified async outcome

- **Level:** MUST
- **Status:** designed
- **Since:** 1.0
- **Code:** [AbstractNodeTrxImpl.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/node/AbstractNodeTrxImpl.java):`close`; [AbstractNodeTrxImpl.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/node/AbstractNodeTrxImpl.java):`awaitPendingAsyncCommit`
- **Verified by:** [AsyncFlushFailurePathTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/page/AsyncFlushFailurePathTest.java); [NodeTransactionAbortLifecycleTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/node/NodeTransactionAbortLifecycleTest.java):`terminalHardeningFailureAbortsDirtySuccessorAfterTheWorkerFence`, `inlineDoubleFailureReleasesSlotAndRetainsPrimary` **Planned:** AsyncCloseOutcomeConformance: known pre-point failure, durable cleanup failure, uncertain force, dirty successor and repeated close; verify result classification, repair flag, no fsync retry and safe ownership.
- **Evidence class:** code+test (source inspection); decided target has unverified implementation gaps
- **Gap/note:** Close fences async workers, preserves the first failure and retains recovery responsibility. Known durable cleanup failures follow TXN-307, including its terminal-writer restrictions; a close under an unknown outcome follows TXN-705 clause 4.

Close MUST fence in-flight hardening before freeing its owners and MUST preserve its outcome classification. A known durable N with cleanup failure follows TXN-307: log, flag repair and close cleanly without reporting a commit failure. An unknown outcome MUST remain CommitOutcomeUnknownException with resource writes stopped and recovery responsibility intact; close MUST NOT retry fsync or reinterpret it as a known failure/success. Independent teardown is attempted with safe ownership. Listener shutdown follows TXN-803.

### TXN-503 — Independent cleanup

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [NodeStorageEngineWriter.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/page/NodeStorageEngineWriter.java):`close`; [AbstractResourceSession.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/node/AbstractResourceSession.java):`close`
- **Verified by:** [AsyncFlushFailurePathTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/page/AsyncFlushFailurePathTest.java); [AbstractResourceSessionWriteFailureCleanupTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/node/AbstractResourceSessionWriteFailureCleanupTest.java); [BufferManagerTeardownTest.java](../bundles/sirix-core/src/test/java/io/sirix/cache/BufferManagerTeardownTest.java) **Planned:** TeardownConformance: inject failures in reader, log, backend, pool and session children; verify each cleanup is attempted without freeing live-worker state.
- **Evidence class:** code+test (source inspection)
- **Gap/note:** Resource-session and buffer-manager cleanup now accumulate independent failures. See AbstractResourceSessionWriteFailureCleanupTest and BufferManagerTeardownTest; dependency ownership must still be retained when a child cannot terminate.

Transaction/session teardown MUST attempt each independent owner even when another cleanup fails, preserve the first failure with later failures suppressed, and be idempotent after success. A retry after failed teardown MUST complete only the remaining safe work.

Concurrent traversal close, reset and exhaustion MUST report a terminated worker's unreported
failure, even when a subsequent close succeeds. Reset MUST NOT reuse a producer after failed
cleanup. An interrupted consumer MUST retain interruption as the primary error, suppress worker
cleanup failures and restore its interrupt status after termination. Repeated close after a
reported failure MUST NOT report that same worker failure again.
Requested cancellation MAY discard the traversal interruption used to stop a nested producer,
but MUST retain its suppressed failures and all independent cleanup failures, including cleanup
that itself reports interruption. Unrequested worker interruption MUST still fail traversal.
Regression mapping: `ConcurrentAxisLifecycleTest.txn503CancellationPreservesFirstCloseFailure`
and `setExhaustionFencesUnusedProducerAndReleasesOwnedReader` cover JSON/XML cancellation,
reset, interrupted consumption and set exhaustion with first-close-only reader failure.

### TXN-504 — Worker ownership fence

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [AbstractNodeTrxImpl.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/node/AbstractNodeTrxImpl.java):`close`; [NodeStorageEngineWriter.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/page/NodeStorageEngineWriter.java):`awaitPendingAsyncFlush`; [NodeStorageEngineWriter.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/page/NodeStorageEngineWriter.java):`close`
- **Verified by:** [FlushOfLongValuesTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/page/FlushOfLongValuesTest.java); [AsyncFlushFailurePathTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/page/AsyncFlushFailurePathTest.java); [NodeTransactionAbortLifecycleTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/node/NodeTransactionAbortLifecycleTest.java):`stalledFlushRetainsNodeOwnershipUntilWorkerExitAndRetry`, `lateConcurrentCloseRetainsOwnerUntilPermitRelease`; [CommitThreadLossTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/node/CommitThreadLossTest.java):`aDeadSerializerDoesNotKeepTheWriter` **Planned:** WorkerOwnershipConformance: stalled worker, interrupted wait, failed cleanup and retry; assert no successor admission or use-after-free before exit.
- **Evidence class:** code+test (source inspection)
- **Gap/note:** Node close now fences scheduler/storage work before exactly-once admission release, retaining unfinished owners for retry. See NodeTransactionAbortLifecycleTest; the outcome API is TXN-705.

A writer MUST NOT release its write permit or free worker-accessible memory until its mutation/flush/hardening workers have terminated. If termination is not established, ownership MUST remain fenced for retry. A listener dispatcher MUST NOT own a mutable writer or block this fence.

### TXN-505 — Session abort

- **Level:** MUST
- **Status:** designed
- **Since:** 1.0
- **Code:** [AbstractResourceSession.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/node/AbstractResourceSession.java):`close`; [AbstractNodeTrxImpl.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/node/AbstractNodeTrxImpl.java):`rollback`
- **Verified by:** [JsonDatabaseLifecycleTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/node/json/JsonDatabaseLifecycleTest.java); [AbstractResourceSessionWriteFailureCleanupTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/node/AbstractResourceSessionWriteFailureCleanupTest.java); [NodeTransactionAbortLifecycleTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/node/NodeTransactionAbortLifecycleTest.java):`terminalHardeningFailureAbortsDirtySuccessorAfterTheWorkerFence`; [DiscardedChangesTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/node/DiscardedChangesTest.java) **Planned:** SessionAbortConformance: JSON/XML known-uncommitted dirty work, known durable cleanup failure, uncertain async durability and rollback failure; assert each preserved outcome and no repeated fsync on close/reopen.
- **Evidence class:** code+test (source inspection); decided target has unverified implementation gaps
- **Gap/note:** Session close uses internal abort for dirty JSON/XML writers, fences workers and retains unfinished dependencies for retry. See NodeTransactionAbortLifecycleTest. Unknown-outcome teardown and its evidence are owned by [TXN-705](#txn-705--unknown-durability-outcome-and-no-fsync-retry).

Session close MUST safely discard known uncommitted dirty work without committing it, using rollback or an internal abort path. It MUST preserve known committed N under TXN-307 and MUST NOT roll back, retry fsync or claim absence for an unknown candidate under TXN-705. Uncommitted tails, unknown outcomes and incomplete repair MUST retain recovery responsibility; worker fences MUST precede owner release. A close beside a writer that is still working follows [TXN-506](#txn-506--a-close-waits-for-the-change-in-progress).

### TXN-506 — A close waits for the change in progress

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [TransactionExecutionLock.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/node/TransactionExecutionLock.java); [AbstractNodeTrxImpl.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/node/AbstractNodeTrxImpl.java):`close`
- **Verified by:** [TransactionExecutionLockTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/node/TransactionExecutionLockTest.java); [SessionCloseDuringWriteTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/node/SessionCloseDuringWriteTest.java); [SessionCloseDuringLongChangeTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/node/SessionCloseDuringLongChangeTest.java); [SessionCloseDuringMovesTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/node/SessionCloseDuringMovesTest.java); [DiscardedChangesTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/node/DiscardedChangesTest.java); [CloseTruncateCommitInterlockTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/node/CloseTruncateCommitInterlockTest.java)
- **Evidence class:** code+test (local execution)
- **Gap/note:** Clauses 7 and 8 were written when the lock of the transaction and the repairs of the commit in the background were joined, and await the maintainer's review; the model [GateOrder](../docs/model-checking/reader-page-safety/README.md) checks clause 7. A caller that writes through the `StorageEngineWriter` of a transaction instead of its own methods has to do so inside `runLocked`. Nothing checks it.

A change is a call that modifies the document, its indexes or the transaction: one insert, update or
removal, the insertion of a subtree, a bulk load, the creation or removal of indexes, a commit, a
rollback, and everything inside one `runLocked` call or between the start and the end of an XML atomic
operation. A session, a transaction or a database can be closed by another thread than the writer's.

1. The close MUST NOT free or reuse memory of the writer while one of its changes runs.
2. The close MUST wait for the change that runs, and for no longer than the close timeout
   (`sirix.notifications.closeTimeoutMillis`, 5 seconds by default). When that time is over it MUST fail,
   MUST have freed nothing of the writer and MUST NOT have ended it; the close can be repeated. A subtree
   insertion, a bulk import, an index build or a commit that takes longer than the timeout therefore
   refuses the close.
3. The close MUST NOT wait for a writer that is idle: between two changes a writer holds nothing. A close
   that waits MUST have its turn before a change that begins later. A shredder that loads a document
   record by record, and the streaming import of the REST server, MUST let a close or a timed commit that
   waits go first between two records. A load of JSON that SirixDB opened from a URI, also as one subtree,
   MUST let a close go first while it waits for the next block of that input, but no commit and no other
   change: a stalled connection holds up no close. After a close the load fails as clause 4 says and
   touches nothing of the writer.
4. After the close the next change MUST throw `IllegalStateException` and MUST write nothing. The
   uncommitted work is discarded (TXN-505) and the last committed revision stays as it was.
5. The order of the close and a change is taken once for the outermost change: once for a subtree or a
   load, not for each record of it. It allocates nothing.
6. A thread inside a change that closes the transaction of that change, its session or its database handle
   MUST get an `IllegalStateException`, and nothing is closed. If the transaction commits by itself, this
   holds for every session of its resource. Otherwise the thread can close every other session and database
   handle, also of the same resource: the input of a load may open and close its own.
7. A close, a commit and a truncation of one transaction MUST take what they need in one order: the lock of
   the transaction, the slot of the commit in the background (TXN-707), the history lock of the derived
   indexes, the commit lock. The background part of a commit MUST need none of the first, third and
   fourth to end. So a close, a truncation and a commit in the background that meet each end: the call that comes first
   does its work, and a truncation that comes after the close fails as clause 4 says and removes nothing.
8. The owner of a cursor MAY move it while another thread closes its transaction: a move takes no lock, and
   MAY fail as on a closed transaction. The close MUST NOT fail because of such a move and MUST NOT report
   a page as unreadable that is whole.

### TXN-601 — Marker identity

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [AbstractResourceSession.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/node/AbstractResourceSession.java):`getCommitFile`; [NodeStorageEngineWriter.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/page/NodeStorageEngineWriter.java):`commitWritePages`
- **Verified by:** [CrashRecoveryTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/CrashRecoveryTest.java); [NodeTransactionAbortLifecycleTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/node/NodeTransactionAbortLifecycleTest.java):`failedMarkerCreationSurvivesSessionClose` **Planned:** MarkerIdentityConformance: empty/nonempty regular file, directory, creation failure and deletion failure.
- **Evidence class:** code+test (source inspection)
- **Gap/note:** Recovery admission now rejects a non-regular marker path and preserves failed marker obligations. See NodeTransactionAbortLifecycleTest; marker-loss requirements and remaining verification gaps are owned by TXN-602.

The persistent recovery marker MUST be the regular file `<resource>/log/.commit`; its contents are irrelevant. A non-regular entry at that path MUST fail recovery admission explicitly. Ordinary database `.lock` process ownership is a different mechanism.

### TXN-602 — Signal precedes append

- **Level:** MUST
- **Status:** designed
- **Since:** 1.0
- **Code:** [NodeStorageEngineWriter.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/page/NodeStorageEngineWriter.java):`commitWritePages`; [NodeStorageEngineWriter.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/page/NodeStorageEngineWriter.java):`awaitPendingAsyncFlush`
- **Verified by:** [PowerLossSimulationTest.java](../bundles/sirix-core/src/test/java/io/sirix/crash/PowerLossSimulationTest.java); [CrashRecoveryTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/CrashRecoveryTest.java):`tornWriteWithoutMarker_lastCommittedRevisionStillReadable`; [DirectoryEntryDurabilityTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/DirectoryEntryDurabilityTest.java):`lostRecoveryMarkerLeavesCommittedStateAndWriterAdmissionIntact` **Planned:** MarkerLossCrashConformance: stale-forward SECONDARY then second crash.
- **Evidence class:** code+test (source inspection); decided target has unverified implementation gaps
- **Gap/note:** Maintainer decision of 26 November 2026 (TXN-616, D1): the marker's directory entry is not forced, because a barrier would add one directory force to every persistent commit. Recovery under marker loss is therefore required here. [DirectoryEntryDurabilityTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/DirectoryEntryDurabilityTest.java):`lostRecoveryMarkerLeavesCommittedStateAndWriterAdmissionIntact` crashes at the catalogue barrier of an uncommitted revision with the marker lost, the appended pages and the stale catalogue kept, on both persistent backends. `PowerLossRecorder` still assumes marker presence, and the stale-forward SECONDARY second crash remains planned.

Persistent writers MUST establish recovery responsibility before appending uncommitted pages, including asynchronous prewrites. Failure to establish the signal MUST NOT be silently treated as a clean write. The marker's directory entry need not be durable (TXN-616): a crash that loses it MUST still leave every committed revision readable and a writer admissible, because the writer derives its frontier from validated committed metadata (TXN-610) and a catalogue named for an uncommitted revision is rewritten before that number commits (TXN-306). The crash oracle MUST model marker-directory-entry loss independently of page durability.

### TXN-603 — Marker removal

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [NodeStorageEngineWriter.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/page/NodeStorageEngineWriter.java):`hardenCommit`; [AbstractNodeTrxImpl.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/node/AbstractNodeTrxImpl.java):`rollback`; [AbstractNodeTrxImpl.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/node/AbstractNodeTrxImpl.java):`close`
- **Verified by:** [CrashRecoveryTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/CrashRecoveryTest.java); [NodeTransactionAbortLifecycleTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/node/NodeTransactionAbortLifecycleTest.java):`failedMarkerDeletionPreservesPublishedRevisionAndBlocksFalseCleanAdmission` **Planned:** MarkerLifecycleConformance: enumerate success and every failure exit, then reopen and recover.
- **Evidence class:** code+test (source inspection)
- **Gap/note:** Close now preserves unresolved markers; rollback removes them only after successful reconstruction. NodeTransactionAbortLifecycleTest covers failed marker deletion, rollback reconstruction and recovery admission.

A persistent marker MUST be removed only after successful commit cleanup or successful rollback. Close, commit failure, failed rollback and teardown failure MUST NOT remove unresolved recovery responsibility. A successful recovery admission may leave the marker until the following successful commit/rollback.

### TXN-604 — Recover from durable disk frontier

- **Level:** MUST
- **Status:** designed
- **Since:** 1.0
- **Code:** [AbstractResourceSession.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/node/AbstractResourceSession.java):`truncateToLastSuccessfullyCommittedRevisionIfCommitLockFileExists`; [FileChannelWriter.java](../bundles/sirix-core/src/main/java/io/sirix/io/filechannel/FileChannelWriter.java):`truncateTo`
- **Verified by:** [TwoCrashRecoveryTest.java](../bundles/sirix-core/src/test/java/io/sirix/crash/TwoCrashRecoveryTest.java); [InterruptedTruncationFrontierTest.java](../bundles/sirix-core/src/test/java/io/sirix/crash/InterruptedTruncationFrontierTest.java); [CrashRecoveryTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/CrashRecoveryTest.java); [CrashRecoveryOrderingTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/CrashRecoveryOrderingTest.java); [RevisionRecordDurabilityFrontierTest.java](../bundles/sirix-core/src/test/java/io/sirix/io/RevisionRecordDurabilityFrontierTest.java); [NodeTransactionAbortLifecycleTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/node/NodeTransactionAbortLifecycleTest.java):`postBeaconCleanupFailureRecoversPublishedRevision`; [UnknownReferenceSlotConformanceTest.java](../bundles/sirix-core/src/test/java/io/sirix/format/UnknownReferenceSlotConformanceTest.java):`recoveryRefusesAnUnknownSlot` **Planned:** RecoveryOutcomeConformance: complete durable N with stale beacon/session, staged incomplete record, unknown N both present and absent, sibling cache preservation, repeat recovery and crash during recovery; verify reported outcome before writer admission.
- **Evidence class:** code+test (source inspection); decided target has unverified implementation gaps
- **Gap/note:** Recovery now reads the verified durable uber beacon before truncation and resource-local cache/catalogue invalidation. MEMORY_MAPPED and FILE_CHANNEL with `-Dsirix.commit.preallocated=false` derive no logical frontier; they restore the second beacon copy before the first beacon that a process writes. Record-point authority remains unfinished under TXN-302; the outcome-reporting API and recovery after a failed barrier are owned by [TXN-705](#txn-705--unknown-durability-outcome-and-no-fsync-retry).

Recovery MUST determine the complete committed frontier from durable revision records and validated referenced data under TXN-302, reconcile beacons, and resolve an unknown candidate N as wholly present or absent. It MUST preserve every known committed N even if a beacon or session head is stale, and MUST NOT promote a merely staged record with incomplete durability evidence. It MUST truncate only uncommitted tails, invalidate later index catalogues, clear only this resource’s stale cache entries and publish the resolved frontier before admitting a new writer. It MUST read the revision root that it keeps before it cuts or repairs anything, and refuse the store unchanged when this version cannot read that root (FMT-227). The API MUST report whether the unknown candidate N committed after recovery.

In both commit profiles, once recovery accepts a complete frontier,
a subsequent interrupted append MUST leave at least that frontier readable, including each earlier
payload and its effective timestamp. This holds even if the accepted commit had no client
acknowledgement and the commit marker was lost. A writer MUST preserve a durable fallback before
risking the only beacon for that frontier.

### TXN-605 — Pending successor exemption

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [AbstractResourceSession.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/node/AbstractResourceSession.java):`createPageTransaction`
- **Verified by:** [AsyncCommitTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/AsyncCommitTest.java); [AsyncCommitFrontierOrderingTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/node/AsyncCommitFrontierOrderingTest.java)
- **Evidence class:** code+test (source inspection)
- **Gap/note:** Source/test mapping inspected; execution and full conformance remain to be established.

The explicitly constructed in-process successor based on a pending uber page MUST skip marker recovery while its predecessor hardens. Unrelated writer admissions MUST NOT use this exemption.

### TXN-606 — Failed recovery refuses admission

- **Level:** MUST
- **Status:** designed
- **Since:** 1.0
- **Code:** [AbstractResourceSession.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/node/AbstractResourceSession.java):`createPageTransaction`; [AbstractResourceSession.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/node/AbstractResourceSession.java):`truncateToLastSuccessfullyCommittedRevisionIfCommitLockFileExists`
- **Verified by:** [AbstractResourceSessionWriteFailureCleanupTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/node/AbstractResourceSessionWriteFailureCleanupTest.java); [NodeTransactionAbortLifecycleTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/node/NodeTransactionAbortLifecycleTest.java):`recoveryFailureRejectsAdmissionAndCanBeRetried`, `recoveryBackendOpenFailureNamesMarkerAndReleasesAdmission` **Planned:** RecoveryFailureConformance: backend open, root discovery, truncate, catalogue/cache and marker failures; fresh reopen revalidates durable evidence, preserves error/stage and never repeats a failed force to infer success.
- **Evidence class:** code+test (source inspection); decided target has unverified implementation gaps
- **Gap/note:** Recovery admission now closes temporary backend ownership on failure and retains recovery responsibility. NodeTransactionAbortLifecycleTest covers marker/open/truncate failure and retry; [TXN-705](#txn-705--unknown-durability-outcome-and-no-fsync-retry) owns the unknown-outcome API and its remaining limitations.

Failure at any recovery stage MUST refuse writer admission, identify the marker path and stage, close temporary backend ownership, release the admission permit only when no worker still owns it, and preserve recovery responsibility. A later eligible reopen MUST resume recovery idempotently from fresh durable evidence. This MUST NOT retry a failed fsync/force in the poisoned resource instance or bypass TXN-705; ordinary writer admission remains stopped while durability is unknown.

### TXN-607 — In-memory resources never write markers

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [NodeStorageEngineWriter.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/page/NodeStorageEngineWriter.java):`commitWritePages`; [AbstractResourceSession.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/node/AbstractResourceSession.java):`truncateToLastSuccessfullyCommittedRevisionIfCommitLockFileExists`; [RAMStorage.java](../bundles/sirix-core/src/main/java/io/sirix/io/ram/RAMStorage.java)
- **Verified by:** [RAMStorageTruncateToTest.java](../bundles/sirix-core/src/test/java/io/sirix/io/ram/RAMStorageTruncateToTest.java); [NodeTransactionAbortLifecycleTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/node/NodeTransactionAbortLifecycleTest.java):`inMemoryCommitFailureNeverCreatesRecoveryMarkersOrBlocksTheNextWriter`, `inMemoryRecoveryRequestNeverCreatesAMarkerOrPoisonsAdmission` **Planned:** InMemoryMarkerConformance: inject commit/rollback/close failures and reopen admission; assert no marker creation and no recovery wedge.
- **Evidence class:** code+test (source inspection)
- **Gap/note:** Commit, recovery and failure teardown now exclude non-durable storage from marker/guard creation. NodeTransactionAbortLifecycleTest covers failed in-memory commits and fresh writer admission; durable backends still reject unsupported recovery.

IN_MEMORY resources MUST NOT create the filesystem commit marker on commit, preflush, rollback, abort or teardown failure. No persistent-recovery obligation may make an in-memory resource permanently unwritable. This exemption MUST NOT permit a persistent backend to skip required recovery.

### TXN-608 — Marker creation failure obligation

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [AbstractResourceSession.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/node/AbstractResourceSession.java):`createPageTransaction`; [ResourceConfiguration.java](../bundles/sirix-core/src/main/java/io/sirix/access/ResourceConfiguration.java):`resourceUuid`
- **Verified by:** [NodeTransactionAbortLifecycleTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/node/NodeTransactionAbortLifecycleTest.java):`failedMarkerCreationSurvivesSessionClose`, `removedResourceCannotPoisonRecreatedResourceAtTheSamePath`; [DatabaseNotificationLifecycleTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/DatabaseNotificationLifecycleTest.java):`restoredBackupDoesNotInheritDeletedRecovery`
- **Evidence class:** code+test (source inspection)
- **Gap/note:** AbstractResourceSession now retains a process-local recovery obligation keyed by marker path and persisted resource identity. NodeTransactionAbortLifecycleTest covers failed marker creation/retry; DatabaseNotificationLifecycleTest covers deletion retirement. The obligation is not itself durable across process exit.

For a persistent resource, failed marker creation MUST retain a process-local recovery obligation tied to the resource’s persisted identity and path. The next admission MUST re-establish the marker and recover. Deleting/recreating the resource MUST NOT transfer the old obligation to its new identity. Successful removal through `Database.removeResource` MUST release its process-local obligation: restoring a clean backup at the same path, even with the same persisted identity, MUST admit a writer without recreating the deleted resource's recovery marker and MUST preserve the backed-up committed values.

### TXN-609 — Read admission does not perform tail recovery

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [AbstractResourceSession.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/node/AbstractResourceSession.java):`beginNodeReadOnlyTrx`; [AbstractResourceSession.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/node/AbstractResourceSession.java):`createPageTransaction`; [FileChannelReader.java](../bundles/sirix-core/src/main/java/io/sirix/io/filechannel/FileChannelReader.java):`readRevisionRootPage`
- **Verified by:** [CrashRecoveryTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/CrashRecoveryTest.java):`concurrentReader_survivesWriterCrashAndRecovery` **Planned:** ReadAdmissionRecoveryConformance: marker plus unreachable tail; assert unchanged tail size and marker on reads, then repaired state on writer admission.
- **Evidence class:** code+test (source inspection)
- **Gap/note:** Source/test mapping inspected; execution and full conformance remain to be established.

Opening an existing committed resource for a read MUST NOT run writer-tail truncation or remove its marker. Reads MUST remain within the selected committed frontier. This does not forbid checksum-validated revision-record salvage or the separately specified proven-empty bootstrap recovery.

### TXN-610 — Unreachable tails are not committed data

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [FileChannelWriter.java](../bundles/sirix-core/src/main/java/io/sirix/io/filechannel/FileChannelWriter.java):`initFrontiersIfNeeded`; [FileChannelWriter.java](../bundles/sirix-core/src/main/java/io/sirix/io/filechannel/FileChannelWriter.java):`adoptCachedDataFrontier`
- **Verified by:** [CrashRecoveryTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/CrashRecoveryTest.java):`tornWriteWithoutMarker_lastCommittedRevisionStillReadable`; [PreallocatedCommitTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/PreallocatedCommitTest.java); [RevisionRecordDurabilityFrontierTest.java](../bundles/sirix-core/src/test/java/io/sirix/io/RevisionRecordDurabilityFrontierTest.java)
- **Evidence class:** code+test (source inspection)
- **Gap/note:** Source/test mapping inspected; execution and full conformance remain to be established.

Reads MUST ignore bytes beyond the selected durable frontier. A writer MUST derive its reusable frontier from validated committed metadata, not physical preallocated file length, and MUST NOT reuse offsets while stale cache identities can address abandoned writes.

### TXN-611 — Interrupted bootstrap

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [InterruptedFirstCommitRecovery.java](../bundles/sirix-core/src/main/java/io/sirix/io/InterruptedFirstCommitRecovery.java)
- **Verified by:** [InterruptedFirstCommitRecoveryTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/InterruptedFirstCommitRecoveryTest.java); [InterruptedFirstCommitRecoveryStoreFeaturesTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/InterruptedFirstCommitRecoveryStoreFeaturesTest.java)
- **Evidence class:** code+test (source inspection)
- **Gap/note:** Source/test mapping inspected; execution and full conformance remain to be established.

Automatic empty rebootstrap MUST occur only when the files prove no committed revision exists. A lost revisions file beside committed data, zeroed committed superblock, invalid beacon or unsupported feature MUST fail rather than erase possible committed history.

### TXN-612 — Derived frontier recovery

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [DerivedIndexMaintainer.java](../bundles/sirix-core/src/main/java/io/sirix/index/aggregate/DerivedIndexMaintainer.java)
- **Verified by:** [DerivedIndexCrashRecoveryTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/aggregate/DerivedIndexCrashRecoveryTest.java):`restartsAtDurableDerivedFrontier`; [DerivedRevisionMappingTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/aggregate/DerivedRevisionMappingTest.java); [DerivedIndexMaintainerTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/aggregate/DerivedIndexMaintainerTest.java):`backwardsClockKeepsDerivedMappingsValidAndMaintenanceUsable`, `summaryFoldsUseTheirOwnTimelineAfterClockRegression`
- **Evidence class:** code+test (source inspection)
- **Gap/note:** Crash suite is opt-in. Full cross-resource atomicity is not promised; source/derived revision mapping carries the relationship.

A derived resource MUST recover its own durable state and source-revision mapping, then catch up from the source’s durable frontier. Derived batch publications, aggregate folds and summary folds MUST assign commit timestamps from the derived timeline’s own clock and predecessor under TXN-310. They MUST NOT forward a source or previously effective timestamp as custom input: effective timestamps can legitimately exceed a regressed wall clock. Source-revision mappings MUST retain the source root’s exact effective microsecond timestamp for validation; a backward clock step MUST NOT poison maintenance. Source revision numbers and derived revision numbers MUST NOT be assumed numerically equal. A crash between source and derived publication MUST leave a recoverable source of truth.

### TXN-613 — Backups include derived resources

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [BackupManager.java](../bundles/sirix-core/src/main/java/io/sirix/backup/BackupManager.java):`backupDatabase`, `copyPinned`, `restoreDatabase`, `verifyDerivedResource`; [BackupSnapshot.java](../bundles/sirix-core/src/main/java/io/sirix/backup/BackupSnapshot.java):`captureDerived`; [DerivedIndexMaintainer.java](../bundles/sirix-core/src/main/java/io/sirix/index/aggregate/DerivedIndexMaintainer.java):`tryLockHistory`; [LocalDatabase.java](../bundles/sirix-core/src/main/java/io/sirix/access/LocalDatabase.java):`listResources`
- **Verified by:** [BackupBeforeFirstMaintenanceTest.java](../bundles/sirix-core/src/test/java/io/sirix/backup/BackupBeforeFirstMaintenanceTest.java) (a backup before the first pass of the maintenance); [BackupDerivedResourceTest.java](../bundles/sirix-core/src/test/java/io/sirix/backup/BackupDerivedResourceTest.java):`backupCopiesAndRestoreVerifiesTheDerivedResource`, `restoreRefusesATruncatedDerivedResource`, `restoreRefusesDerivedStoresWithZeroedBeacons`, `backupRefusesWhileDerivedMaintenanceCannotQuiesce`, `backupReservesIdsForRebuiltDerivedResources`, `backupRefusesAPendingDerivedRewind`, `restoreRefusesDerivedMappingsBeyondTheSourceHead`, `restoreRefusesDamagedDerivedRestartMetadata`, `restoreRefusesIncompleteDerivedStructure`, `backupRetriesACleanedTargetAfterHistoryReissue`, `interruptedBackupPreservesInterruptionAndCanBeRetried`, `interruptedCopyReleasesOwnershipEvenWhenTargetCleanupFails`, `completedCopyPreservesInterruption`; [BackupRestoreTemporalAggregateTest.java](../bundles/sirix-query/src/test/java/io/sirix/query/BackupRestoreTemporalAggregateTest.java):`aRestoredBackupStillServesTheTemporalAggregateIndex`; [BackupRestoreTest.java](../bundles/sirix-core/src/test/java/io/sirix/backup/BackupRestoreTest.java); [DerivedRevisionMappingTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/aggregate/DerivedRevisionMappingTest.java) [BackupStartSnapshotConformanceTest.java](../bundles/sirix-core/src/test/java/io/sirix/backup/BackupStartSnapshotConformanceTest.java):`derivedStateIsCopiedAtItsPinnedHead` (source and derived revisions advancing during the copy) **Planned:** DerivedBackupConformance: compare queries before and after catch-up across versions of the derived store.
- **CI regressions:** [BackupPressureHandlerTest.java](../bundles/sirix-core/src/test/java/io/sirix/cache/BackupPressureHandlerTest.java) checks pressure eviction after backup, restore and failed restore, and while verification caches are open. CLI `BackupTest.reportsEveryDerivedResource` checks the reported derived resources in quiet and verbose modes. [StorageEngineReaderContractTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/page/StorageEngineReaderContractTest.java) checks JSON/XML reader bounds and reclamation after close. [ToolReaderOwnershipTest.java](../bundles/sirix-core/src/test/java/io/sirix/io/ToolReaderOwnershipTest.java) checks actual file-handle ownership on Linux after acquisition, handler-factory and revision-validation failures. `DerivedRevisionMappingTest.backupValidationBoundsEveryMappingIncludingThoseBeyondTheFrontier` checks empty views and mapping/source-head boundaries. `DerivedRevisionMappingTest.backupValidationRefusesAFrontierWithoutItsDurableMapping` checks an orphaned restart frontier; `ResourceConfigurationTest.toolResourceReadDoesNotSeedDatabaseMetadataForAReplacementCopy` checks replacement metadata with unchanged file attributes.
- **Evidence class:** code+test (source inspection)
- **Gap/note:** Implemented: each backed-up resource's hidden `$derived` sibling is copied with it, under the maintainer's history lock rather than its (permanently held) writer semaphore, and a store whose maintenance does not quiesce within the writer-lock timeout is refused instead of copied mid-build. Restore verifies the derived resources first — a visible resource's open installs the maintainer, which rebuilds a derived store it cannot read — and reports them in `BackupSummary.derivedResources()`. Source and derived heads are captured at the common start instant of TXN-614: while every source writer is held, backup refuses a pending derived rewind, and it validates the copied derived frontier and mappings against the pinned source head. Restore repeats these checks through a non-rebuilding tool open before any source session opens.

For resources included under TXN-615 clause 10, backup MUST copy hidden `$derived` resources as well as visible resources from the pinned start snapshot in TXN-614, including settings, catalogues, revision files and source-revision mapping through each pinned head. It MUST omit transient lock/log/temp files. The copied derived source-frontier mapping MUST NOT refer beyond the pinned copied source head. The target database's next resource ID MUST exceed every copied resource ID, including hidden siblings created or rebuilt after database metadata was copied. Backup MUST refuse a pending derived rewind under the source writer lock and derived history lock. Whether a rewind is pending is decided before the companion is pinned. If its maintenance has not looked at it since the database was opened, the backup MUST look itself, and carry the rewind out unless somebody still reads what has to go. A refused or interrupted backup MUST release its acquired source and derived locks so maintenance and a later backup can proceed. Interruption while awaiting derived quiescence MUST remain deferred through writer, session, database and partial-target cleanup, even when cleanup fails, and MUST be restored once at the outer backup boundary. The backup MUST release its database handle so closing the remaining application handles releases database ownership. Restore MUST validate derived directory structure and durable frontier/mapping metadata through a non-rebuilding open before opening any source session, and MUST reject mappings beyond the copied source head. Verification MUST require a committed beacon for an existing nonempty store; readable revision-0 records and pages MUST NOT make a bootstrap probe acceptable when the committed beacon slots are missing. A verification open MUST read only the current on-disk bytes at the copied path, with private revision metadata and page caches, and MUST leave no path- or database-identity-keyed verification state behind on success or failure. Reusing a cleaned target for a later copy MUST NOT reuse an earlier copy's revision offsets, hashes, revision index or superblock-validation result. Temporary verification caches MUST remain isolated from live caches and MUST NOT replace the process-wide allocator-pressure handler during construction, use or close, including verification failure. Restore MUST preserve the copied derived state and permit normal catch-up; silently omitting derived resources or copying a later head is not conforming.

### TXN-614 — Backup start snapshot and fail-fast resource drop

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [BackupManager.java](../bundles/sirix-core/src/main/java/io/sirix/backup/BackupManager.java):`backupDatabase`; [BackupSnapshot.java](../bundles/sirix-core/src/main/java/io/sirix/backup/BackupSnapshot.java):`start`; [BackupPins.java](../bundles/sirix-core/src/main/java/io/sirix/access/BackupPins.java):`pinCurrentResources`; [BackupPinRegistry.java](../bundles/sirix-core/src/main/java/io/sirix/access/BackupPinRegistry.java):`isPinned`, `beginDatabaseRemoval`; [PinnedRevisionFiles.java](../bundles/sirix-core/src/main/java/io/sirix/io/filechannel/PinnedRevisionFiles.java):`capture`, `copyTo`; [LocalDatabase.java](../bundles/sirix-core/src/main/java/io/sirix/access/LocalDatabase.java):`pinPersistentResources`, `removeResource`, `beginResourceReplacement`; [Databases.java](../bundles/sirix-core/src/main/java/io/sirix/access/Databases.java):`removeDatabase`
- **Verified by:** [UnfinishedRestoreTest.java](../bundles/sirix-core/src/test/java/io/sirix/backup/UnfinishedRestoreTest.java) (clause 7); [BackupStartSnapshotConformanceTest.java](../bundles/sirix-core/src/test/java/io/sirix/backup/BackupStartSnapshotConformanceTest.java); [BackupStartSnapshotPropertyTest.java](../bundles/sirix-core/src/test/java/io/sirix/backup/BackupStartSnapshotPropertyTest.java); [BackupRestoreTest.java](../bundles/sirix-core/src/test/java/io/sirix/backup/BackupRestoreTest.java); [BackupOfHistoriesTest.java](../bundles/sirix-core/src/test/java/io/sirix/backup/BackupOfHistoriesTest.java) (every index kind, the value page and the derived resource, under commits); [KilledBackupTest.java](../bundles/sirix-core/src/test/java/io/sirix/backup/KilledBackupTest.java) (the process is killed)
- **Evidence class:** code+test (local execution)
- **Gap/note:** The pins and the refusals are process-local, as clause 6 says. An idle or slow backup keeps truncation below its pins refused for as long as it runs.

At backup start, subject to TXN-615 clause 10, backup MUST pin the set of resources and each resource’s current committed revision and MUST copy exactly that set at those pinned revisions. Resources created after the start MUST NOT enter the backup; commits after the start MUST NOT advance a copied head. Pins MUST keep the selected immutable revision data available until copying finishes or fails. Dropping a resource in any running backup’s pinned set MUST fail immediately with a clear "backup in progress" error, without waiting or changing anything. Snapshot capture and resource create/drop admission MUST be coordinated to avoid a membership race. Completion/failure MUST release only that backup’s pins; another active backup’s pins remain effective.

1. **Start instant.** The start is one instant at which the backup holds the writer lock of every
   pinned resource and no other persistent resource exists. The backup lists and pins resources
   under the database's create/drop admission monitor, acquires the writers of those it added, and
   repeats until a listing adds nothing; that last listing is the start. Everything committed or
   created before it is in the backup, everything after it is not. The writers are released once the
   heads are captured, before the first file is copied, so commits proceed during the copy. A writer
   that stays open beyond the writer-lock timeout still fails the backup. Starts of the same
   database run one after another; their copies may overlap.
2. **Who holds the pins, and for how long.** The open database instance holds them, per backup:
   dropping is refused while at least one backup pins the name. A backup releases its own pins once,
   after its copy has finished or failed and its sessions are closed. A resource is pinned from the
   listing that selects it, so a drop during the start is refused as well. The hidden `$derived`
   sibling is covered by its source's pin.
3. **What a drop is.** Removing a pinned resource, replacing it (TXN-405) and removing its database
   all destroy pinned revisions; each MUST be refused with the "backup in progress" error before it
   waits, closes a session or changes a file, and be checked again where it takes effect. The
   refusal precedes the decision of a request policy on the removal's writer and the comparison of a
   conditional publish (TXN-405): neither can allow the drop, and neither is evaluated. A backup
   that starts after the removal of its database was admitted fails. Resources a backup does not pin,
   IN_MEMORY ones included, can be dropped.
4. **Pinned data.** A committed revision's bytes never change and later commits only append, so the
   copy takes the page store up to the end of the pinned revision root and the revision records up to
   the pinned revision. A commit writes its root last, so everything the revision refers to lies
   before that end: records, every index, the value page with its symbol tables and dictionaries
   (FMT-274), and the older fragments with their checksums (FMT-249). What is replaced in place (the superblock and beacon region, and the
   resource settings with the policy of CONF-109) is captured at the start. Index catalogues and update-diff sidecars of later
   revisions, spill files and other runtime files are not copied. The backup keeps a read-only
   transaction open at each pinned head until it ends. It is a reader like any other, so TXN-404
   decides about truncation, and there is no second rule: a truncation below the pin MUST be refused
   with `SirixRevisionInUseException` and change nothing, one down to the pin or above it is
   admitted, and the backup is exact in both cases. After copying a resource the backup MUST still
   verify that the source holds the pinned revision record and fail otherwise: a history cut below
   its pin by anything this process does not control never becomes a backup that claims the pinned
   revision.
5. **Derived state.** For each source with a `$derived` sibling at the start, the sibling's current
   committed revision is pinned under its history lock while the source's writer is held, so its
   mapping never exceeds the source's pinned head (TXN-613). A sibling created later is not copied.
6. **Not covered.** Another process: it cannot open the database while its owner runs (TXN-101), and
   files it changes behind the owner's back are outside this guarantee, as are cold file copies. A
   crash ends the backup and its pins, which are never persisted.
7. **Unfinished target.** A backup or restore whose process ends before it returns cannot clean up.
   Its target MUST NOT pass for a database, because resources could be missing from it without a
   sign: the database settings, without which a directory is refused as a database, enter the target
   last, once everything else in it is durable, with the final resource-id counter and, for a
   restore, after every resource has its fresh incarnation id (FMT-209). Both write them durably under
   another name and rename them, since a power loss may leave a new name without its contents.

### TXN-615 — In-memory state lives with the open database

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [RAMStorage.java](../bundles/sirix-core/src/main/java/io/sirix/io/ram/RAMStorage.java); [InMemoryResources.java](../bundles/sirix-core/src/main/java/io/sirix/access/InMemoryResources.java); [LocalDatabase.java](../bundles/sirix-core/src/main/java/io/sirix/access/LocalDatabase.java):`close`, `retireInMemoryLeftovers`, `createResource`, `removeResource`, `listResources`, `existsResource`, `beginResourceSession`; [Databases.java](../bundles/sirix-core/src/main/java/io/sirix/access/Databases.java):`openDatabase`, `releaseDatabase`; [DatabaseHandle.java](../bundles/sirix-core/src/main/java/io/sirix/access/DatabaseHandle.java):`close`; [BackupManager.java](../bundles/sirix-core/src/main/java/io/sirix/backup/BackupManager.java):`backupDatabase`, `restoreDatabase`
- **Verified by:** [RAMStorageCommittedRevisionTest.java](../bundles/sirix-core/src/test/java/io/sirix/io/ram/RAMStorageCommittedRevisionTest.java) (AC1); [LocalDatabaseInMemoryLifetimeTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/LocalDatabaseInMemoryLifetimeTest.java) (AC2, AC3, AC4 except its token bullet, AC5, AC8, AC9, AC11); [DatabasesInMemoryLifetimeTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/DatabasesInMemoryLifetimeTest.java) (AC6, AC7, AC12, AC15); [InMemoryLifetimeForkedJvmTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/InMemoryLifetimeForkedJvmTest.java) (AC10, AC13); [BackupManagerInMemoryResourcesTest.java](../bundles/sirix-core/src/test/java/io/sirix/backup/BackupManagerInMemoryResourcesTest.java) (AC14); all JSON and XML. **Planned:** AC4's token bullet; the check it needs (FMT-209, TXN-311, JAPI-111) exists.
- **CI regressions:** `DatabasesInMemoryLifetimeTest.repeatedCloseFinishesOnlyTheEndedInstancesCleanup` checks direct/facade retries and newer-instance isolation; `RAMStorageContractTest` checks retained-provider discard, unknown-key boundaries and a budget of 8 KiB allocated per small revision across staging/publication; `InMemoryResourcesTest` checks unknown and tombstone classification; CLI `BackupTest` checks omitted-resource output in quiet and verbose modes.
- **Review regressions:** TXN-615 clauses 3 and 5 cover filesystem-valid resource names up to 220 characters, on close and removal, in `LocalDatabaseInMemoryLifetimeTest.longResourceNamesAreRetiredAndReusable`; clause 7 covers a successful rename followed by failed deletion in `DatabasesInMemoryLifetimeTest.failedTombstoneDeletionStillEndsTheInstance`; clause 10 covers incomplete tombstones in backup and restore in `BackupManagerInMemoryResourcesTest.incompleteTombstonesDoNotBlockBackupOrRestore`. The existing RAM storage contract and committed-revision tests cover caller ownership across scratch reuse.
- **Evidence class:** code+test (source inspection). AC10 and AC13 run forked JVMs; AC12 needs POSIX permissions and a non-root user and is skipped elsewhere, which is not evidence (CONV-102).
- **Gap/note:** Maintainer decisions of 20 November 2026: lifetime; ownership option 1 of the IN_MEMORY design comparison; backups exclude IN_MEMORY resources (call B, option 1).
  - Implemented: committed state lives in the open instance and its final close discards it.
  - Leftovers are removed at close and at the next open. A resource directory is retired by renaming it to `$retired-<uuid>` before deleting it, so a failure never leaves an unprovable half-deleted directory. The tombstone length is independent of the original name. A successful rename frees the name even if deletion fails; final close still reports the remaining tombstone. Resource names containing `$retired-` are therefore reserved.
  - A failed session teardown keeps the instance for a retry; a failure only in removing leftovers ends it.
  - Backups skip IN_MEMORY resources and list them.
  - A failed initial directory scan remains pending. TXN-405 recovery must also scan that directory,
    so database opening fails before returning a handle while it is unreadable. Reopening retries
    discovery and recovery before opening, listing, existence checks or creation can be admitted;
    no new RAM state is admitted before the scan succeeds.
  - Source settings remain proof until the derived sibling leaves its original name, including
    removal and hidden-name creation retries. Retaining settings never retains cached source content.
  - Review regressions: `failedForcedRemovalReleasesAdmission` covers AC9/AC12's ended-instance
    release; `InMemoryLifetimeForkedJvmTest.failedInitialScanIsRetriedBeforeResourceAdmission` covers
    clause 6 after abrupt exit, and
    `DatabasesInMemoryLifetimeTest.pendingInitialScanBlocksAdmissionUntilDiscoverySucceeds`
    covers refusal and recovery at each admission path in-process; `derivedLeftoversAreRetiredBeforeSourceNameReuse` covers clauses 7/8 using persisted
    source/derived directory fixtures with denied deletion. Missing cache-release behavior on the
    retained-proof branch has no direct public cache-inspection oracle and is reviewed at the shared
    discard boundary; this round adds no internal-cache test.
  - Provisional RAM revision roots remain separate from committed records and the timestamp index.
    Uber-beacon publication adds each committed revision exactly once; failed catalogue persistence
    followed by rollback/retry never contributes a timestamp entry (TXN-503, VER-202).
    `RAMStorageCommittedRevisionTest.failedCommitDoesNotPublishATimestampEntry` checks exact,
    between-commit and future timestamps, historical content and absent revision 3 for JSON/XML.
  - A known path remains pending unless `Files.notExists` proves absence, including when the
    resources directory can be listed but not traversed. The POSIX regression is
    `DatabasesInMemoryLifetimeTest.failedTraversalRemainsPendingUntilRepeatedClose` (clause 7).
  - Resource identities remembered at session creation release known RAM caches after successful
    teardown even when filesystem discovery fails. Registry removal also clears the retired RAM
    store, so retaining a closed session does not retain its committed bytes (AC13).
  - Resource removal uses remembered RAM ownership, including a derived sibling's remembered
    source, even if persisted settings become unreadable. Unremembered directories still require
    readable settings as proof. `knownOwnershipSurvivesUnreadableSettings` checks failed-rename
    proof retention for sources and derived siblings; `unreadableSettingsRemovalReleasesMemory`
    reuses a name while retaining closed sessions under the AC13 heap bound (clauses 6/7/8).
  - Logical discard removes both name/ID mappings, including failed renames and retained source
    proof (`discardedHiddenResourcesHaveNoNameOrId`, clauses 5/7/8).
  - Ended instances retain only exact pending cleanup paths and their original proof UUIDs.
    Repeated close retries these paths under lifecycle admission without scanning or discarding
    newer state (`repeatedCloseRetriesOnlyRemainingCleanup`, `oldClosePreservesANewerResource`).
    Original names are renamed before deletion and derived originals retire before their proof.
  - REST opens and closes a handle per request, and its delete route closes every handle in the process. Either can perform the final close of IN_MEMORY state an embedded user created.

Storage type is chosen per resource, so one database MAY hold IN_MEMORY resources alongside
FILE_CHANNEL or MEMORY_MAPPED resources. This requirement governs only the IN_MEMORY resources
and the state derived from them (clause 8). Persistent resources in the same database keep their
committed revisions and follow TXN-302 unchanged. The committed state of an IN_MEMORY resource
consists of its revisions, its name, its settings and its index definitions. It MUST belong to
the open database instance that holds it, in the process that opened it:

1. **Open database.** While the instance is open, every revision committed on the resource
   MUST stay visible to every later writer, read-only transaction and resource session of that
   instance. This holds through every handle, whether or not other sessions were open in
   between, including after every resource session was closed (TXN-201, TXN-204, VER-101).
   Uncommitted changes stay private (TXN-202).
2. **Handles and threads.** All handles opened on the same database in the owner process share
   one instance and its ownership (TXN-101). Paths that resolve to the same real directory
   (relative paths, `..` segments, symbolic links) MUST reach the same instance and state.
   Closing a handle while another handle to the instance is open MUST NOT discard anything
   (JAPI-103). A database handle and a resource session MAY be shared by several threads, each
   using its own transactions (JAPI-104).
3. **Final close.** The instance closes when its last handle closes. A handle that is never
   closed keeps the instance, and its IN_MEMORY state, open until the process exits. That close
   MUST first tear down its sessions and transactions; a transaction with uncommitted changes is
   aborted, never committed (TXN-505). Then, while it still holds the database's admission, the
   close MUST:
   - discard the committed state of every IN_MEMORY resource of the instance;
   - remove its on-disk footprint: the resource directory (including `ressetting.obj`,
     `indexes/` and `update-operations/`) and its derived state (clause 8).

   Afterwards Sirix MUST retain no reference to that state, so its memory is reclaimable.
   Persistent resources, other than the derived state of clause 8, are untouched.
4. **Close racing an open.** An open of the same database that arrives while the final close
   is in progress MUST NOT observe a partly discarded state. It MUST either complete against the
   closing instance before teardown starts (and then keep it open), or wait and be admitted to a
   new instance only after the discard finished.
5. **Reopen.** A database opened after its instance closed MUST NOT contain the former IN_MEMORY
   resources:
   - They MUST be absent from resource listing and existence checks.
   - Opening one by name MUST fail with `SirixUsageException`, as for a name that never existed.
   - Opening the database itself is not an error, and an all-IN_MEMORY database opens with no
     resources.
   - Creating a resource under a former name MUST succeed. The new resource starts at bootstrap
     revision 0 with no content and a fresh incarnation id (FMT-209), so tokens and cached state
     of the former resource never apply to it (TXN-311).
6. **Abrupt end.** The same holds when the process ends without closing the database. A later
   process MUST treat any directories or settings the former IN_MEMORY resources left behind as
   absent, and MUST NOT expose them as resources without revisions. Reserved retirement names
   containing `$retired-` identify tombstones, not resources, and do not require readable settings.
   For other names, before hiding or removing leftovers, it MUST verify from readable persisted
   settings that they belong to an IN_MEMORY resource or its derived state (clause 8). Leftovers
   whose settings are missing, empty or unreadable MUST be treated as a persistent resource under
   TXN-611, and never removed by this cleanup. No other persistent resource may be hidden or
   removed by it.
7. **Failed cleanup.** This clause extends TXN-503's teardown rule to the final database close.
   - If tearing down sessions and transactions fails, the close MUST throw that failure and discard
     nothing. The instance stays open, owned and complete, and a retry completes only the
     remaining work (TXN-101, TXN-503).
   - Once teardown has succeeded, the IN_MEMORY state MUST be discarded and its memory released,
     even if removing its on-disk footprint fails. That close MUST nevertheless end the instance
     and release the admission, and a later open MUST create a new instance. It throws the first
     failure, with later ones suppressed.
   - Leftovers of a failed removal are treated as in 6. The next open or a repeated close
     completes only the remaining cleanup, and the name remains reusable.
   - Memory reachable from a fenced worker (TXN-504) MUST NOT be released until that worker has
     stopped.
8. **Removal and derived state.** Removing an IN_MEMORY resource from an open database MUST
   discard its committed state and on-disk footprint at once. It is subject to the same
   open-session precondition as removing a persistent resource. A TXN-614 backup pin never
   covers it (clause 10).
   A resource later created under that name follows 5. Removing an open database
   (`Databases.removeDatabase`) MUST close its instance as in 3 before it removes it.

   State derived from an IN_MEMORY resource, including update-diff sidecars and the derived
   index resource built from it, belongs to that resource regardless of its own storage type. It
   MUST be removed when the source's state is discarded (clauses 3, 5 and 8), and MUST NOT
   reappear under a later resource of the same name. A derived resource is identified by its
   reserved name and its recorded source, never by its own storage type. Clauses 3 and 6 protect
   persistent resources other than these.
9. **No durability.** IN_MEMORY state is never visible to another process. A second process
   cannot open the database while the owner holds it (TXN-101, `SirixDatabaseLockException`).
   It has no durability. The TXN-302 exemption and TXN-607 are unchanged.
10. **Backup.** A backup (TXN-613, TXN-614) MUST skip every IN_MEMORY resource and its derived
    state (clause 8). Its pinned set contains only persistent resources.
    The backup's result MUST list each skipped IN_MEMORY resource by name
    as not backed up. A restore MUST never create an IN_MEMORY resource or its derived state.

Acceptance criteria, each observable through the public API, for JSON and XML:

- AC1 (#1463 oracle): in an open database, insert and commit, then close the writer. Open
  another writer, a read-only transaction, and a new resource session after closing every
  session. Each sees the committed node and value, and every earlier revision reads unchanged.
- AC2 (handles): with two handles open, commit through one. Close the handles in both orders.
  After the first close, a new session through the remaining handle sees the committed
  revision. After the second close, AC4 holds.
- AC3 (threads): two threads share one handle and one resource session, each with its own
  transaction. One commits while the other holds a reader on the earlier revision. The reader
  keeps its revision, and a reader opened afterwards sees the commit.
- AC4 (reopen): commit, close the last handle, then reopen.
  - The IN_MEMORY resource is absent from `listResources()` and `existsResource`.
  - `beginResourceSession` with its name fails with `SirixUsageException`.
  - After opening a session on every resource `listResources()` returns,
    `getResourceID(formerName)` throws `SirixUsageException`.
  - `createResource` with the name succeeds, and the new resource reports revision 0 with no
    content.
  - **Planned**, and no longer blocked: a token (ETag/incarnation) from the former resource is
    rejected by the new one. FMT-209, TXN-311 and JAPI-111 are implemented; the case is not
    written.
- AC5 (mixed database): the database holds one FILE_CHANNEL and one IN_MEMORY resource. Before
  final close, both are listed and readable. After reopen, the FILE_CHANNEL resource is listed,
  reads all its revisions, and `getResourceID` returns its ID once a session on it is opened. The
  IN_MEMORY resource meets AC4.
- AC6 (alias paths, regression guard): open the database through two path spellings of the same
  directory (a relative path, or one with a `..` segment or a symbolic link). Each sees the
  other's commits. Closing both discards the state as in AC4.
- AC7 (close racing open): repeatedly run the final close on one thread and an open of the same
  database on another, without an internal hook. Every open sees either all committed revisions
  or AC4's empty state. None sees a partial state or fails with an internal error. The two
  admissible branches of clause 4 are not distinguished from outside.
- AC8 (dirty transaction at close): close the last handle while a writer with uncommitted
  changes is open, then reopen. The result meets AC4, and nothing uncommitted was committed.
- AC9 (removal):
  - `removeResource` of a committed IN_MEMORY resource in an open database (no sessions open),
    then create the same name: revision 0, no content.
  - With a session open, removal is refused, as for a persistent resource.
  - `Databases.removeDatabase` with handles open, then create and open a database at the same
    path: empty.
- AC10 (abrupt end, forked JVM): a child JVM creates a database holding a committed IN_MEMORY
  resource and a committed FILE_CHANNEL resource, then exits without closing. A fresh JVM opening
  the directory meets AC5. The FILE_CHANNEL resource and its files are intact.
- AC11 (leftover verification): a resource directory whose settings file is missing, empty or
  unreadable, and a FILE_CHANNEL resource whose data files are empty, are never hidden or
  removed by the cleanup of clause 6.
- AC12 (failed cleanup and retry; POSIX, non-root): make an IN_MEMORY resource's directory
  undeletable, then close the last handle.
  - Close throws the cleanup failure, the old handle reports itself closed, and the committed
    state is gone.
  - A later open creates a new instance (it does not rejoin the failed one), and the resource is
    absent there.
  - After the directory becomes deletable again, the name can be created at revision 0.
  - If another process holds database ownership, a repeated close of the ended instance throws
    `SirixDatabaseLockException` without deleting its pending original directory or tombstone.
    After that owner releases the lock, repeated close removes the leftover and becomes idempotent
    (TXN-101). `DatabaseOwnershipTest.repeatedCloseRespectsAnotherProcessesOwnership` checks both
    representations for JSON and XML with a real child-process lock holder.
- AC15 (failed teardown; clause 7): make session teardown fail once at the final close.
  - The close throws, and the handle stays open.
  - An open that rejoins the instance sees every committed revision.
  - After user sessions drain, a failed backend teardown leaves the rejoined instance able
    to admit writers and deliver their pre/post-commit hooks (TXN-801, TXN-802, TXN-803).
  - A retried close succeeds, and the next reopen holds no former IN_MEMORY resource.
- AC13 (memory released at close; forked JVM with a small heap): in a child JVM whose heap
  cannot hold the IN_MEMORY state of many databases at once, repeatedly open a database, create
  an IN_MEMORY resource, commit content of a sizeable fraction of that heap, and close the
  database. The loop completes without OutOfMemoryError. In a second child with the same heap,
  an otherwise identical loop that keeps every database open fails with OutOfMemoryError, which
  proves the bound bites. A third child with the same heap keeps one database open and
  repeatedly creates, fills and removes an IN_MEMORY resource under a new name. Its loop also
  completes (clause 8). The children isolate the failure from the shared test JVM.
- AC14 (backup): back up a mixed database holding a committed FILE_CHANNEL and a committed
  IN_MEMORY resource, then restore it to a new location and open it.
  - The backup's result lists the IN_MEMORY resource as not backed up.
  - The restored FILE_CHANNEL resource is complete: every revision reads as in the source.
  - The IN_MEMORY name is absent there, as in AC4.

### TXN-616 — Directory-entry durability

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [DurableFiles.java](../bundles/sirix-core/src/main/java/io/sirix/io/DurableFiles.java); [WindowsDirectoryBarriers.java](../bundles/sirix-core/src/main/java/io/sirix/io/WindowsDirectoryBarriers.java); [NodeStorageEngineWriter.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/page/NodeStorageEngineWriter.java):`serializeIndexDefinitions`; [DatabaseConfiguration.java](../bundles/sirix-core/src/main/java/io/sirix/access/DatabaseConfiguration.java):`serialize`; [ResourceConfiguration.java](../bundles/sirix-core/src/main/java/io/sirix/access/ResourceConfiguration.java):`serialize`; [LocalDatabase.java](../bundles/sirix-core/src/main/java/io/sirix/access/LocalDatabase.java):`createResource`, `removeResource`; [Databases.java](../bundles/sirix-core/src/main/java/io/sirix/access/Databases.java):`createDatabase`, `removeDatabase`; [FileChannelStorage.java](../bundles/sirix-core/src/main/java/io/sirix/io/filechannel/FileChannelStorage.java); [MMStorage.java](../bundles/sirix-core/src/main/java/io/sirix/io/memorymapped/MMStorage.java); [BackupManager.java](../bundles/sirix-core/src/main/java/io/sirix/backup/BackupManager.java):`backupDatabase`, `restoreDatabase`
- **Verified by:** [ResourceRemovalCrashTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/ResourceRemovalCrashTest.java) (a resource and its companion, a crash after each barrier and a failure of each rename); [DirectoryEntryDurabilityTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/DirectoryEntryDurabilityTest.java) (crash survival and failed-publication retries, both persistent backends where a resource is involved, through [DirectoryCrashModel.java](../bundles/sirix-core/src/test/java/io/sirix/crash/DirectoryCrashModel.java)); [DurableFilesTest.java](../bundles/sirix-core/src/test/java/io/sirix/io/DurableFilesTest.java) (the platform barrier and its failure contract, run on the Linux, macOS and Windows lanes); [PosixDirectoryBarriersTest.java](../bundles/sirix-core/src/test/java/io/sirix/io/PosixDirectoryBarriersTest.java) (clause 1: the force of a read-only directory channel, and of the shared directory of a sibling rename); [WindowsDirectoryBarriersTest.java](../bundles/sirix-core/src/test/java/io/sirix/io/WindowsDirectoryBarriersTest.java) (clause 3 through a fake kernel32, on every platform)
- **Evidence class:** code+test (source inspection)
- **Gap/note:** Maintainer decisions of 26 November 2026 (D1 to D5 of the design review) chose the table below: the marker, its removal, IN_MEMORY tombstone renames, diff sidecars and catalogue deletions need no barrier, removal goes through a durable tombstone, backups and restores are durable on return, and a rejected barrier fails. All thirteen crash cases failed on the baseline before the fix. The crash model needs file keys, so it skips on Windows; there the platform test is the evidence, and the Windows downcalls are registered for the native image without a Windows native-image lane. The model also governs the contents of settings, keysets, catalogues and backup copies, which keep only what their last force wrote; the storage files are forced through their own channels and stay outside it. One directory barrier measured about 0.5 ms on the reference NVMe ext4 host, the same order as one data force, so the table keeps barriers off every commit that does not write a catalogue. The FMT-209 settings publisher, not yet merged, carries a private directory force that skips Windows; it switches to `DurableFiles`. Status stays `partial` until the default lanes record a pass (CONV-102).

A guarantee that an operation makes a file durable MUST include the file's name in its directory. Creating, renaming over or removing a name that recovery or a later open relies on MUST be followed by a directory barrier on the parent directory before the durability point the table below states for that site. A content force of the file alone MUST NOT be treated as making a new or renamed name durable.

The directory barrier per platform:

1. Linux and other POSIX systems: force the parent directory (fsync of a directory descriptor).
2. macOS: the full-device flush (`F_FULLFSYNC`) on the parent directory, the same flush data forces use.
3. Windows: a rename MUST be issued as `MoveFileExW` with `MOVEFILE_WRITE_THROUGH` (and `MOVEFILE_REPLACE_EXISTING` when it replaces a name); a create or delete MUST be followed by `FlushFileBuffers` on a handle to the parent directory opened with `FILE_FLAG_BACKUP_SEMANTICS`.

One operation MAY batch its barriers: one barrier per distinct parent directory, issued after the operation's last entry change in that directory and before its durability point. A barrier covers every earlier entry change in its directory. The barrier MUST NOT be silently skipped: a platform or filesystem that rejects it MUST fail the operation with a `SirixIOException` that names the directory. A failed barrier on the commit path is an uncertain durability outcome and follows TXN-705; it MUST NOT be retried to turn that outcome into success.

Creation MUST establish the parent-entry durability of an accepted existing target directory as well as a newly created one. After a failed creation or removal barrier, a later successful attempt MUST establish the same durability guarantee: an existing name or an already absent name MUST NOT bypass the required barrier. Storage-file creation MUST remove the just-created file if its barrier fails, so a retry recreates and durably publishes it without adding barriers to ordinary storage opens. Durable rename and replacement helpers accept only sibling names; a cross-directory request MUST fail with `IllegalArgumentException` before changing either name.

Failed resource creation MUST retire its partial directory through the durable tombstone path before returning failure or rethrowing, including failures during keyset or settings publication, bootstrap, and final parent publication. Neither a source nor a derived resource left by that attempt may admit a later session or commit. Cleanup of reserved tombstones MUST establish the durability of their names in `resources/` before deleting any contents; if that barrier fails, the tombstones and their contents MUST remain pending for a later cleanup attempt. A cleanup pass over existing tombstones uses one barrier on `resources/`, shared by all tombstones in that pass. This cleanup rule also applies to tombstones left by IN_MEMORY retirement, whose rename itself still needs no barrier.

| Site | Entry changes | Required before | Directory barriers (shared across rows where applicable) |
|---|---|---|---|
| Index catalogue `indexes/{N}.xml` (TXN-306) | create | N's revision-record commit point | 1 on `indexes/`, only in a commit that writes a catalogue |
| Recovery marker `log/.commit` (TXN-602) | create | not required: recovery MUST be correct when a crash loses the entry | 0 |
| Recovery marker removal (TXN-603) | delete | not required: a surviving marker only causes an idempotent recovery | 0 |
| Database settings `dbsetting.obj` (CONF-103) | temporary file, rename | `DatabaseConfiguration.serialize` returns | 1 rename barrier on the database directory |
| Resource settings `ressetting.obj` (CONF-101, FMT-209) | create at resource creation; temporary file and rename on rewrite | creation returns; a rewrite returns, and for truncate before data is removed (TXN-404) | 1 on the resource directory |
| Database creation | the database directory, its subdirectories and files | `createDatabase` returns | on each newly created ancestor's parent and on the target parent, including an existing target; the settings replacement covers entries inside the database directory |
| Resource creation, including `$derived` resources | the resource directory, its subdirectories, settings, encryption keyset | `createResource` returns | on the resource directory before bootstrap and on `resources/` after bootstrap; settings contents forced first, plus the settings and storage barriers in this table; an encryption keyset also requires a content force and a barrier on `encryption/` |
| Storage files `data/sirix.data`, `data/sirix.revisions` | create, including missing-file rebuild | first use, including the bootstrap commit point of revision 0 | 1 on `data/` per newly created file; none for an existing file |
| Persistent resource removal | rename to a reserved tombstone name, then delete; the `$derived` companion before its resource | `removeResource` returns: the resource MUST NOT reappear after a crash; a crash during removal leaves either the resource, intact but perhaps without its companion, or a tombstone that is never listed and is deleted at the next open. A companion MUST NOT stay without its resource: it would hold the name. One that is missing is made again from the resource | 1 on `resources/` after each rename |
| Resources of a store under `$create-…` (TXN-407) | as resource creation; removal as persistent resource removal | the record, or the one rename that publishes | as for those rows |
| Record of a store `.sirix-create-publish` in its first resource (TXN-407) | temporary file, rename | the first rename to a public name: it decides for all resources | 1 rename barrier on that resource's directory, after the content force |
| Names of a store's resources and companions (TXN-407) | rename from the internal name, and back when the publication fails | the next rename; the last one before the store returns, or before the record is removed when it goes back | 1 on `resources/` per rename |
| Removal of that record | delete | after a publication not required: in a resource with its name the record has no effect; after a withdrawal before the failure is reported | 1 on that resource's directory |
| Deferred reserved tombstone cleanup | publish reserved names before deleting their contents | cleanup deletes any content; a rejected barrier keeps all tombstones in that pass pending | 1 on `resources/` per cleanup pass |
| Database removal | delete `dbsetting.obj` first, then the rest | `removeDatabase` returns: the database MUST NOT open again after a crash | 1 on the database directory after deleting `dbsetting.obj` |
| Backup target and restore (TXN-613, TXN-614) | copied files and directories | backup or restore returns | content force per copied file, barriers on copied directories and the target parent, including an existing target; settings reconciliation and resource-directory publication can add barriers |
| IN_MEMORY retirement tombstone (TXN-615) | rename | not required: IN_MEMORY state never survives a crash and a reappearing leftover is retired at the next open | 0 |
| Update-diff sidecar `update-operations/diffFrom…json` | temporary file, rename | not required: the sidecar is a rebuildable cache and a missing or invalid one is recomputed | 0 |
| Update-diff sidecar deletion beyond a truncate frontier, and of a restored resource | delete | not required: a sidecar the ending incarnation owns is refused by its incarnation id and recomputed (FMT-218) | 0 |
| Catalogue deletion beyond a truncate or recovery frontier | delete | not required: a catalogue above the frontier is never consulted and is rewritten when its number is reissued (TXN-306) | 0 |

An ordinary commit that writes no catalogue MUST NOT add a directory barrier. Transient files that no open or recovery relies on (the database `.lock`, write-spill and projection-spill files, native-library extraction, serializer exports, temporary files) are outside this requirement.

### TXN-617 — Creating a database says why it failed

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [Databases.java](../bundles/sirix-core/src/main/java/io/sirix/access/Databases.java):`createJsonDatabase`, `createXmlDatabase`; [BasicJsonDBStore.java](../bundles/sirix-query/src/main/java/io/sirix/query/json/BasicJsonDBStore.java):`createNew`; [BasicXmlDBStore.java](../bundles/sirix-query/src/main/java/io/sirix/query/node/BasicXmlDBStore.java):`createNew`
- **Verified by:** [DatabaseCreationFailureTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/DatabaseCreationFailureTest.java); [StoreCreationFailureTest.java](../bundles/sirix-query/src/test/java/io/sirix/query/StoreCreationFailureTest.java)
- **Evidence class:** code+test (CI verification pending)
- **Gap/note:** Added on 2026-12-29. Until then an I/O failure was answered like an existing database, with `false`, and a store then removed the database it had not looked at.

`createJsonDatabase` and `createXmlDatabase` MUST return `false` for exactly one reason: the target
directory already holds something other than the lock file. In that case they MUST change nothing.
Every filesystem failure MUST be raised as a `SirixIOException` that names the target path and
carries the cause, and the target MUST hold nothing of the attempt, so a later attempt can succeed.
This also holds for interrupted creation through either create API or either create-and-open API:
cleanup MUST run with a pending interrupt cleared and MUST restore that interrupt on every exit.
The settings file MUST appear complete and last. A crash during the creation therefore leaves the
complete empty database, or files that do not pass for a database, and `removeDatabase` MUST clear
either.

A store that finds its target taken by something that is not a complete database MUST refuse the
call, name the path and what it found there, and leave it as it is. A target that is a database is
refused by [JAPI-311](JAPI-java-api.md#japi-311--a-store-creates-only-a-database-that-is-not-there).

### TXN-618 — A close gives up only on a worker that has not ended

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [DerivedIndexMaintainer.java](../bundles/sirix-core/src/main/java/io/sirix/index/aggregate/DerivedIndexMaintainer.java):`close`; [LocalDatabase.java](../bundles/sirix-core/src/main/java/io/sirix/access/LocalDatabase.java):`close`
- **Verified by:** [DerivedMaintainerCloseTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/aggregate/DerivedMaintainerCloseTest.java)
- **Evidence class:** code+test (local execution)
- **Gap/note:** Partial until the test has passed in a default CI lane. The race behind this requirement lies in the JVM and has no deterministic test; the [write-up](../docs/postmortems/2026-12-29-ended-worker-looks-alive.md) has its numbers.

Closing a database MUST end the worker that maintains its derived resources before it closes a session that worker uses. The close waits for the worker for up to 30 seconds. It MUST fail for the worker's sake only if the worker has not ended within that time, or if the closing thread is interrupted while it waits; an interrupt MUST stay visible to the caller. Whether the worker has ended is what the wait itself answers. The close MUST NOT ask the thread again afterwards, because a thread that has ended can look alive for a moment.

A close that failed this way MUST NOT have closed any session, and the database stays owned ([TXN-503](#txn-503--independent-cleanup)). It can be repeated, and the repetition MUST finish once the worker has ended.

### TXN-619 — Stored references point backward

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [NodeStorageEngineWriter.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/page/NodeStorageEngineWriter.java):`commit`; [FileChannelWriter.java](../bundles/sirix-core/src/main/java/io/sirix/io/filechannel/FileChannelWriter.java)
- **Verified by:** [BackwardReferenceFileWalkTest.java](../bundles/sirix-core/src/test/java/io/sirix/format/BackwardReferenceFileWalkTest.java) (every key and fragment key of every page with child references, in stores of the four versioning types with a HOT index, one transaction per commit, a revert and a reopen: I3)
- **Evidence class:** code+test (local execution)
- **Gap/note:** Written down for issue 1395. Recovery, truncation and a copy of a store up to a durable frontier rely on it, and the compact block of FMT-228 stores every key as a difference to another key of the same page. Not a new rule: a commit writes children before parents and the revision root last. Not enforced on read (FMT-229).

Every key that a committed page stores for a child, and every key of an older fragment it lists,
MUST be lower than the offset of the page that stores it. The keys of the older fragments of one
reference MUST fall from entry to entry and MUST be lower than the head key. No committed page
MUST store a key at or above the end of the revision root of its commit.

**Acceptance criteria.** Write stores under each versioning type with a secondary index, more than
one write transaction and a revert. Walk the data file, decode every page that holds child
references, and compare each stored key and each fragment key with the offset of the page and
with the neighbouring keys.

### TXN-620 — Derived maintenance yields to commits in progress

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [CommitsInProgress.java](../bundles/sirix-core/src/main/java/io/sirix/access/CommitsInProgress.java):`announce`, `release`, `awaitAnnounced`; [DatabaseNotifications.java](../bundles/sirix-core/src/main/java/io/sirix/access/DatabaseNotifications.java):`getCommitsInProgress`; [LocalDatabase.java](../bundles/sirix-core/src/main/java/io/sirix/access/LocalDatabase.java):`enableDerivedIndexes`; [AbstractNodeTrxImpl.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/node/AbstractNodeTrxImpl.java):`commitInternal`, `asyncCommitInternal`, `hardenAndPublish`, `giveUpBackgroundCommit`; [BackgroundCommit.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/node/BackgroundCommit.java):`takeAnnouncement`; [DerivedIndexMaintainer.java](../bundles/sirix-core/src/main/java/io/sirix/index/aggregate/DerivedIndexMaintainer.java):`publishBatch`, `fold`, `rewindToFrontier`, `awaitRevision`, `lockHistory`, `tryLockHistory`, `pause`
- **Verified by:** [DerivedMaintenanceYieldTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/aggregate/DerivedMaintenanceYieldTest.java): clauses 1 to 5 on real commits whose syncs the test holds and orders; [BackgroundCommitFailureConformanceTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/node/BackgroundCommitFailureConformanceTest.java): clause 1 for a background part that fails at every step, is lost or is given up; [CommitsInProgressPropertyTest.java](../bundles/sirix-core/src/test/java/io/sirix/property/CommitsInProgressPropertyTest.java): random announcements, releases and waits against a set of the commits in progress (clauses 2 and 3); [CommitsInProgressTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/CommitsInProgressTest.java): fixed cases of the same clauses; [CommitsInProgressAllocationBudgetTest.java](../bundles/sirix-core/src/test/java/io/sirix/budget/CommitsInProgressAllocationBudgetTest.java): clause 1; [DerivedIndexCrashRecoveryTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/aggregate/DerivedIndexCrashRecoveryTest.java) and [BackupDerivedResourceTest.java](../bundles/sirix-core/src/test/java/io/sirix/backup/BackupDerivedResourceTest.java): clause 6
- **Evidence class:** code+test (CI verification pending)
- **Gap/note:** Added for [issue 1568](https://github.com/sirixdb/sirix/issues/1568) ([write-up](../docs/postmortems/2026-12-derived-sync-meets-commit-sync.md), which compares the alternatives). Partial until the tests have passed in a default CI lane and a CONV-302 comparison has been run. Not covered: a commit that announces itself after a derived commit began can still meet its syncs, because the commit does not wait; the commits of another database or another process on the same disk; the syncs of creating, truncating, replacing and removing a resource. A pipelined commit whose task was dropped by the executor stays announced until the next call of its transaction carries it out or gives it up (TXN-707); a full batch is published all the same (clause 4). The wait has no limit in time: a derived resource less than a full batch behind stays so until the commits in progress end, and a query answers from the base it has and the change log, as it does for any lag.

A sync of the derived maintainer that is in flight while a commit of the same database syncs makes
that commit slower. The maintainer's work can wait and the commit's cannot, so the maintainer gives
way.

1. **A commit announces itself and never waits.** Every commit of a resource, explicit, automatic or
   pipelined, MUST announce itself to its database after its pre-commit hooks returned and before its
   index maintenance, its page write and its syncs, and MUST withdraw the announcement when its
   hardening has ended or when it has failed, on every path. Announcing and withdrawing MUST take a
   constant number of steps, MUST NOT allocate, take a lock or touch a file, and MUST NOT wait for
   derived maintenance.
2. **The maintainer waits for the commits it finds.** Before the durable step of a publication, an
   aggregate fold or a rewind, the maintainer MUST wait until every commit announced at that moment
   has withdrawn its announcement.
3. **It waits for no later commit.** A commit announced after the wait began MUST NOT extend it, with
   one exception: when clause 4 or 5 ended the previous wait early, the next one MAY also wait for
   commits announced before the last commit of that earlier wait has ended. So under back-to-back
   commits, from any number of writers, every durable step has a bounded set of commits to wait for,
   and the maintainer cannot starve.
4. **A full batch does not wait.** The maintainer MUST NOT wait, and a wait MUST end, while a derived
   resource of the database that it still maintains is 8 or more revisions behind its source, the
   number one derived commit covers at most. From that lag on maintenance runs as if this requirement
   did not exist, so it keeps up with every load it kept up with before.
5. **Nobody who needs the maintainer waits longer for it.** The maintainer MUST NOT wait, and a wait
   MUST end, while it is paused or closed, or while a caller waits for a derived resource of the
   database: for a revision (`awaitRevision`), for its files to be at rest (a backup, TXN-613), to
   truncate or to remove it.
6. **Durability is unchanged.** The order, the number and the content of the syncs of a commit, and
   the durability and recovery of the derived resource (TXN-302, TXN-612, TXN-613), MUST be the same
   as without the wait. A derived commit MUST NOT be acknowledged earlier, joined with another sync or
   left unsynced.

### TXN-701 — Async flush semantics

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [AfterCommitState.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/node/AfterCommitState.java); [NodeStorageEngineWriter.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/page/NodeStorageEngineWriter.java):`awaitPendingAsyncFlush`; [AbstractNodeReadOnlyTrx.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/node/AbstractNodeReadOnlyTrx.java):`bindWritePageSlot`
- **Verified by:** [AsyncAutoCommitTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/AsyncAutoCommitTest.java); [AsyncFlushColdReopenVersioningTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/page/AsyncFlushColdReopenVersioningTest.java); [WriteCursorOnFullPageTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/node/WriteCursorOnFullPageTest.java); [ImportPageRewriteWorkBudgetTest.java](../bundles/sirix-core/src/test/java/io/sirix/budget/ImportPageRewriteWorkBudgetTest.java) (pages written against pages made)
- **Evidence class:** code+test (source inspection)
- **Gap/note:** Source/test mapping inspected; execution and full conformance remain to be established. The bound on the pages an import writes was added on 2027-01-02. An embedded caller that begins the transaction without a limit for the automatic commit stores the counts in a pass after the import, and that pass changes, and writes, every page with a container once more; no store does this.

KEEP_OPEN_ASYNC_FLUSH intermediate thresholds MUST write pages without publishing a revision. Final explicit commit MUST publish content equivalent to the synchronous operation stream. A crash before that commit may lose the unacknowledged work.

Inside the transaction, before and after each threshold, every read through its cursor MUST return what the transaction wrote last, and every edit MUST work on that state. This holds for every kind of node and for whatever form its record has on the page: a page that is full stores a record in the generic form, without the table of field offsets that the usual form begins with.

Which record pages an epoch holds back, because the transaction is going to change them again, is a rule of
[TXN-314](#txn-314--what-a-flush-writes-before-the-commit). With it the record pages an import writes MUST exceed
the record pages it makes by a fixed number at most, however long the import is. This holds for an import with a
limit for its automatic commit, as the stores set it; it keeps its counts and hashes with every insert.

### TXN-702 — Abandoned prewrites

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [NodeStorageEngineWriter.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/page/NodeStorageEngineWriter.java):`close`; [AbstractResourceSession.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/node/AbstractResourceSession.java):`createPageTransaction`
- **Verified by:** [AsyncFlushFailurePathTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/page/AsyncFlushFailurePathTest.java):`unboundCloseBlocksSuccessorUntilAbortedTrieTailIsSafeToReuse` **Planned:** AsyncTailRecoveryConformance: abort after page append, warm and cold reopen, sibling resource active, assert no stale page.
- **Evidence class:** code+test (source inspection)
- **Gap/note:** Teardown now retains a marker or identity-bound recovery obligation; the next admission repairs the durable tail before cache reuse. AsyncFlushFailurePathTest covers stale-page removal and successor reads.

An abandoned persistent async-flush tail MUST become unreachable and be repaired at the next writer admission before offsets are safely reused. Teardown MUST retain a recovery signal rather than relying on unsafe cache reuse.

### TXN-703 — Depth-one async commit pipeline

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [AbstractNodeTrxImpl.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/node/AbstractNodeTrxImpl.java):`asyncCommitInternal`; [AbstractNodeTrxImpl.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/node/AbstractNodeTrxImpl.java):`hardenAndPublish`
- **Verified by:** [AsyncCommitTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/AsyncCommitTest.java); [AsyncCommitFrontierOrderingTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/node/AsyncCommitFrontierOrderingTest.java); [NodeTransactionAbortLifecycleTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/node/NodeTransactionAbortLifecycleTest.java):`inlineDoubleFailureReleasesSlotAndRetainsPrimary`; [SuccessorOfHardeningCommitTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/node/SuccessorOfHardeningCommitTest.java): writes of the successor while its predecessor hardens; [SortedViewBehindPipelinedCommitTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/node/SortedViewBehindPipelinedCommitTest.java): a move that reads its predecessor; [CommitThreadLossTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/node/CommitThreadLossTest.java) **Planned:** AsyncPipelineConformance: barrier-observed successor overlap; successor-construction plus inline-hardening double failure; submission rejection; assert balanced slot and original cause.
- **Evidence class:** code+test (source inspection)
- **Gap/note:** Successor setup/submission fallbacks now fence and retire the predecessor while preserving the first failure and releasing the async slot once. NodeTransactionAbortLifecycleTest covers double failures; DatabaseNotificationLifecycleTest covers delivery without blocking successor mutation.

KEEP_OPEN_ASYNC_COMMIT MUST have at most one hardening in flight. Its successor MUST be based on completed phase-one bytes and may overlap independent work with hardening. Commit/rollback/close MUST fence the predecessor before depending on its durable frontier. The same holds for every page that a transaction writes before its commit: its place depends on that frontier. Likewise no reader opens the predecessor before it is published: an operation that reads its state, as a move does for the old place of a record in the sorted view of a projection, MUST wait for the predecessor first, and MUST NOT fail because it is not there yet. An operation that needs nothing of it does not wait. Until the predecessor is published the successor MUST keep such a page in memory or wait; it MUST NOT write one, also when the hardening of the predecessor has failed, because a beacon may name it all the same. Every submission, rejection and inline fallback path MUST release the async slot exactly once. A background part that fails, dies or stands still follows TXN-707.

### TXN-704 — Unknown async outcome fences the resource

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [AbstractNodeTrxImpl.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/node/AbstractNodeTrxImpl.java):`awaitPendingAsyncCommit`; [AbstractNodeTrxImpl.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/node/AbstractNodeTrxImpl.java):`asyncCommitInternal`; [AbstractNodeTrxImpl.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/node/AbstractNodeTrxImpl.java):`hardenAfterForegroundFailure`; [DurabilityFence.java](../bundles/sirix-core/src/main/java/io/sirix/io/DurabilityFence.java)
- **Verified by:** [UnknownCommitOutcomeConformanceTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/node/UnknownCommitOutcomeConformanceTest.java): the pipelined asynchronous commit with every barrier failed in turn (mutate, commit, rollback, revert and a second session are refused with the first cause, no barrier follows, the reopen resolves the outcome), `closeIsTheFirstToLearnOfAFailedPipelinedCommit`, `aNeighbouringResourceKeepsCommitting`; [AsyncFlushFailurePathTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/page/AsyncFlushFailurePathTest.java) **Planned:** a cleanup failure that follows the uncertain force, and the time- and node-count-triggered schedules together.
- **Evidence class:** code+test (local execution of the mapped classes)
- **Gap/note:** The resource-wide fence and the distinct outcome are those of TXN-705, whose clauses 2 to 4 state what the pipeline does. The pipelined mode exists on FILE_CHANNEL only; MEMORY_MAPPED refuses it.

Async durability uncertainty MUST latch the writer and resource against further writes until reopen/recovery resolves the outcome. Mutation, commit and rollback MUST NOT bypass the fence or replay hardening; safe close MUST preserve recovery responsibility. The first durability error MUST remain the cause of CommitOutcomeUnknownException, and cleanup failures MUST NOT replace it. Known pre-point failures follow TXN-305; known durable cleanup failures follow TXN-307 instead of this uncertainty rule.

### TXN-705 — Unknown durability outcome and no fsync retry

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [CommitOutcomeUnknownException.java](../bundles/sirix-core/src/main/java/io/sirix/exception/CommitOutcomeUnknownException.java); [CommitOutcome.java](../bundles/sirix-core/src/main/java/io/sirix/api/CommitOutcome.java); [ResourceSession.java](../bundles/sirix-core/src/main/java/io/sirix/api/ResourceSession.java):`resolveCommitOutcome`; [DurabilityFence.java](../bundles/sirix-core/src/main/java/io/sirix/io/DurabilityFence.java); [NodeStorageEngineWriter.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/page/NodeStorageEngineWriter.java):`hardenCommit`, `commitWritePages`, `commitOutcomeUnknown`, `requireKnownCommitOutcome`, `truncateStorageTo`; [AbstractNodeTrxImpl.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/node/AbstractNodeTrxImpl.java):`commitInternal`, `hardenAndPublish`, `asyncCommitInternal`, `awaitPendingAsyncCommit`, `assertNotTerminal`, `terminalIfCommitOutcomeUnknown`, `commitForTimer`, `closeInMemory`; [AbstractResourceSession.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/node/AbstractResourceSession.java):`commitOutcomeUnknown`, `requireKnownCommitOutcome`, `resolveCommitOutcome`, `recoverTo`, `setLastCommittedUberPage`; [DurabilityFence.java](../bundles/sirix-core/src/main/java/io/sirix/io/DurabilityFence.java):`guard`, `openingRoot`, `keepsPublishedRoot`, with [StorageChannels.java](../bundles/sirix-core/src/main/java/io/sirix/io/StorageChannels.java):`writerChannel`, which hands every storage writer channels whose force and write-through write go through the fence; [FileChannelWriter.java](../bundles/sirix-core/src/main/java/io/sirix/io/filechannel/FileChannelWriter.java):`close`, `ensureRevisionsCapacity`, `recoverTo`, `rewriteUnprovenRecords`, `alignBeaconSlots`, `DataAllocationDurability`; [FileChannelStorage.java](../bundles/sirix-core/src/main/java/io/sirix/io/filechannel/FileChannelStorage.java):`closeSharedWriterChannels`; [LocalDatabase.java](../bundles/sirix-core/src/main/java/io/sirix/access/LocalDatabase.java):`closeQuiescent`, `createResource`; [ParallelJsonShredder.java](../bundles/sirix-core/src/main/java/io/sirix/service/json/shredder/ParallelJsonShredder.java):`rollback`; [StagedDatabase.java](../bundles/sirix-core/src/main/java/io/sirix/diff/service/StagedDatabase.java); [ShredderTarget.java](../bundles/sirix-core/src/main/java/io/sirix/service/ShredderTarget.java):`discard`; [CreationRollback.java](../bundles/sirix-query/src/main/java/io/sirix/query/CreationRollback.java); [RequestFailureHandling.kt](../bundles/sirix-rest-api/src/main/kotlin/io/sirix/rest/RequestFailureHandling.kt):`routerFailureHandler`; [AbstractCreateHandler.kt](../bundles/sirix-rest-api/src/main/kotlin/io/sirix/rest/crud/AbstractCreateHandler.kt):`knownAfterRollback`; [ToolHandlers.java](../bundles/sirix-mcp/src/main/java/io/sirix/mcp/ToolHandlers.java):`withAudit`; [Main.kt](../bundles/sirix-kotlin-cli/src/main/kotlin/io/sirix/cli/Main.kt):`run`; [DocumentFailures.java](../bundles/sirix-query/src/main/java/io/sirix/query/DocumentFailures.java); [BasicJsonDBStore.java](../bundles/sirix-query/src/main/java/io/sirix/query/json/BasicJsonDBStore.java):`close`; [Main.java](../bundles/sirix-query/src/main/java/io/sirix/query/Main.java):`asQueryException`
- **Verified by:** [RevisionRecordsAfterFailedForceTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/node/RevisionRecordsAfterFailedForceTest.java): the records of a failed force, of a commit or of the close, after they left the tail log. [RecoveredRevisionRecordsTest.java](../bundles/sirix-core/src/test/java/io/sirix/io/filechannel/RecoveredRevisionRecordsTest.java): what recovery makes of damaged, cut off and pruned records. [UnknownCommitOutcomeConformanceTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/node/UnknownCommitOutcomeConformanceTest.java): every durability barrier of a commit failed in turn, each with the unforced bytes kept and lost, on FILE_CHANNEL and MEMORY_MAPPED, for JSON and XML, for the explicit commit, the intermediate auto-commit of a bulk insertion and the pipelined asynchronous commit, each followed by a warm and a cold reopen; it counts the barriers after the failure, checks the fence across writer, sessions and handles, compares the resolved outcome with what the reopened store shows, and covers the barrier a close issues after the commit point, the creation and the parallel import that are rolled back, the fatal `Error`, the neighbouring resource, the coordinator, the storage-level writer, a writer request made while the failed writer is open and one that waited for it, the pipelined commit whose committing thread failed first, a count of the writes and truncations that follow the report, and, as the contrast, the failed buffered write that stays an ordinary failure. [RecreatedSessionFenceTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/RecreatedSessionFenceTest.java): every barrier of a commit and of a truncation failed in turn, then the last session closed while the database stays open: head, history, contents, lookup by time, refusal and resolution of the next sessions, on JSON and XML and both backends, through a second handle, after a removal, a replacement, a failed removal, a failed replacement and a failed close, with open files, mappings and readers counted. [UnknownCommitOutcomePropertyTest.java](../bundles/sirix-core/src/test/java/io/sirix/property/UnknownCommitOutcomePropertyTest.java): random sequences of insertions, reverts and rollbacks with every versioning type, several restore windows and up to two random failing barriers, with and without a power failure after the reopen, against a list model. [UnknownCommitOutcomeRecoveryTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/node/UnknownCommitOutcomeRecoveryTest.java): a power failure that empties the page cache after the reopened store admitted a writer, a failed barrier of a truncation and of the recovery itself, the timed commit, the lookup by timestamp, the interrupted writer, and the report to the owner against the refusal of everybody else. [FailedRecoveryConformanceTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/node/FailedRecoveryConformanceTest.java): clause 5 after each failed barrier of a commit and of a truncation, with a second failure at each step of the recovery, then a power failure after which each beacon copy holds its old, its new or a damaged page. [FailedTruncationConformanceTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/node/FailedTruncationConformanceTest.java): any failure of the beacons of a truncation, after which the same process writes nothing more. [DurabilityFenceTest.java](../bundles/sirix-core/src/test/java/io/sirix/io/DurabilityFenceTest.java): the guarded writer channels alone, and the published root of a fenced resource while other fences come and go: a failed force or write-through write is refused from then on through every channel of the resource, a buffered write is no barrier, the first failure stays, the fence is per resource and ends when discarded, and the guard offers no operation that goes around it. [GuardedChannelAllocationBudgetTest.java](../bundles/sirix-core/src/test/java/io/sirix/budget/GuardedChannelAllocationBudgetTest.java): a guarded transfer, and an opening while nothing is fenced, allocate nothing. [CommitOutcomeUnknownExceptionTest.java](../bundles/sirix-core/src/test/java/io/sirix/exception/CommitOutcomeUnknownExceptionTest.java): what the exception carries, its message, and `findIn` under wrappers, for no report and for a cyclic cause chain. [FileChannelWriterDeferredMetadataForceTest.java](../bundles/sirix-core/src/test/java/io/sirix/io/filechannel/FileChannelWriterDeferredMetadataForceTest.java):`failedMetadataForceIsNotIssuedAgain`, `failedContentForceIsNotRepeatedByTheNextPooledWriter`, `failedCloseForceIsNotRepeatedByTheNextPooledWriter`, `revisionsGrowthForcesImmediatelyAndIsNotRetriedAfterAFailure`. [PostDurableCleanupFailureTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/node/PostDurableCleanupFailureTest.java):`failureInsideHardeningBeforeTheBeaconIsAnUnknownOutcomeThatResolvesToNotCommitted`, `coordinatorCannotInferDurabilityFromBeaconWriteFailure`. [LocalDatabaseTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/LocalDatabaseTest.java): what ends the uncertainty of a resource: a removal, also when its directory is already gone or its last step fails, and the next open of the database; a removal that fails before its rename does not. [AbstractResourceSessionTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/node/AbstractResourceSessionTest.java): an unknown outcome and a history in doubt refuse every kind of writer before it waits for the permit. [AbstractNodeTrxImplTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/node/AbstractNodeTrxImplTest.java):`everyUseOfAWriterWhoseCommitIsUncertainRepeatsItsReport`. [JsonNewVersionUncertainOutcomeTest.java](../bundles/sirix-core/src/test/java/io/sirix/service/json/JsonNewVersionUncertainOutcomeTest.java): every barrier of an import failed in turn, those of the staged document included, and an import into a history in doubt. [JsonNewVersionFailureTest.java](../bundles/sirix-core/src/test/java/io/sirix/service/json/JsonNewVersionFailureTest.java):`theCallAfterAnUnknownOutcomeWorksOnceTheDatabaseIsReopened`. Callers (clause 7): [UnknownCommitOutcomeRestTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/crud/UnknownCommitOutcomeRestTest.kt); [RequestFailureHandlingTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/RequestFailureHandlingTest.kt):`unknownCommitOutcomeIsNeverAClientErrorOrAPlainFailure`; [UnknownCommitOutcomeToolTest.java](../bundles/sirix-mcp/src/test/java/io/sirix/mcp/UnknownCommitOutcomeToolTest.java); [UnknownCommitOutcomeCliTest.kt](../bundles/sirix-kotlin-cli/src/test/kotlin/io/sirix/cli/UnknownCommitOutcomeCliTest.kt); [UnknownCommitOutcomeQueryTest.java](../bundles/sirix-query/src/test/java/io/sirix/query/UnknownCommitOutcomeQueryTest.java); [MainTest.java](../bundles/sirix-query/src/test/java/io/sirix/query/MainTest.java):`anUnknownCommitOutcomeIsReportedInItsOwnWordsUnderAnyWrapper`. **Planned:** a failing write-through beacon write on the unbuffered-beacon profile, the IN_MEMORY exemption, and the XML query store. [UnknownOutcomeOfACreationTest.java](../bundles/sirix-query/src/test/java/io/sirix/query/UnknownOutcomeOfACreationTest.java) and [UnknownOutcomeOfAnImporterTest.java](../bundles/sirix-core/src/test/java/io/sirix/service/UnknownOutcomeOfAnImporterTest.java): every durability barrier of each way to create a database with content failed in turn, once with the removal working (an ordinary failure, and the same call succeeds afterwards) and once with it refused (the unknown outcome, which the reopened database resolves). [OverflowRecordOwnershipTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/page/OverflowRecordOwnershipTest.java): checks that a failed durability barrier with an unwritten overflow value fences the resource, that recovery preserves the acknowledged overflow values, and that the caller can reapply the value after a known absence.
- **Evidence class:** code+test (local execution of the mapped classes)
- **Gap/note:** Clauses 1 to 7 were written with the implementation (issue 1619) and fix what the opening paragraph left open; they await the maintainer's review. Recovery still takes the commit point from the validated beacons (TXN-302, TXN-604): a reopen that reads a candidate's beacons back from an operating-system cache which kept them after the failed force resolves it as committed. The first writer admission writes those beacons again and forces them; the candidate's other pages need no second write, because a beacon is only written after the force of the data file succeeded. Until that admission the answer `COMMITTED` can still be lost with the power (clause 6). Recovery chooses its source among the copies the cache shows. Two separate failures that each damage a different beacon copy on the device leave none; FMT-103 protects against one damaged copy. The fence is process-local: a second process is kept out by the database lock, not by the fence. A force of an index catalogue or of a directory (`DurableFiles`) that fails inside hardening makes the outcome unknown but does not itself go through the fence, so a later call on another path could force that directory again. On Windows a `MEMORY_MAPPED` resource cannot be truncated while a mapping of its file may be live, so the first writer after the reopen fails in recovery when the candidate left bytes to remove; the tests that fail a commit barrier run that backend on Linux and macOS only ([known limitations](../docs/KNOWN_LIMITATIONS.md#platform)). In the pipelined mode a mutation that runs while the hardening fails can report a read error ("Corrupt page reference") before any operation reports the unknown outcome (clause 2); turning that error into the report would need a check where every mutation fails and is not implemented ([known limitations](../docs/KNOWN_LIMITATIONS.md#platform)). The normal return of a commit still is the writer, not a revision-N receipt (JAPI-106).

If durability cannot be determined, including an I/O error during harden/fsync, the API MUST throw CommitOutcomeUnknownException and MUST stop accepting writes on that resource. It MUST NOT retry the failed fsync/force, whether directly, through async fallback, rollback, close or another handle. The application MUST NOT retry the commit while its outcome is unknown. Reopen MUST run recovery; afterwards candidate revision N MUST exist completely or not at all, and the API MUST report which outcome occurred. A proven pre-point failure is an ordinary failure (TXN-305); a known durable commit is success despite cleanup failure (TXN-307).

1. **When an outcome is unknown.** A *durability barrier* is a force of the data file, of the
   revisions file, of an index catalogue or of its directory, or a write through a write-through
   channel. On a persistent resource the outcome of the commit of candidate revision N is unknown
   when a durability barrier of that commit fails, in any phase of the commit, or when anything
   fails after hardening has started and before the commit point is known crossed. A barrier
   refused under clause 3 counts as failed. Every other failure before hardening starts, a failed
   buffered write of a page included, is known to precede the commit point (TXN-305): it is an
   ordinary failure, fences nothing, and the writer accepts a rollback. A force or a write that
   meets a channel which was already closed, as after an interrupt of the writer's thread, was not
   issued and is no failed barrier; an interrupt during a force is one, because the force may or
   may not have been carried out. A writer admitted after such a known failure MUST NOT inherit the
   closed channel. This includes a channel closed by an interrupt during a size query or
   truncation. Neither operation is a durability barrier. An IN_MEMORY resource has no durability to lose: its
   commit failures stay ordinary. A barrier that the close of a writer issues after its commit
   crossed the commit point belongs to no commit: that commit stays acknowledged (TXN-307) and the
   failed barrier is still never issued again. Nothing written later in that instance can become
   durable: the next commit has an unknown outcome, or, where the next writer has to recover first
   and the recovery needs that barrier, its admission MUST fail with an ordinary failure whose cause
   tells the reader to reopen the database. It MUST NOT change what the resource shows. Any failure while a truncation writes its beacons, a failed
   barrier included, belongs to no commit either: the truncation MUST throw an ordinary failure and
   MUST leave the recovery marker, and the reopened resource holds either the whole history or the
   truncated one, which clause 5 then makes durable.
   Until then the history is *in doubt*, and clause 3 refuses every write.
2. **The exception.** `CommitOutcomeUnknownException` MUST be unchecked and MUST NOT be a
   `SirixIOException`. It MUST carry the names of the database and the resource, the candidate
   revision N, the commit timestamp of N and, as its cause, the first failure. It MUST say whether
   it reports the transaction's own commit or refuses an operation because of another
   transaction's commit (`isRefusal()`): a refused operation wrote nothing and MAY be repeated
   after the reopen, while the caller whose own commit is in doubt has to resolve it first. Every
   exception of the transaction whose commit is N is a report; every exception of clause 3's
   refused admissions is a refusal. It MUST be thrown by the explicit commit of a JSON or XML
   transaction, by the mutation whose intermediate auto-commit failed, by the storage-level
   writer's commit, and, for a pipelined asynchronous commit, by the first operation that waits
   for the failed hardening. A mutation that is already running on that writer when the
   hardening fails does not wait for it: until the failure is recorded it MAY fail with an error
   of its own, for example a read of bytes the failed barrier lost, which leaves the writer
   as any failed mutation does; the next operation that waits for the hardening (the rollback,
   the close, or a commit the writer still accepts) MUST then throw the exception.
   `awaitPendingAsyncCommit` MUST throw it on every call while the outcome is unknown, however
   often it was reported before, because its normal return says that the commit is published and
   durable. The internal sequential coordinator MUST report `UNKNOWN` with that exception as the
   cause (JAPI-108). A fatal `Error` MUST propagate unwrapped and MUST fence the
   resource all the same; the operations of clause 3 then throw the exception with the `Error` as
   cause, and so does the first operation that waits for a pipelined commit which failed with one.
   A pipelined commit whose committing thread failed after the page writes hardens in that thread;
   if that hardening fails, the exception MUST be thrown with the thread's earlier failure as a
   suppressed exception, not the earlier failure in its place.
   Its message MUST name the database, the resource, N and the commit timestamp. A report MUST tell
   the reader not to retry the commit but to resolve the outcome (clause 6); a refusal MUST say that
   the operation wrote nothing and that N is not its own commit. N MUST NOT be negative.
   `CommitOutcomeUnknownException.findIn(failure)` MUST return the first such exception in the
   cause chain of a failure, so that a caller behind a wrapping layer can tell it from an
   ordinary failure, and no exception for a failure that holds none, for no failure, and for a
   cause chain that is a cycle.
3. **The fence.** From that failure until the open database instance ends (clause 5), the
   resource MUST refuse every write with a `CommitOutcomeUnknownException` that names the same N,
   the same timestamp and the same first cause: a mutation, commit, rollback, revert, truncation
   or storage maintenance of the failed writer, a commit, rollback or truncation of a failed
   storage-level writer, and the admission of a node writer or a page writer through any session
   and any database handle, whether the failed writer is still open or closed, and for a request
   that was waiting for it when the commit failed. A refused operation MUST leave the data and
   revisions files as they are: it writes, truncates and recovers nothing. A node mutation MUST check
   the writer fence before inspecting its cursor, records or indexes to validate the proposed change;
   a healthy writer then validates the change before accounting for it or rotating an epoch. No
   force and no write-through write may be issued on that resource's data or revisions file in that instance, by the failed writer, its
   close, the session close, the shared channel pool or anything else. A later failure, a cleanup
   failure included, MUST NOT replace the first cause. Published revisions stay readable; N MUST
   NOT be published in that instance, whatever its beacons hold: a lookup by time, the timestamp of
   N included, answers a published revision. This holds for every session of the instance, also for
   one that opens after the last session was closed and after a removal or replacement that failed: a
   fenced resource MUST open at the revision that was published when it was fenced, never at the one
   its beacons name, and a precondition on its head MUST be compared with that revision. If nothing
   was published, opening it is refused like a write, and the repair of an interrupted first commit
   MUST NOT touch its files. Other resources are unaffected. While no resource of the process is
   fenced, an opening MUST learn that from one number: it builds no path for this clause and looks
   nothing up. That number MUST NOT say so while a fence with a published root is registered,
   whatever fences of other resources come, move or end at the same time.
   A barrier can fail outside a commit and a truncation, when the storage or its idle channels are
   closed (clause 5). No commit is in question then. While the resource needs recovery and such a failure
   stands, the admission of a writer MUST be refused with a `SirixIOException` that has the first failure as
   its cause and tells the reader to reopen the database. It writes nothing, and reads go on.
   While a failed truncation leaves the history in doubt (clause 1), the beacons may name the target
   only in the operating system's cache. The resource MUST then refuse the same operations until the
   open database instance ends, with a `SirixIOException` that has the first failure as its cause
   and tells the reader to reopen the database: no commit is in question, so it is not a
   `CommitOutcomeUnknownException`. A refused operation leaves the files as they are, and the
   revisions published before the truncation stay published and readable, for later sessions of the
   instance too; neither the close nor the rollback of the writer publishes what the beacons say.
4. **Close.** Closing the failed writer, its session or the database MUST succeed without a
   force, without a rollback and without removing the recovery marker (TXN-603). It discards the
   writer's in-memory work, including edits made after a pipelined commit, which are known not to
   be committed. A close that is the first operation to wait for a failed asynchronous hardening
   MUST complete and then throw the exception (TXN-502); a close after the exception was thrown
   MUST NOT throw it again. A commit that a timer started has no caller: its failure MUST be logged,
   the exception MUST be thrown by the next operation of clause 3 on that writer, and if the close is
   that operation it MUST complete and then throw it. The work of a transaction MUST NOT be
   discarded without telling its owner.
5. **Reopen.** The fence ends when the last handle of the open database instance is closed, or
   with the process; only successful durable removal of the resource ends it earlier. Cache or
   recovery bookkeeping, failed removal and restored moves MUST NOT end it. The fence MUST follow
   each renamed resource directory, including its derived companion and restoration moves.
   Nothing else in the process may end it.
   A removal that first admits the resource's writer (TXN-311) is refused at that admission
   under clause 3 and removes nothing, so the fence stands; a removal that admits no writer
   proceeds.
   Publication of staged content with an unknown outcome MUST be refused before recording or
   moving anything, with the same refusal exception and outcome as writer admission. The target
   MUST stay untouched and readable, including after a crash; failed replacement cleanup MUST
   remove the staged resource durably or retain its fence.
   A call that created the resource it then failed to commit to, and removes it again
   (`createResource` for revision 0, the parallel import, a REST creation or replacement, every
   `create` of the library stores and the command-line importers
   ([JAPI-311](JAPI-java-api.md#japi-311--a-store-creates-only-a-database-that-is-not-there)), the
   temporary database in which `jn:import`, `xn:import` and `JsonNewVersion` stage a document), has
   made the outcome known: nothing of the call exists. It MUST then report an ordinary failure,
   with the first failure as cause and, for diagnosis, the report it replaces as a suppressed
   exception; if the removal fails, the exception stays the report.
   The next open MUST take the committed frontier from the files alone, with no metadata cached
   from the failed commit, and the next writer admission runs recovery (TXN-604, TXN-609).
   A failed barrier can leave the beacons of N in the operating system's cache, marked clean although
   the device does not hold them, so that a later force does not cover them. The first recovery of an
   open database instance MUST therefore write both beacons of the frontier it accepts again, one
   after the other, each followed by a force, before it admits the writer. The same holds for the
   records in the revisions file: a record whose force failed is readable, and no later force covers
   it. A barrier can also fail outside a commit, when the storage or its idle channels are closed.
   Clause 4 lets that close succeed, so it MUST leave the recovery marker: nobody else tells the next writer.
   Before it writes a beacon, that recovery MUST therefore write again and force the superblock of the revisions file
   and each record that the tail logs of the beacons name up to the accepted
   frontier. Every other record was forced before it left the tail log (FMT-106). If this
   write or its force fails, or the power does, the tail log still holds the records and the next recovery begins
   again. Recovery MUST make the
   accepted frontier durable before shortening either file. If a failed explicit truncation left
   the lower revision only in the page cache, a second failure during recovery and a power loss
   MUST still leave every revision named by the surviving primary readable. From then on the accepted
   frontier, and with it the answer of clause 6, survives a power failure. The rewrite MUST happen at
   most once per open database instance. A commit that needs no recovery pays nothing for this.
6. **Resolution.** `ResourceSession.resolveCommitOutcome(revision, commitTimestamp)` MUST answer
   `UNKNOWN` for the fenced candidate, and for any later revision number, while the fence stands.
   Otherwise it MUST answer `COMMITTED` when the resource's history holds that revision with that
   commit timestamp and `NOT_COMMITTED` when it does not, which includes a revision number above
   the head. It MUST refuse a negative revision number, a missing timestamp and a closed session.
   It MUST be a read: it runs no tail recovery and changes nothing. Before the first writer
   admission after the reopen the answer says what is readable; once a writer was admitted
   (clause 5) it is durable too. A caller that acts on `COMMITTED` outside the database MUST admit a
   writer first. After a reopen its answer for the candidate therefore equals
   what a reader of the reopened resource sees: revision N with the content of the failed commit,
   or a head below N with every earlier revision unchanged. The timestamp tells the candidate
   from a different revision N committed later; a caller MUST ask before it writes to the
   resource again, because under a regressed clock two attempts at N can carry the same
   timestamp (TXN-310).
7. **Callers.** A layer above the engine MUST NOT report the exception as an ordinary failure,
   MUST NOT commit or roll back again in response, and MUST NOT remove a resource that existed
   before the call. It MUST find the exception under its own wrappers (clause 2) and pass on the
   database, the resource, the revision, the commit timestamp and whether it is a refusal: REST
   answers 500 with them and never 400 (REST-209), an MCP
   tool returns the code `commit_outcome_unknown`, or `commit_outcome_refused` for a refusal, with
   them and audits the call with status `unknown` or `refused`, the command line prints them with the
   cause on standard error and ends with exit
   status 3. A refused command MUST say that it wrote nothing and can be repeated after reopen.
   The query store keeps the exception as the cause of the query
   error and throws it from the close that commits what queries left open. REST, MCP and the
   command line open the database for each request. The fence ends when no request holds the
   database open any more; while overlapping requests hold it, a history that lacks N proves
   nothing. The history of REST and MCP MUST say so for as long as the resource is fenced
   (`commitOutcome` with the value `unknown`), and their messages MUST NOT call a history without
   that notice inconclusive or one with it conclusive. An embedding application resolves the outcome
   itself (clause 6).

### TXN-706 — A failing disk costs no committed revision

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [FileChannelWriter.java](../bundles/sirix-core/src/main/java/io/sirix/io/filechannel/FileChannelWriter.java):`writeFully`, `ensureDataCapacity`, `ensureRevisionsCapacity`, `writeUberPageReference`; [NodeStorageEngineWriter.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/page/NodeStorageEngineWriter.java):`commitWritePages`, `serializeIndexDefinitions`, `hardenCommit`; [AbstractIndexController.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/node/AbstractIndexController.java):`serialize`; [AbstractResourceSession.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/node/AbstractResourceSession.java):`reportUnfinishedCommit`, `truncateToLastSuccessfullyCommittedRevisionIfCommitLockFileExists`; [DerivedIndexMaintainer.java](../bundles/sirix-core/src/main/java/io/sirix/index/aggregate/DerivedIndexMaintainer.java):`close`; [AbstractNodeTrxImpl.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/node/AbstractNodeTrxImpl.java):`closeInMemory`; [JsonDiffSidecar.java](../bundles/sirix-core/src/main/java/io/sirix/diff/JsonDiffSidecar.java):`writeAtomically`
- **Verified by:** [FailedWriteConformanceTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/node/FailedWriteConformanceTest.java): every file operation of a commit, of a commit that extends its files, of a bulk insertion with each kind of intermediate commit, of a creation and of the commit that recovers fails in turn: refused, cut short, on a disk that stays full, and as a short write that a retry completes; for JSON and XML, with secondary indexes, a projection and a derived aggregate, on `FILE_CHANNEL`, `MEMORY_MAPPED` and, for the files such a resource writes, `IN_MEMORY`; the outcome and the reopened revision of each case are compared with the table of clause 2; an open refuses a store whose intact beacons name a missing revision; each case is followed by the next commit in the same process and by two cold reopens and compared with a run without a failure. [FailedWritePropertyTest.java](../bundles/sirix-core/src/test/java/io/sirix/property/FailedWritePropertyTest.java): random sequences of commits, failing operations and reopens against a list of the revisions whose commit returned. [FullDiskTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/FullDiskTest.java): a real process on a small `tmpfs` that commits until the disk is full, where the machine allows such a mount. [UnfinishedCommitLogTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/node/UnfinishedCommitLogTest.java): clause 5. [MissingDiffFileTest.java](../bundles/sirix-query/src/test/java/io/sirix/query/MissingDiffFileTest.java): clause 6 through `jn:diff`. [NodeTransactionAbortLifecycleTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/node/NodeTransactionAbortLifecycleTest.java):`closingAWriterThatAPipelinedCleanupFailureEndedReleasesItAndSaysThatItsWorkIsLost`: the finished writer of clause 3. [OverflowRecordOwnershipTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/page/OverflowRecordOwnershipTest.java): checks a refused buffered write of a commit with an unwritten overflow value, rollback and retry, and the unchanged overflow records of the acknowledged revisions.
- **Evidence class:** code+test (local execution of the mapped classes)
- **Gap/note:** Written for issue 1695, whose store was damaged by release 1.0.0-beta7: that release ignored the number of bytes a write had stored and published the beacons of a revision whose root was missing. The release's stores are refused by this version for another reason (FMT-401), so there is no repair route for a store that was damaged that way. The settings files of a database and of a resource are written through streams the fault injection does not reach. A provider backend outside this repository (`IO_URING`, `S3`) is not covered. TXN-305's note on the reuse of a writer without a rollback still applies.

When the storage fails while revision N is committed, the failure MUST cost at most N. Every revision
whose commit returned MUST stay readable, in the same process and after every later open, and MUST
answer as before: its document, its indexes, its projections, its derived aggregates and its diff. The
resource MUST open. This requirement says what is true after each failing step; what a failure is
called and what a caller has to do about it is TXN-305, TXN-307 and TXN-705.

1. **Every write is checked.** A write that stores fewer bytes than it was given MUST be continued
   until all bytes are stored or an attempt fails, and a failed attempt MUST fail the step. A commit
   MUST NOT write a file through an object that hides the failures of its stream (`PrintStream`,
   `PrintWriter`).
2. **What is true after each failing step.** The steps of a commit of N, in the order of their
   writes. A step fails when a write is refused or cut short, when a file cannot be extended or when a
   force fails. "Ordinary" is TXN-305, "unknown" is TXN-705, and "returns" is TXN-307: N is
   committed and the commit returns normally. The last column is what the next open finds after the
   process ended there.

   | Step | Outcome of the commit | What the files hold | Newest revision at the next open |
   | --- | --- | --- | --- |
   | 1. creation of the marker `log/.commit` | ordinary | nothing of N | N - 1 |
   | 2. pages and revision root in `sirix.data`, and the zeros that extend the file for them | ordinary | bytes of N beyond the committed frontier, which nothing refers to (TXN-610) | N - 1 |
   | 3. revision record in `sirix.revisions`, and the zeros that extend the file for it | ordinary for a buffered write (`FILE_CHANNEL`); unknown for a write-through write (`MEMORY_MAPPED`) and for the force after an extension or a reused record slot | as step 2, and possibly a whole or torn record of N | N - 1 |
   | 4. index catalogue `indexes/{N}.xml`, its force and that of its directory, in a commit that changes the catalogue | unknown | as step 3, and possibly a whole or torn catalogue of N, which no reader of N - 1 consults and which the next commit of N replaces (TXN-306) | N - 1 |
   | 5. superblocks and tail-log copies in `sirix.data` | unknown | as step 4 | N - 1 |
   | 6. force of `sirix.data` | unknown | as step 5 | N - 1 |
   | 7. SECONDARY beacon | unknown | everything N refers to is durable; PRIMARY names N - 1 | N - 1 |
   | 8. PRIMARY beacon | unknown | SECONDARY names N; PRIMARY names N - 1, or it is torn | N - 1 with an intact PRIMARY, N with a torn one (FMT-103) |
   | 9. force of the beacons | unknown | both beacons name N | N; after a power failure N or N - 1 |
   | 10. removal of the marker | returns | N, and the marker | N |
   | 11. diff file of N: its temporary file, its bytes, its rename | returns | N without a diff file (clause 6) | N |
   | 12. the force a page writer issues when it closes (`MEMORY_MAPPED`) | returns when the commit closes it to go on with a new one; no commit is open when the transaction closes, and the close throws | N | N |

   A beacon of N is written only after everything N refers to is durable (steps 1 to 6). No failing
   step can therefore leave a store whose beacons name a revision that is not complete, and no open
   can take an incomplete revision for a committed one.
3. **The next commit in the same process.** After an ordinary failure a `rollback()` MUST make the
   same writer usable, and its next commit, or that of a new writer, creates N. After an unknown
   outcome, and after the failed force of step 12, every write is refused until the database is
   reopened (TXN-705 clause 3). After steps 10
   and 11 the writer is finished, a new writer commits N + 1. Closing the finished writer MUST release
   it whatever it holds: a pipelined commit can fail there when the writer has already begun N + 1,
   whose changes are then lost; the close MUST say that they are lost with a `SirixUsageException`. A rollback, the admission of a writer
   and a close can have to write themselves; while the disk is still full they MAY fail, which is an
   ordinary failure that costs nothing, and the same call MUST work once there is space again.
4. **The next commit in a new process.** The open MUST go back to the newest complete revision, the
   last column of the table. It MUST NOT present a revision whose commit did not reach step 7 and
   MUST NOT leave out one whose commit returned. The first writer runs recovery (TXN-604), which
   removes what the failed commit left, and its commit creates the next revision. A failure of any
   step of that recovery, or of the commit after it, again costs nothing committed, and the next
   open starts over. When both beacons are intact and name a revision that cannot be read, no failing
   step of this table produced the store. The open MUST then fail; it MUST NOT go back to an older
   revision on its own, because that would drop one whose commit returned.
5. **The log says so.** The first session of a persistent resource in an open database instance MUST
   log a warning when it finds the marker of a commit that did not finish. The warning names the
   resource and the revision it opens at. The recovery that a writer runs MUST log the resource and
   the revision it kept. A resource without a marker logs neither.
6. **A missing diff file.** The diff file of N is a cache and no part of N (FMT-218, TXN-616). A
   commit whose diff file cannot be written has therefore committed N: it MUST return normally and
   log the failure as an error with N. It MUST leave neither a torn diff file nor its temporary
   file. A later diff of N MUST be the one computed from revisions N - 1 and N, through every
   interface that answers diffs, and its request MUST NOT fail for the missing file.
7. **Derived aggregates.** They have a resource and commits of their own (TXN-612), for which clauses
   1 to 4 hold. A failure there MUST NOT fail a commit of the source or a read of it. Whatever state
   the failure left their writer in, closing the database MUST succeed, and after the next open they
   MUST catch up with the source. Maintenance that ends, by a failure or by its close, MUST release
   its writer, so that the derived resource admits another one.
8. **Creation.** A creation that fails at any step MUST leave no resource, or one that opens at a
   complete revision; repeating what is missing then works.
9. **Cost.** A commit without a failure writes the same bytes with the same number of writes and
   forces as without this requirement; only the catalogue of step 4 is now one write. An open pays
   one test for the marker file for each resource and database instance; a read pays nothing.

### TXN-707 — A commit in the background ends in bounded time

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [BackgroundCommit.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/node/BackgroundCommit.java); [AbstractNodeTrxImpl.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/node/AbstractNodeTrxImpl.java):`asyncCommitInternal`, `acquireAsyncCommitSlot`, `backgroundCommitFailed`, `awaitPendingAsyncCommit`, `closeInMemory`; [BoundedParallelPass.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/page/BoundedParallelPass.java); [NodeStorageEngineWriter.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/page/NodeStorageEngineWriter.java):`parallelSerializationOfKeyValuePages`, `requireQuiescentSerialization`; [BoundedParallelSort.java](../bundles/sirix-core/src/main/java/io/sirix/index/hot/BoundedParallelSort.java)
- **Verified by:** [BulkIndexThreadLossTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/projection/BulkIndexThreadLossTest.java); [BoundedParallelSortTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/hot/BoundedParallelSortTest.java); [BackgroundCommitFailureConformanceTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/node/BackgroundCommitFailureConformanceTest.java); [BackgroundCommitTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/node/BackgroundCommitTest.java); [BoundedParallelPassTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/page/BoundedParallelPassTest.java); [BoundedParallelPassAllocationBudgetTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/page/BoundedParallelPassAllocationBudgetTest.java): a pass allocates the same for 8 and for 8,192 pages; [CommitThreadLossTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/node/CommitThreadLossTest.java):`aLateHardeningDoesNotTakeAnAcknowledgedRevisionBack`, `aCommitAfterAFailedSubmissionEnds`
- **Evidence class:** code+test (local execution of the mapped classes)
- **Gap/note:** The model of the pipeline is [Pipeline.tla](../docs/model-checking/pipeline/Pipeline.tla); its configurations `MC_repaired*` describe clauses 1 to 5. The page writes of `KEEP_OPEN_ASYNC_FLUSH` follow TXN-708. The time limit is a choice: see the note behind clause 6.

The *background part* of a pipelined commit is everything that another thread does for it: the page serialization that is shared with the common pool in phase one, and the hardening, publication and cleanup in phase two. Whatever ends the background part, every call that waits for it MUST return in bounded time, and the outcome it reports MUST be one of TXN-305, TXN-307 and TXN-705.

1. **What ends it.** Any `Throwable`, checked or unchecked and thrown at any step, a failure of the
   failure handling itself, a thread that ends without running or without finishing the part, a
   task the executor rejects, drops, or accepts and then reports as rejected, and a thread that stands still.
   The part runs at most once.
2. **A part that no thread has started** is run by the call that waits for it. The commit then
   succeeds or fails as if the background had run it. An interrupt that was pending when the call
   came is kept for the caller and does not reach the commit.
3. **A part that has started.** The caller waits while the part goes from one step to the next: before the hardening, the
   hardening, what follows the commit point. It gives a step at most the stall time, and a thread
   that has ended inside the part gets none. A part that is finished MUST NOT be given up, also while its slot
   is still on the way back: that it does not run any more says nothing about its thread. Only the step whose time has run out is given up:
   if the part goes on at that moment, the next step has a stall time of its own. After a step that was
   given up, the outcome is the one that the reached step allows: before the hardening starts the commit is
   known not to have happened (TXN-305) and the part MUST NOT harden it later; from there to the commit point
   the outcome is unknown, the resource is fenced (TXN-705) and the part MUST NOT publish the revision later;
   behind the commit point the revision is durable (TXN-307), and the call reports that its publication has not
   ended. Later calls do not wait again.
4. **The writer.** After any failure of the background part the writer refuses every mutation,
   commit, rollback, revert, truncation and maintenance, whether or not a call has waited for the
   part before. The refusal has the first failure as its cause. The revisions that were published before stay readable.
5. **The close** of such a writer releases it whether or not it holds uncommitted changes, and admits
   the next writer unless the resource is fenced. It reports the failure (an unknown outcome as TXN-705
   clause 4 says) and that uncommitted changes are lost. While
   a thread is still inside the part, the close MUST refuse in bounded time and keep the ownership
   (TXN-504); a close after that thread has left succeeds.
6. **Phase one.** The calling thread takes part in the serialization of the pages and waits only
   for pages that another thread has started and not finished. It never waits for a thread that
   has yet to start. The first failure ends the pass and is reported after every thread has left
   it, so that nothing works on the pages of a transaction that is rolled back. A stall there is a
   failure before the commit point; until the threads have left the pass, the writer refuses to
   commit, roll back or close.

The stall time is 120 seconds, the limit the flush of `KEEP_OPEN_ASYNC_FLUSH` has, and is set by the system
property `sirix.commit.stallTimeoutMillis`. A device that needs longer for one force is taken for a dead one:
the resource is fenced and has to be reopened. The other choice, to wait for the device as long as it takes,
is the fault that this requirement removes.

A pipelined commit costs the calling thread no more than before: no wait, no clock and no lock is added where the
background part has ended by itself.

### TXN-708 — A background flush depends on no serializer thread

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [BoundedParallelPass.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/page/BoundedParallelPass.java); [NodeStorageEngineWriter.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/page/NodeStorageEngineWriter.java):`executeSnapshotWrite`, `startSnapshotWindow`, `requireQuiescentSerialization`, `writeAbandonedSnapshot`
- **Verified by:** [CommitThreadLossTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/node/CommitThreadLossTest.java):`aDeadSerializerDoesNotKeepTheWriter`; [FlushWriterThreadLossTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/page/FlushWriterThreadLossTest.java); [FlushSerializerLossTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/page/FlushSerializerLossTest.java); [FlushSerializerFailureTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/page/FlushSerializerFailureTest.java); [BoundedParallelPassTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/page/BoundedParallelPassTest.java); [FlushOfManyWindowsTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/page/FlushOfManyWindowsTest.java)
- **Evidence class:** code+test (local execution of the mapped classes)
- **Gap/note:** The model of the flush is [Flush.tla](../docs/model-checking/flush/Flush.tla); its configuration `MC_repaired` describes clauses 1 and 4. It has one writer, so neither clause 5 nor the wait for a place is in it. A lost flush holds one of the few places of the shared queue until its own writer waits for it. While lost flushes of idle writers hold all of them, each flush of another writer waits about 100 milliseconds and is then written by that writer, so its inserts do not go on meanwhile; `sirix.asyncFlush.appendParallelism` does not bound these writes.

One thread writes the flush of a writer (`KEEP_OPEN_ASYNC_FLUSH`, TXN-702); the threads of a second pool, the *serializers*, encode the pages for it in advance.

1. **A page that no serializer has taken** is encoded by the writing thread. Whatever the pool of the
   serializers does with the work it is offered (refuse it, drop it, lose the thread that was to take it), the flush
   MUST end with every page written, and the transaction goes on.
2. **A failure** of any thread in the encoding of a page is the failure of the flush. It MUST be reported only
   after every serializer has left the pages, and no further page is encoded for that flush.
3. **A serializer that stands still inside a page** is given up after the stall time of the flush
   (`sirix.asyncFlush.stallTimeoutMillis`, 120 seconds). The flush then has failed. Until that serializer has left, rollback and
   close MUST refuse in bounded time and keep the ownership (TXN-504); after that they succeed and the next
   writer is admitted.
4. **A flush that no thread is going to write** is written by the call that waits for it: the next flush, the
   commit, the rollback or the close. No thread is going to write it if one has taken it and not begun, or if it is queued
   and no thread of the pool is at work, and if both are still so 50 milliseconds later. The flush is
   written exactly once, also when the other thread comes late. A late thread MAY write a later flush, once that one is
   ready to be written.
   The same holds for a flush behind threads of the pool that stand still: once none has advanced for the stall time, they are given
   up, and the waiting call writes the flush.
   A flush that finds every place of the queue taken is written by its own writer in the same two cases: no thread of the pool is at
   work and none has ended a flush within 50 milliseconds, or none has advanced for the stall time. Neither the
   places that other writers keep for their lost flushes nor the wait for a turn MUST fail a flush.
5. **A flush that waits for its turn** behind the flushes of other writers MUST be left to the pool, however long that
   takes: `sirix.asyncFlush.appendParallelism` bounds the number of threads that write flushes at the same time.

### TXN-709 — An import needs bounded memory

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [AbstractNodeTrxImpl.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/node/AbstractNodeTrxImpl.java):`flushChangedPagesIfDue`, `storeImportedSubtreeCounts`; [ParallelBulkJsonImporter.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/node/json/ParallelBulkJsonImporter.java):`buildChunk`, `drainAndAdopt`; [JsonHashingMutation.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/node/json/JsonHashingMutation.java):`addNewSubtree`
- **Verified by:** [ImportMemoryBoundTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/node/ImportMemoryBoundTest.java) (JSON and XML, without and with hashes, every versioning type, plain and with asynchronous flushes: the pages in memory for two sizes, the records read again, every key, count and hash against an import that never flushes and against counts and hashes kept with every insert); [FailedImportMemoryTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/node/FailedImportMemoryTest.java) (every JSON route and XML, a refused text, a malformed record and a cut document near the start, in the middle and at the end: no frame left)
- **Evidence class:** code+test (local execution)
- **Gap/note:** TXN-903 asks for an import without a pass behind the shredder; until it is built, the pass reads each page of the import once more. Removing a subtree has its own requirement, TXN-710.

An import MUST end with a memory pool that does not grow with the document, for JSON and for XML, with and without hashes, with and without counts, on the storage types that can write pages before a commit (FILE_CHANNEL and MEMORY_MAPPED). At every moment of the import the intent log holds at most the pages that start a flush and those that one more record touches.

- The bound holds for every step of the import. A step that changes pages without a mutation of its own, such as the pass that stores counts and hashes behind the shredder, MUST ask for a flush as an insert does.
- Such a step MUST read a page that was written a constant number of times, whatever the number of records on it, and MUST NOT read a child again to compute its parent. What it carries on the way is one entry per nesting level.
- A flush inside the pass publishes nothing (TXN-701), and the import stores the same keys, counts and hashes as one that never flushes.
- An import that fails MUST return every page frame it took once its transaction has ended, on every route and wherever the input ends or is refused. That includes the pages of builder threads that the transaction never received.

Measured with `sirix.allocator.maxSize` and records of four nodes (JSON) or six nodes (XML), in MiB of the pool that were in use at most:

| Import | Pool | Before | Now |
|---|---:|---|---:|
| JSON, 300,000 records, counts | 64 | pool exhausted | 35 |
| JSON, 1,200,000 records, counts | 64 | not run | 36 |
| JSON, 300,000 records, rolling hashes | 64 | pool exhausted | 35 |
| XML, 300,000 records, counts | 64 | pool exhausted | 36 |
| JSON, 1,500,000 records, rolling hashes | 256 | pool exhausted | 132 |
| XML, 1,500,000 records, counts | 256 | pool exhausted | 131 |
| XML, 1,500,000 records, rolling hashes | 256 | not run | 130 |

**Choice.** The pass stays and flushes. The other way is TXN-903 at once: counts and hashes at the close of each container, with the pages of the open containers held in memory. It saves the second read of every page and needs the reservation of TXN-904, which is not built.

### TXN-710 — A removal needs bounded memory

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [AbstractNodeTrxImpl.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/node/AbstractNodeTrxImpl.java):`flushChangedPagesInOperationIfDue`; [JsonNodeTrxImpl.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/node/json/JsonNodeTrxImpl.java) and [XmlNodeTrxImpl.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/node/xml/XmlNodeTrxImpl.java):`remove`; [TransactionIntentLog.java](../bundles/sirix-core/src/main/java/io/sirix/cache/TransactionIntentLog.java):`parkHOTLeaves`; [HOTLeafPage.java](../bundles/sirix-core/src/main/java/io/sirix/index/hot/page/HOTLeafPage.java):`park`, `restoreParked`; [FileChannelWriter.java](../bundles/sirix-core/src/main/java/io/sirix/io/filechannel/FileChannelWriter.java):`writeSpilledBytes`, `readSpilledBytes`
- **Verified by:** [RemovalMemoryBoundTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/node/RemovalMemoryBoundTest.java) (clauses 1 to 5: JSON and XML, with and without indexes, every versioning type, plain and with asynchronous flushes, a removal and a replacement, against one that never flushes); [ParkedIndexLeavesPropertyTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/node/ParkedIndexLeavesPropertyTest.java) (clause 4: random histories whose index leaves leave the memory at random moments); [ParkedIndexLeavesTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/node/ParkedIndexLeavesTest.java) (the bound itself, a commit with every leaf written out, no frame left); [TransactionIntentLogParkedLeavesTest.java](../bundles/sirix-core/src/test/java/io/sirix/cache/TransactionIntentLogParkedLeavesTest.java) (what the log knows of written-out leaves); [HOTCommitNormalizerTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/hot/HOTCommitNormalizerTest.java) (the nodes above written-out leaves); [ParkedIndexLeafFailureTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/node/ParkedIndexLeafFailureTest.java) (clause 6); [RemovalPowerLossTest.java](../bundles/sirix-core/src/test/java/io/sirix/crash/RemovalPowerLossTest.java) (clause 5: a power loss during the removal and its commit)
- **Evidence class:** code+test (local execution)
- **Gap/note:** The inner pages of an index and about 2 KB for each changed index leaf stay on the heap until the commit. A changed leaf of a projection that has side pages stays in the pool. A storage type without a spill file keeps every page, as TXN-709 says for an import.

Removing or replacing one subtree MUST end with a memory pool that does not grow with the subtree, for JSON and for XML, with and without hashes, counts, node history and indexes, on the storage types that can write pages before a commit (FILE_CHANNEL and MEMORY_MAPPED).

1. **Pages of the document.** The removal asks for a flush before each descendant, by the rule an insert follows. Between two flushes the intent log holds at most the pages that start a flush and those that one more descendant touches.
2. **Index leaves.** A changed index leaf counts from its change until the commit, in both flush modes. When the changed leaves reach the bound of the record pages, one eighth of the pool and at least 16, the next flush writes all of them to the spill file and frees their frames. Below that bound none is written. An operation on an index brings back the leaves it asks for; one insert that splits a node may ask for the children of the nodes on its way, at most 32 for each level.
3. **One operation.** A flush publishes nothing (TXN-701), so it may fall inside a removal and inside a compound operation such as a replacement. A commit MUST NOT. Whatever the removal holds of a page, the record of its root included, is read again after a flush.
4. **The same leaf.** A leaf that comes back has the same entries, the same mark of what was changed, and the same relation to its stored fragments. The commit stores the same nodes, index entries and number of bytes as one whose leaves never left the memory.
5. **The revision before.** After a rollback, a close without a commit or a crash at any moment before the commit is durable, the revision before is whole and the next transaction can change it. The spill file belongs to one transaction; what a crash leaves of it is never read.
6. **Failures.** The transaction keeps a checksum of the bytes of each leaf it wrote to the spill file. A failed write, a failed read or other bytes than those MUST end the operation with an error. Half a removal cannot be committed; a rollback undoes it.

Measured with `sirix.allocator.maxSize` of 64 MiB, one removal of the root, in MiB of the pool that were in use at most, during the removal and during the commit:

| Removal | Before | Now |
|---|---|---:|
| JSON, 300,000 records, no index, with and without hashes | pool exhausted | 52 |
| XML, 300,000 records, no index, with and without hashes | pool exhausted | 52 |
| JSON, 1,000,000 records, no index | not run | 52 |
| JSON, 100,000 records, CAS | pool exhausted | 44 |
| JSON, 300,000 records, PATH, CAS and NAME | not run | 52 |
| XML, 100,000 records, PATH, CAS and NAME | pool exhausted | 46 |

**Choice.** Changed index leaves go to the spill file, where one place for each leaf is written again and again, so that the file has at most 64 KiB for each changed leaf. The other way writes them into the data file ahead of the commit. It saves the copy, and it leaves an image that nobody reads in the store for each time a leaf changes after that; an index over texts without an order changes each leaf many times during one removal.

### TXN-711 — Creating an index needs bounded memory

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [IndexBuilder.java](../bundles/sirix-core/src/main/java/io/sirix/index/IndexBuilder.java):`build`; [HOTBulkBuilder.java](../bundles/sirix-core/src/main/java/io/sirix/index/hot/HOTBulkBuilder.java):`build`; [AbstractHOTIndexWriter.java](../bundles/sirix-core/src/main/java/io/sirix/index/hot/AbstractHOTIndexWriter.java):`spliceBulkBuiltRoot`; [AbstractNodeTrxImpl.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/node/AbstractNodeTrxImpl.java):`flushChangedPagesInOperationIfDue`
- **Verified by:** [IndexCreationMemoryBoundTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/node/IndexCreationMemoryBoundTest.java) (clauses 1 to 4); [BulkBuildInPartsTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/hot/BulkBuildInPartsTest.java) (clause 1, and a build that fails); [IndexBuilderQuestionsTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/IndexBuilderQuestionsTest.java) (clause 1, how often the walk asks); [RemovalPowerLossTest.java](../bundles/sirix-core/src/test/java/io/sirix/crash/RemovalPowerLossTest.java):`aPowerLossDuringTheCreationOfIndexesLosesNothing` (clause 5); [ParkedIndexLeafFailureTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/node/ParkedIndexLeafFailureTest.java) (a failed write); [ParallelBulkPrimitiveIndexEquivalenceTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/node/json/ParallelBulkPrimitiveIndexEquivalenceTest.java) (the indexes of a parallel import)
- **Evidence class:** code+test (local execution)
- **Gap/note:** The keys and node keys that the walk over the document collects stay on the heap until the index is built, about the size of the index. The memory pool holds none of them. A transaction with KEEP_OPEN_ASYNC_COMMIT writes no page before a commit, here as during an import or a removal, and keeps every leaf; inside a mutation that allows no commit, a bulk load for one, it writes as the other modes do (TXN-309).

Creating a PATH, CAS or NAME index over a revision that exists, for JSON and for XML, or a valid-time index MUST end with a memory pool that does not grow with the document, on the storage types that can write pages before a commit. TXN-710 holds for the leaves of such an index as it does for changed ones.

1. **While the leaves are built.** At any moment the transaction holds in memory at most the index leaves that start a flush and those of the nodes that are not complete: at most 32 for each level of the index. A valid-time index grows with each record that the walk finds; it asks for a flush before each node of the document, as a removal does. The walk for other indexes MUST NOT ask for each node.
2. **Below the bound** creating an index writes nothing before the commit.
3. **The same store.** The index has the same pages, and the commit stores the same number of bytes, as if no leaf had left the memory. The same holds for several indexes created by one call.
4. **The transaction goes on.** The cursor stands where it stood. A change after the creation, in the same transaction, finds the index; a rollback takes it away.
5. **A crash** at any moment before the commit is durable leaves the revision before whole and without the index, and it can be created again.

Measured with `sirix.allocator.maxSize` of 64 MiB, in MiB of the pool that were in use at most:

| Creation | Before | Now |
|---|---|---:|
| JSON or XML, 200,000 records, CAS | pool exhausted | 52 |
| JSON or XML, 300,000 records, PATH, CAS and NAME | not run | 52 |
| JSON, 60,000 records, valid time | pool exhausted | 37 |

### TXN-801 — Pre-commit hooks

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [PreCommitHook.java](../bundles/sirix-core/src/main/java/io/sirix/api/PreCommitHook.java); [AbstractNodeTrxImpl.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/node/AbstractNodeTrxImpl.java):`commitInternal`; [DatabaseHandle.java](../bundles/sirix-core/src/main/java/io/sirix/access/DatabaseHandle.java):`close`; [AbstractResourceSession.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/node/AbstractResourceSession.java):`close`
- **Verified by:** [DatabaseNotificationLifecycleTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/DatabaseNotificationLifecycleTest.java):`preHookVetoRemainsSynchronousAndRetryable`, `allLifecycleEntryPointsRejectCallbackReentry`, `timedCommitResumesAfterTemporaryAdmissionRefusal`; [PreCommitHookChangesTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/node/PreCommitHookChangesTest.java): a change of a record is not permitted, and an import that commits by itself stays as it is
- **Evidence class:** code+test (source inspection)
- **Gap/note:** Synchronous veto, callback guards and skipped scheduled ticks have source-mapped regressions. Full default-CI conformance is not asserted here.

Pre-commit hooks MUST run synchronously inside the writer transaction before durability; their permitted mutations participate in that commit. A hook MUST NOT end a transaction of the same database. Reentrant commit, rollback, truncate or close, including through another resource session or database handle, MUST immediately throw `IllegalStateException` before taking a lock or waiting. A pre-hook failure before durability follows TXN-305. Temporary notification retirement MAY reject hook admission before publication; a scheduled commit MUST preserve later ticks after this transient refusal.

### TXN-802 — Post-commit dispatcher and view

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [PostCommitHook.java](../bundles/sirix-core/src/main/java/io/sirix/api/PostCommitHook.java):`postCommit`; [AbstractNodeTrxImpl.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/node/AbstractNodeTrxImpl.java):`commitInternal`; [AbstractNodeTrxImpl.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/node/AbstractNodeTrxImpl.java):`asyncCommitInternal`
- **Verified by:** [DatabaseNotificationLifecycleTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/DatabaseNotificationLifecycleTest.java):`asyncDurabilityAndBlockedDeliveryDoNotBlockSuccessorOrWriterClose`, `notificationViewUsesDurableRootWhilePendingCleanupIsBlocked`; [NodeTransactionAbortLifecycleTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/node/NodeTransactionAbortLifecycleTest.java)
- **Evidence class:** code+test (source inspection)
- **Gap/note:** The dispatcher and independent committed views are implemented. Delivery is best effort under TXN-805; durable replay/resume remains follow-up work.

Post-commit notifications MUST be asynchronous on a dedicated per-database dispatcher, ordered per resource. Every notification MUST carry its resource-local committed revision number. The dispatcher MUST supply a fresh read-only view of exactly that committed revision, initially at the document root. Commit MUST NOT wait for listener delivery or execute callbacks on the committing thread. Listener failure MUST NOT roll back durable data or poison its successor. No mutable successor transaction may be passed as the view. Delivery and overflow follow TXN-805; explicit listener exceptions and close follow TXN-803/806.

Opening a resource that needs no derived initialization MUST NOT retire notification admission,
including a cold JSON open with valid-time paths but no declared derived index. Direct and handle
opens MUST preserve subsequent pre-hook and notification delivery while an unrelated listener is
active. Actual initialization MUST revalidate its need after quiescence and before changing state.
Regression mapping: `DatabaseNotificationLifecycleTest.sessionOpenWithoutDerivedDeclarationsPreservesAdmission`
covers cold/warm direct/handle opens; `eagerDerivedRebuildQuiescesOutsideSessionAdmission`
covers actual initialization.

### TXN-803 — Bounded listener shutdown

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [DatabaseHandle.java](../bundles/sirix-core/src/main/java/io/sirix/access/DatabaseHandle.java):`close`; [LocalDatabase.java](../bundles/sirix-core/src/main/java/io/sirix/access/LocalDatabase.java):`close`; [AbstractResourceSession.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/node/AbstractResourceSession.java):`close`
- **Verified by:** [DatabaseNotificationLifecycleTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/DatabaseNotificationLifecycleTest.java):`unreturnedDeliveryRetainsReadersDropsQueueAndAllowsRetry`, `blockedPreHookCannotPinAnExternalCloserForever`
- **Evidence class:** code+test (source inspection)
- **Gap/note:** Bounded retirement retains active callback dependencies for retry instead of freeing them. Timeout configuration is owned by CONF-201; this mapping does not certify every boundary value.

Database, handle and session close MUST stop notification admission and wait at most the configured timeout for admitted delivery. At the bound they MUST abandon remaining queued work with a logged warning. If an active callback still owns readers, close MUST report timeout and retain those readers and their storage/registration dependencies for retry; it MUST NOT free state under that callback. Overlapping retirement scopes MUST keep admission paused until the final scope leaves. Publications from other still-open sessions MAY be deferred during retirement, subject to TXN-805; final database close discards them. Writer close MUST fence its physical workers but MUST NOT wait for independent post-notification views. Configuration is owned by CONF-201.

### TXN-804 — Close from every callback context

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [DatabaseHandle.java](../bundles/sirix-core/src/main/java/io/sirix/access/DatabaseHandle.java):`close`; [LocalDatabase.java](../bundles/sirix-core/src/main/java/io/sirix/access/LocalDatabase.java):`close`; [Databases.java](../bundles/sirix-core/src/main/java/io/sirix/access/Databases.java); [AbstractResourceSession.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/node/AbstractResourceSession.java):`close`; [NodeStorageEngineWriter.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/page/NodeStorageEngineWriter.java):`truncateTo`
- **Verified by:** [DatabaseNotificationLifecycleTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/DatabaseNotificationLifecycleTest.java):`allLifecycleEntryPointsRejectCallbackReentry`, `closedHandleCreationRejectsCallbackReentry`, `closingHandleRejectsCallbackBeforeItsClosingWait`, `callbackRejectsBeforeWaitingOnAnOuterMutationGate`, `callbackScopeRestoresItsCallerAfterSuccessOrFailure`
- **Evidence class:** code+test (source inspection)
- **Gap/note:** Same-database guards cover handle, session, writer, page, mutation-gate and manager/shutdown forwarding. Source-mapped regressions are not a claim of complete default-CI conformance.

Lifecycle calls from any pre-commit hook or post-commit listener targeting the same database, including another handle, session or writer, MUST immediately throw `IllegalStateException` before lock acquisition or waiting. This includes an already-closing handle, mutation-gate entry, page-writer truncation, database-manager and shutdown forwarding. Callback rejection takes precedence over resource-creation argument validation and an already-closed target handle, and its diagnostic MUST identify the callback restriction. A dispatcher MUST NOT wait for itself. Independent read-only work and lifecycle operations on a different database remain permitted.

### TXN-805 — Revision-token replay and bounded queue

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [DatabaseNotifications.java](../bundles/sirix-core/src/main/java/io/sirix/access/DatabaseNotifications.java):`submit`, `retireHistory`; [AbstractResourceSession.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/node/AbstractResourceSession.java):`setLastCommittedUberPage`
- **Verified by:** [DatabaseNotificationLifecycleTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/DatabaseNotificationLifecycleTest.java):`saturatedNotificationsDoNotBlockDurableCommits`, `capacityCoversMixedBacklogsAndAbandonment`, `deferredPublicationPreventsHistoryReuse`, `deferredHistoryAdmissionIsScopedToRemovedRevisions`
- **Evidence class:** code+test (source inspection)
- **Gap/note:** The later bounded, non-blocking queue decision supersedes mandatory replay in this change. Resume registration, durable replay and HistoryLostException are deferred; revision reuse after truncation requires a future timeline-aware token.

The dispatcher MUST bound retained notification work across the active job, executor queue and retirement-deferred jobs together. Overflow MUST drop the new job with a warning, without waiting for consumers, running callbacks on the committing thread or vetoing durable publication. Each admitted job runs at most once; source closure, submission failure, timeout or shutdown MAY prevent delivery. Publication can be observed more than once, so handlers SHOULD be idempotent. Hooks expose the committed revision through their view; revision listeners receive it directly. Revision numbers can be reissued after truncation and MUST NOT be presented as durable replay cursors. Destructive history maintenance MUST refuse before invalidating a revision required by a deferred job for that resource, preserving history and work for retry after delivery. Replay/resume is outside this change. Capacity configuration is owned by CONF-201.

### TXN-806 — Listener failure and callback view ownership

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [PostCommitHook.java](../bundles/sirix-core/src/main/java/io/sirix/api/PostCommitHook.java):`postCommit`; [AbstractNodeTrxImpl.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/node/AbstractNodeTrxImpl.java):`commitInternal`; [NodeReadOnlyTrx.java](../bundles/sirix-core/src/main/java/io/sirix/api/NodeReadOnlyTrx.java):`close`; [AbstractResourceSession.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/node/AbstractResourceSession.java):`beginNodeReadOnlyTrx`
- **Verified by:** [DatabaseNotificationLifecycleTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/DatabaseNotificationLifecycleTest.java):`notificationErrorCannotVetoDurabilityOrSkipTheNextView`, `unreturnedDeliveryRetainsReadersDropsQueueAndAllowsRetry`; [NodeTransactionAbortLifecycleTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/node/NodeTransactionAbortLifecycleTest.java)
- **Evidence class:** code+test (source inspection)
- **Gap/note:** Dispatcher-owned revision views and logged failure isolation are implemented. No automatic callback retry or explicit resume API is provided.

A listener exception MUST be logged and MUST NOT trigger automatic retry of that failed delivery. A delivery means a callback invocation, not an acknowledgement of successful application processing. The dispatcher MUST open and close the read-only revision view; it MUST be valid only during that callback and MUST NOT be retained or used afterwards. Retained references MUST fail safely rather than read a mutable successor or freed storage. A callback still running at the close deadline retains backing ownership under TXN-803 until a later retirement attempt can complete.

### TXN-901 — Descendant count definition and exactness

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [AbstractNodeHashing.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/node/AbstractNodeHashing.java); [JsonHashingMutation.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/node/json/JsonHashingMutation.java); [AbstractNodeReadOnlyTrx.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/node/AbstractNodeReadOnlyTrx.java):`getDescendantCount`; [PathSummaryWriter.java](../bundles/sirix-core/src/main/java/io/sirix/index/path/summary/PathSummaryWriter.java); [DescendantCountMaintenance.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/node/DescendantCountMaintenance.java):`forDocument`, `forPathSummary`
- **Verified by:** [DescendantCountExactnessConformanceTest.java](../bundles/sirix-core/src/test/java/io/sirix/counts/DescendantCountExactnessConformanceTest.java):`randomSequencesKeepCountsExact`, enabled since descendant-count step 2 of [CountSteps.java](../bundles/sirix-core/src/test/java/io/sirix/counts/CountSteps.java). Also carrying this requirement since step 2: `rowKeepsCountsExact` of [DescendantCountMaintenanceConformanceTest.java](../bundles/sirix-core/src/test/java/io/sirix/counts/DescendantCountMaintenanceConformanceTest.java), `returnsExactCountsWithCounts` and `rootAndEmptyContainerCounts` of [DescendantCountApiConformanceTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/node/DescendantCountApiConformanceTest.java), and `fullMetadataEmitsCountsExactlyWithCounts` of [RestDescendantCountMetadataConformanceTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/crud/RestDescendantCountMetadataConformanceTest.kt). Always running: [BulkImportDescendantCountTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/node/json/BulkImportDescendantCountTest.java):`bulkImportStoresExactCounts`, `bulkImportWithoutCountsStoresNone` (the bulk page assembler and the parallel importer store exact counts, and none on a resource without counts); [JsonNodeTrxImplTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/node/json/JsonNodeTrxImplTest.java):`cursorInsertsInSwitchedBulkModeAreMaintained` (cursor inserts under externally switched bulk insertion); [XmlAutoCommitMoveAndImportTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/node/xml/XmlAutoCommitMoveAndImportTest.java):`moveToFirstChildAcrossAnAutoCommit`, `moveToRightSiblingAcrossAnAutoCommit`, `autoCommittingImportPublishesExactRevisions` (XML moves and subtree imports across an automatic commit); [RestReplacementCountsAndHashesTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/crud/RestReplacementCountsAndHashesTest.kt):`replacementStoresCountsAndHashes` (a resource replaced through PUT). [JsonStructuralFuzzTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/node/json/JsonStructuralFuzzTest.java) checks counts only on hashed resources. Still planned for step 3: `everyIntermediateRevisionIsExact` of [ImportCommitBoundaryConformanceTest.java](../bundles/sirix-core/src/test/java/io/sirix/counts/ImportCommitBoundaryConformanceTest.java), `corpusImportEqualsOneAtATimeInsertion` and `additionalStreamingInputsEqualTheReference` of [StreamingImportEquivalenceConformanceTest.java](../bundles/sirix-core/src/test/java/io/sirix/counts/StreamingImportEquivalenceConformanceTest.java), and `creationEqualsTheReference` of [RestStreamingImportEquivalenceConformanceTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/crud/RestStreamingImportEquivalenceConformanceTest.kt); they check exactness under the close-time computation of TXN-903. The exactness test is a property test for JSON and XML on resources with counts on and `hashKind` NONE and ROLLING. It generates random sequences of every mutation kind in the TXN-902 table, mixed with subtree imports, explicit commits, auto-commits, rollbacks and reverts. After every operation, the writer's view is checked. After the sequence, each committed revision is checked through a read-only transaction after cold reopen. The check compares every container's count with an independent oracle. The oracle counts the records of the subtree by walking first-child and right-sibling links under the definition below, and expects 0 for every leaf. The same sequence run with hashing on and off holds identical counts in every revision. The same oracle checks every path-summary node against the path summary's own tree, in the writer's view after every operation and in every committed revision.
- **Evidence class:** code+test (source inspection)
- **Gap/note:** Decided by the maintainer on 2026-11-28 (Q1 A, Q2 A; JSON and XML follow the same rule). Since descendant-count step 2 counts are stored and maintained exactly when `descendantCounts` is true, under both hash kinds: with `hashKind` NONE `DescendantCountMaintenance.forDocument` maintains the document counts, with ROLLING the hash maintenance carries them, and `forPathSummary` maintains the path-summary counts whenever counts are on. On a resource without counts no count is modified, including by the XML remove that merges text nodes. A JSON or XML subtree import outside an auto-committing transaction counts its records in one pass after the import, which step 3 (TXN-903) replaces with close-time computation. Inside an auto-committing transaction, and inside a bulk mode the caller switched on, imports maintain counts per insert, so every published revision is exact. The bulk page assembler and the parallel importer store counts at each container's close. The supported hash kinds are defined by [CONF-111](CONF-configuration.md#conf-111--supported-hash-kinds). TXN-902 forbids count modifications when counts are off and requires the exact removal/merge delta when counts are on, under every hash kind; counts may never be negative. Known gap: an XML import asked for a sibling position whose text starts with a comment or a processing instruction is placed below the cursor instead of beside it, a defect present before descendant counts; with `hashKind` NONE its counts are exact for the tree as stored ([SubtreeImportPositionCountTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/node/SubtreeImportPositionCountTest.java)), with ROLLING its counts and its ancestors' hashes are wrong until the placement is fixed ([write-up](../docs/postmortems/xml-import-leading-records-uncounted.md)).

On a resource whose `descendantCounts` is true (CONF-110), the descendant count of a container
record (FMT-501) is the number of counted records in its subtree, excluding the record itself.
Every JSON document record is counted, and a fused object member counts once, because its key and
its value are one record. The XML `ELEMENT`, `TEXT`, `COMMENT` and `PROCESSING_INSTRUCTION`
records are counted. XML `ATTRIBUTE` and `NAMESPACE` records are not counted, at any depth. The
document root's count is therefore the number of counted records in the revision. A leaf's count
is 0.

Every committed revision, including an intermediate revision published by an auto-commit during an
import, MUST store the exact count in every container. No committed revision MAY expose a partial,
stale or zero stand-in. Counts MUST NOT depend on the hash kind: the same content MUST hold the same
counts with hashing on and off. Within a write transaction, counts MUST be exact as TXN-902
(ordinary operations) and TXN-903 (streaming imports) state. A count-only change MUST NOT stamp
either revision field of a record (VER-206).

On such a resource, each path-summary node also stores a descendant count (FMT-501). It is the
number of path nodes below it in that revision's path summary, excluding itself. Path nodes are not
counted in any document record's count, and document records are not counted in a path node's.
Whenever a path node is created, removed or moved to another parent, the writer MUST apply the
delta to each of its path-summary ancestors in the same operation, with at most one count
modification per path-summary ancestor whose count changes. Every committed revision MUST store
the exact count in every path node. On a resource without counts, path nodes store none.

### TXN-902 — Per-operation maintenance in ordinary transactions

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [AbstractNodeHashing.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/node/AbstractNodeHashing.java):`adaptHashesWithAdd`, `adaptHashesWithRemove`, `adaptHashedWithUpdate`, `rollingAdd`, `rollingRemove`; [JsonHashingMutation.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/node/json/JsonHashingMutation.java):`capturePath`, `finish`; [JsonNodeTrxImpl.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/node/json/JsonNodeTrxImpl.java); [XmlNodeTrxImpl.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/node/xml/XmlNodeTrxImpl.java):`moveSubtreeToFirstChild`, `copySubtreeAsFirstChild`; [DescendantCountMaintenance.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/node/DescendantCountMaintenance.java):`begin`, `add`, `end`, `applyCollected`, `discard`
- **Verified by:** [DescendantCountMaintenanceConformanceTest.java](../bundles/sirix-core/src/test/java/io/sirix/counts/DescendantCountMaintenanceConformanceTest.java):`rowKeepsCountsExact`, `countsOffMergingRemoveModifiesNoCount`, enabled since descendant-count step 2 of [CountSteps.java](../bundles/sirix-core/src/test/java/io/sirix/counts/CountSteps.java); `randomSequencesKeepCountsExact` of [DescendantCountExactnessConformanceTest.java](../bundles/sirix-core/src/test/java/io/sirix/counts/DescendantCountExactnessConformanceTest.java) also carries this requirement. The maintenance test is table-driven, with one row per mutation kind in the table below, for JSON and XML. Each row runs at anchor depths 1, 2 and 8, with counts on and `hashKind` NONE and ROLLING. After each operation returns, the test compares every container in the writer's view with the TXN-901 oracle. With NONE, a record-modification counter shows that exactly the containers whose count changes were modified for counts, each once. Rows with zero net delta on every ancestor show no container modification. A rollback right after each row restores the previous counts. XML normalization rows cover copying text into adjacent text (no new record), replacing `x` in `<r>a<x/>b</r>` with text (two records removed), `setValue("")` on text (one record removed), and moving `x` into `dst` in `<r>a<x/>b<dst/></r>` (`r` changes from 4 descendants to 3, and `dst` from 0 to 1). The move modifies the common ancestor `r` for counts. A counts-off regression under `hashKind` NONE removes a node between two text nodes: the texts merge and no count is modified. The same removal runs with counts on under NONE and ROLLING and subtracts the counted subtree size plus the merged-away text record from every ancestor. XML attribute and namespace insertions and removals at each tested depth leave every document descendant count unchanged and make zero document count modifications. No count becomes negative in any row. [NegativeDescendantCountRefusalTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/node/NegativeDescendantCountRefusalTest.java):`removalBelowAnInconsistentCountCommitsNothing` always runs. No public operation produces a negative delta on an exact resource, so it first makes one stored count inconsistent through a test-only write. The removal below that container then fails with `IllegalStateException`, the transaction is rollback-only and its commit is refused, and after rollback and cold reopen the resource shows the state from before the transaction: the same revisions, counts and hashes. It runs with and without node hashes, for JSON and XML, with the inconsistent count on the removed leaf's parent and on its grandparent. `aRefusedApplicationMarksTheTransactionRollbackOnly` of [DescendantCountMaintenanceTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/node/DescendantCountMaintenanceTest.java) carries the rollback-only sentence where no operation wraps the application, as at the close of a compound operation's count bracket: one of two collected chains is stored before the other's delta is refused, and the commit of that transaction is then refused. The numeric work bounds belong to TXN-907.
- **Evidence class:** code+test (source inspection)
- **Gap/note:** Decided by the maintainer on 2026-11-28 (Q1 A): per-operation maintenance, as for hashes today, so counts are exact at all times while the touched pages are still in memory. A delta table applied on page flush, read or commit (option Q1 B) returns only if TXN-908's gate fails for this design. Bundling the work at commit (Q1 C) was dropped, because a long transaction's pages may already have been flushed. Implemented since descendant-count step 2: with `hashKind` NONE `DescendantCountMaintenance` applies each operation's net delta along the affected ancestor chains, and with ROLLING the hash maintenance carries the document counts. A JSON or XML subtree import outside an auto-committing transaction still counts its records in one pass after the import, which step 3 (TXN-903) replaces; inside an auto-committing transaction and inside a bulk mode the caller switched on, imports maintain counts per insert. Negative counts: an operation whose delta would make a count negative fails with `IllegalStateException`, never stores the value and marks the transaction rollback-only. The failure is raised when the count walk reaches that container, after the operation's own structural change, under both hash kinds. The requirement said "MUST fail before it changes any record" until 2026-12-05, when it was clarified to the present sentence. A check before the first change needs a walk of the whole ancestor chain before every removing or moving operation, which exceeds TXN-907 clause 1's read bound for chains deeper than *c*. The observable guarantee is unchanged: a negative count is never stored and nothing the transaction changed can commit. Decided by the maintainer on 2026-12-05: the guarantee is that a negative count is never stored and nothing the transaction changed can commit; checking every ancestor before the change would break TXN-907 clause 1. With exact stored counts the case cannot occur; it needs counts that are already inconsistent.

In a transaction that is not running a streaming import (TXN-903), every operation that changes a
container's count MUST leave every container's stored count exact when the operation returns. The
writer's own reads, and a commit at any point, therefore see exact counts. Maintenance MUST happen
per operation, while the affected records are still in the transaction's intent log. It MUST NOT
be deferred to commit.

Each operation MUST apply its net delta only along the affected ancestor chains, with at most one
count modification per container whose count changes. The delta for each container MUST equal the
number of counted records actually added to its subtree minus those actually removed, after XML
normalization. This includes adjacent-text merges and removal of text whose value becomes empty.
Count maintenance MUST NOT read a sibling or descendant record solely to compute the delta; it
MUST use the stored subtree count and the record additions and removals already known to the
mutation. For a subtree rooted at a counted record (TXN-901), its counted size is its root's
stored count plus one (a counted leaf's count is derived as 0). XML attributes and namespaces
contribute zero, at any depth, and their insertion or removal MUST make zero document count
modifications. The *s* + 1 shortcuts below apply only to subtrees rooted at counted records.
The deltas in this table are incorporated into the requirement (*s* is the stored count of the
counted subtree root concerned):

| Operation | Count delta | Containers modified for counts |
|---|---|---|
| insert a counted leaf or an empty container | actual counted records added minus removed after normalization; +1 without normalization | every ancestor whose net count changes |
| insert or copy a subtree rooted at a counted record outside a streaming import | actual counted records added minus removed after normalization; +(*s* + 1) without normalization | every ancestor whose net count changes; counts inside the new subtree are computed while it is written |
| remove a counted record or a subtree rooted at one | −(*s* + 1), minus any additional counted records removed by normalization | every ancestor whose net count changes |
| move a subtree rooted at a counted record | −(*s* + 1) on the old position's chain, +(*s* + 1) on the new position's chain, plus each chain's net normalization delta | every ancestor whose net count changes, including common ancestors when text merges remove records; a common ancestor with zero net delta MUST NOT be modified for counts |
| replace a subtree rooted at a counted record, or change a JSON value's type (JAPI-301) | actual counted records added minus removed after normalization; (*s*new + 1) − (*s*old + 1) without normalization | every ancestor whose net count changes, including common ancestors of the replaced records and merged text |
| XML remove that merges the two adjacent text nodes | −(*s* + 1) − 1 | every ancestor of the removed root |
| XML text insert or copy merged into an adjacent text node, removing no existing record | 0 | none |
| value update or same-kind scalar replacement that adds or removes no counted record; name change; XML attribute or namespace insert, remove or value change | 0 | none |
| XML text value set to empty, removing its record | −1, minus any additional counted records removed by normalization | every ancestor whose net count changes |

An operation MUST NOT modify any ancestor whose net count delta is zero. With node hashing on, hash
maintenance still modifies ancestors for these operations, as it does today. This requirement
constrains only the count work.

On a resource without counts, no operation MAY modify a count, including the XML remove that merges
text nodes. On every resource, a count MUST never become negative. An operation whose delta would
drive a container's count below zero MUST fail without storing the negative value and MUST mark
the transaction rollback-only, so nothing the transaction changed is committed.

### TXN-903 — Close-time computation during streaming imports

- **Level:** MUST
- **Status:** proposed
- **Since:** 1.0
- **Code:** [AbstractNodeTrxImpl.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/node/AbstractNodeTrxImpl.java):`setBulkInsertion`, `storeImportedSubtreeCounts`; [XmlNodeTrxImpl.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/node/xml/XmlNodeTrxImpl.java):`insertSubtree`, `storeImportedCounts`; [XmlNodeHashing.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/node/xml/XmlNodeHashing.java):`inserted`, `closeElement`, `finishImport`; [JsonNodeTrxImpl.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/node/json/JsonNodeTrxImpl.java):`insertSubtreeInternal`, `repairBulkInsertHashes`; [JsonHashingMutation.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/node/json/JsonHashingMutation.java):`addNewSubtree`; [JsonShredder.java](../bundles/sirix-core/src/main/java/io/sirix/service/json/shredder/JsonShredder.java); [XmlShredder.java](../bundles/sirix-core/src/main/java/io/sirix/service/xml/shredder/XmlShredder.java); [KotlinJsonStreamingShredder.kt](../bundles/sirix-rest-api/src/main/kotlin/io/sirix/rest/KotlinJsonStreamingShredder.kt); [BulkJsonTreeAssembler.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/node/json/BulkJsonTreeAssembler.java):`closeContainer`, `refuseUnsupportedShape`; [ParallelBulkJsonImporter.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/node/json/ParallelBulkJsonImporter.java):`refuseUnsupportedShape`
- **Verified by:** Written ahead of the implementation and disabled until descendant-count step 3 of [CountSteps.java](../bundles/sirix-core/src/test/java/io/sirix/counts/CountSteps.java): [StreamingImportEquivalenceConformanceTest.java](../bundles/sirix-core/src/test/java/io/sirix/counts/StreamingImportEquivalenceConformanceTest.java); [RestStreamingImportEquivalenceConformanceTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/crud/RestStreamingImportEquivalenceConformanceTest.kt). No enabled test is mapped yet. [BulkAssemblyEquivalenceOracleTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/node/json/BulkAssemblyEquivalenceOracleTest.java) is the precedent for comparing an import path with the cursor path. **Planned:** StreamingImportEquivalenceConformance. Corpora: a flat array of 100,000 scalars; 10,000 objects nested to depth 64; a mixed JSON document; an XML document with attributes, namespaces and mixed text. Each corpus is imported through every streaming path: `insertSubtreeAs*` in every position under a non-root anchor at depth 3, the REST streaming shredder, the bulk page assembler, and the parallel importer with 1 and 4 workers. Child-mode cases also insert into an existing empty container `P`: importing `[1]` into a JSON array increases `P`'s count by 2, and importing `<x/>` into an XML element increases it by 1. Forest cases cover automatic root skipping when importing `{"a":1,"b":2}` into an existing object `P`, and explicit `SkipRootToken.YES` with arrays of scalars and mixed scalar/container roots in every supported child and sibling position. The object import increases `P`'s count by 2, with no imported wrapper. Empty skipped objects and arrays add zero records. A modification counter must show one combined ancestor update per import boundary, with no count modification for zero net deltas. The test compares the stored counts record by record with the TXN-901 oracle. With ROLLING, it compares the stored hashes with those of the same records inserted one at a time in document order in an ordinary transaction (TXN-902). XML cases include `<r a="v"/>`, `<p:r xmlns:p="urn:r"/>`, and nested elements with both attributes and namespaces. The empty elements' descendant counts must be 0 while their hashes include their attribute and namespace contributions. Vary attribute values and namespace URIs and compare each result with its per-operation reference. Frontier cases include `{"a":{},"b":{}}`, adjacent fused primitive members of every primitive kind, arrays and mixed container/scalar siblings, with and without skipped roots. Insert before and after existing boundary siblings in every supported position. The TXN-904 C/D fixture closes a large imported object C before D's insertion preflight auto-commits and reinstantiates the writer. C remains the left neighbour at the current insertion position; compare counts and ROLLING hashes after D relinks it and after cold reopen, with zero re-reads when the reservation fits. Compare hashes after a sibling closes, after its next sibling changes its links, at every commit boundary and after cold reopen. Interpose storage epochs and use both a full and a tiny pin reservation (TXN-904). The per-operation reference must reject a stale own hash or a parent/forest sum retaining the old contribution. It also runs, on JSON and XML, a non-streamed edit inside bulk mode between two imports. The bulk page assembler and the parallel importer must accept a resource with counts on and hashing off. A parse error part-way through leaves the transaction rollback-only and the previous revision's counts intact.
- **Evidence class:** doc-only (unverified); decided target has unverified implementation gaps
- **Gap/note:** Decided by the maintainer on 2026-11-28 (Q1b A). XML with ROLLING folds the records in document order with one frame per open element (`XmlNodeHashing.inserted`, `finishImport`, TXN-909 clause 6). Where an auto-commit can publish an intermediate revision it maintains hashes and counts per insert. XML with counts alone still uses a postorder traversal (`storeImportedSubtreeCounts`). JSON outside auto-commit runs a repair walk (`JsonHashingMutation.addNewSubtree`, which builds a `PostOrderAxis`). JSON with auto-commit maintains them per insert. The count-only and JSON walks read back pages that a storage-only epoch may already have flushed. The JSON repair walk computes a container's own hash from the finished record, while the per-operation path takes it when the record is created, so today the two can store different hashes for the same content. The bulk page assembler and the parallel importer refuse any resource with hashing on. Since descendant-count step 2 both already store each container's count at its single close-time fixup, from a running count of the records created (the parallel importer adds each adopted chunk's total); `BulkImportDescendantCountTest` checks them against the oracle. The rest of this requirement is step 3.

A *streaming import* is an insertion in which the writer creates a subtree or a forest of sibling
roots in document order from a token stream. A skipped input wrapper creates no record and
contributes no count or hash. Streaming imports are the JSON and XML subtree insertions
(`insertSubtreeAs*`), any shredder that enables bulk insertion through `setBulkInsertion(true)`,
the bulk page assembler and the parallel bulk importer. During a streaming import the writer MUST
compute counts, and hashes when hashing is on, at each container's close:

1. For each open container, the writer MUST keep a running count of the counted records (TXN-901)
   created since that container opened. With ROLLING it MUST also keep the container's own hash
   plus 77081 times the sum of the current hashes of its closed children. A container's own hash
   MUST use the same record fields as the ordinary insertion path. An own hash captured at opening
   MUST NOT be assumed final when those fields change. For an XML element, the sum MUST also
   include the hashes of its attribute and namespace records, exactly once as those records
   are inserted, as in the per-operation path. Those records MUST contribute zero
   to its count. ROLLING is the only enabled hash kind in 1.0 (CONF-111).
2. When a container closes, the writer MUST store its count and, with ROLLING, its current hash,
   including any XML attribute and namespace contributions. Its own hash MUST be computed from
   the fields used by the ordinary path at that point. If its parent is an open container
   created by this import, it MUST add the closed container's count + 1 and its current hash to
   that parent's running values, with the hash addition only under ROLLING. Contributions from
   imported roots, including scalar roots, MUST be combined for the import boundary in item 4;
   closing a root MUST NOT separately update the pre-existing ancestor chain.
3. A count MUST NOT be derived from node-key arithmetic: XML attribute and namespace records, and
   other allocations, share the key space.
4. The *insertion parent* is the existing container receiving the imported roots. It is determined
   by the insertion position even for an empty forest: in child modes it is the insertion
   container itself; in sibling modes it is the anchor sibling's parent. The affected chain runs
   from the insertion parent through the document root, inclusive. An *import boundary* is the
   end of the whole import or a commit boundary during it (TXN-905). At each boundary, the writer
   MUST apply the combined net count delta of all imported roots present so far along that chain.
   With ROLLING it MUST update the hashes along that chain from the corrected root hash
   contributions and changes to pre-existing boundary siblings, as in the per-operation path.
   A correction to an earlier root MUST replace its previous contribution in the forest aggregate,
   including when that root appeared in an earlier committed prefix. Each delta is since the
   previous boundary, or since import began if none occurred, and includes normalization under
   TXN-902. Each container whose count or hash changes MUST be modified exactly once at the boundary, not once per imported
   root or record. An unchanged count MUST NOT be modified for counts. This MUST hold for one
   root, a skipped-root forest, and an empty forest, without requiring an imported outer
   container's close event.

With ROLLING, changing a closed child's sibling links at the streaming frontier MUST refresh its
own hash from the updated record fields, as the ordinary insertion path does through
`JsonHashingMutation`. An own hash covers the left sibling key and not the right one
([TXN-909](#txn-909--what-a-nodes-hash-covers)), so this applies to every record that gets a new
left sibling, container records, scalar records and fused primitive members alike, including
imported roots and pre-existing boundary siblings. For a container, the writer MUST replace the old
own-hash component while preserving its accumulated child, attribute and namespace contributions,
and MUST store the corrected aggregate in the record.
For a leaf it MUST refresh the derived hash. It MUST replace the old contribution in the parent's running sum or the forest aggregate before that
aggregate is used again. It MUST NOT add the corrected contribution a second time or traverse an
unchanged child prefix. A hash correction alone MUST NOT modify a count. Pages needed by these
frontier writes follow TXN-904's definition, record lifetime, reservation and exhaustion rules.
This includes a closed imported sibling awaiting relinking after a commit boundary and writer
reinstantiation.

The result at each import boundary MUST equal what TXN-902 produces when the same records are
inserted one at a time in document order: identical counts on every container and, with ROLLING,
identical hashes from the fields of that boundary's content, including corrected sibling links.
A resource's hashes and counts therefore do not depend on how its content arrived. The import MUST
NOT run a separate pass over the imported content after it ends. In particular, close-time
computation replaces separate hash traversals and the JSON repair walk
(`JsonHashingMutation.addNewSubtree`). A record page the import wrote MUST NOT be read back for
structural, count or hash work while its
live pages fit within the reservation of TXN-904. If that reservation is exhausted, the additional
reads follow TXN-904 and MUST be counted and reported under TXN-907.

A mutation in bulk mode that does not append at the streaming frontier MUST use TXN-902, for
example an edit elsewhere in the document between two imports. Every streaming path MUST maintain
counts. A path MAY refuse a resource with hashing on before it writes anything, as the bulk page
assembler and the parallel importer do today. No path MAY refuse a resource only because its
counts are on. The bulk page assembler MUST store each container's count at that container's
single close-time fixup. The parallel bulk importer MUST compute each chunk's counts within the
chunk, and MUST add each adopted chunk's total to the coordinator's open containers in document
order. Both MUST accept a resource with counts on and hashing off, which is the 1.0 default. A container
that is still open MAY show a partial count to the importing transaction itself. It MUST be exact
when it closes and at every commit boundary (TXN-905).

### TXN-904 — Import pin reservation and exhaustion

- **Level:** MUST
- **Status:** proposed
- **Since:** 1.0
- **Code:** [AbstractNodeTrxImpl.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/node/AbstractNodeTrxImpl.java):`flushIntermediateAsyncEpoch`, `supportsStorageEpochRotation`; [NodeStorageEngineWriter.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/page/NodeStorageEngineWriter.java):`asyncFlushStorageEpoch`, `asyncFlush`, `isStorageEpochLogBoundaryReached`; [KeyValueLeafPage.java](../bundles/sirix-core/src/main/java/io/sirix/page/KeyValueLeafPage.java); [PageContainer.java](../bundles/sirix-core/src/main/java/io/sirix/cache/PageContainer.java); [TransactionIntentLog.java](../bundles/sirix-core/src/main/java/io/sirix/cache/TransactionIntentLog.java):`pinUnflushableEntries`, `pinnedEntries`, `pinnedRefs`, `forwardedEntries`, `PINNED_GENERATION`; [JsonShredder.java](../bundles/sirix-core/src/main/java/io/sirix/service/json/shredder/JsonShredder.java); [XmlShredder.java](../bundles/sirix-core/src/main/java/io/sirix/service/xml/shredder/XmlShredder.java)
- **Verified by:** Written ahead of the implementation and disabled until descendant-count step 3 of [CountSteps.java](../bundles/sirix-core/src/test/java/io/sirix/counts/CountSteps.java): [ImportPinReservationConformanceTest.java](../bundles/sirix-core/src/test/java/io/sirix/counts/ImportPinReservationConformanceTest.java); [ImportReservationExhaustionConformanceTest.java](../bundles/sirix-core/src/test/java/io/sirix/counts/ImportReservationExhaustionConformanceTest.java); [ImportPinRegionConformanceTest.java](../bundles/sirix-core/src/test/java/io/sirix/counts/ImportPinRegionConformanceTest.java). No enabled test is mapped yet. **Planned:** ImportPinReservationConformance. JSON and XML imports write at least eight times a small storage-epoch intent-log bound, in plain transactions and KEEP_OPEN_ASYNC_FLUSH. Corpora include a top-level array of 100,000 objects and a chain within the configured nesting limit, with more than one page of leaves between nested openings. With the full reservation, counters must show zero re-reads for structural, count or hash work, no background/epoch write or release of pinned pages, spilling of other pages, and pin bytes within the reservation. Exercise the configured nesting limit and refusal beyond it; raising the limit must grow the reservation by the corresponding record-page frames. The reservation must use the active-path definition and sizing below, including the pre-existing depth of the insertion point. A dedicated ImportReservationExhaustionConformance uses a tiny reservation, legal nesting and distinct pages for parent and child containers. It forces eviction before inserting another child, before inserting a sibling after a nested close, before frontier hash correction, and before close and commit stamping. It also runs parallel imports and a raised nesting limit. The import must succeed, with counts against the TXN-901 oracle and ROLLING hashes against one-at-a-time insertion, in every intermediate revision and after cold reopen. Every exhaustion re-read must appear in the work counter and the one WARN summary, with the exhaustion depth. No read schedule or numeric reread bound is asserted. A fitting import must show zero re-reads and no exhaustion warning. ImportPinRegionConformance checks the intent-log mechanics. At a background or storage-epoch flush, pages holding records on the active-path frontier defined below must join the pinned region (`PINNED_GENERATION`) and survive the flush unwritten. A skipped-root forest is inserted before an existing array leaf B on a page with no open container. Its first imported root spans several storage epochs. B's page must stay pinned across those flushes until its final relink is complete, and the fitting import must make zero re-reads under NONE and ROLLING. Another skipped-root forest is imported into an existing array P. A large object C closes on its own page as the auto-commit threshold is reached, with object D next. D's insertion preflight commits and reinstantiates the writer before restoring C's cursor and updating C.rightSiblingKey. C's page must remain resident through that transition, pinned at intervening flushes, with zero re-reads under NONE and ROLLING; stored counts and hashes must equal the TXN-903 reference. A large forest is also imported into an existing container P with counts on, hashKind NONE and several intermediate commits. A pre-existing ancestor A above P occupies a separate page and has no link or hash updates. Its page must stay pinned across flushes and commit boundaries while the import continues, with exact counts in every revision and zero re-reads. Supported child and sibling insertion modes for JSON and XML must retain the complete active-path frontier, in either direction. Containers that open and close between flushes must never cause a pin unless their page still holds a frontier record. Pin and unpin event counts must be O(flushes × maximum depth). Once a pinned page no longer holds any frontier record, it must leave the region under a new identity in the generation-scoped log. A page reference taken before the unpin must still resolve, through the forwarding link, to the same page contents. Before a later flush writes the page and durably publishes its disk location, its tombstoned slot and forwarding entry must remain intact. Under the required retirement policy, after that publication the test must establish that no unresolved handle carries the old identity, the slot and forwarding entry are retired, and slot reuse cannot alias an old reference. References taken before unpin must still resolve to the same page after retirement. A shallow array whose objects each span several record pages runs with one final commit, both with no intervening flush and with repeated background or storage-epoch flushes. Pinned-region bookkeeping must stay O(maximum depth), independent of object count; if the implementation PR justifies the explicit fallback below, it must instead stay O(flushes × maximum depth). Structural pages (IndirectPages, HOT pages, overflow-blocked KeyValueLeafPages) pinned in the same transaction must not count against the import-frontier cap.
- **Evidence class:** doc-only (unverified); decided target has unverified implementation gaps
- **Gap/note:** Decided by the maintainer on 2026-11-28. This reservation decision replaces the earlier R2 reread schedule and all its follow-ups. Pins have their own reservation outside the storage-epoch intent-log bound. When that reservation is exhausted, ordinary page-cache reads are permitted whenever needed and are counted and reported. The comment in `flushIntermediateAsyncEpoch` records why epoch rotation cannot freeze count or hash maintenance. The maintainer's precision of 2026-11-28 places the reservation in the intent log's existing pinned region. At this baseline that region is one-way: `pinUnflushableEntries` moves an entry into it and nothing moves an entry back before the final commit. Unpinning when a page no longer holds any frontier record is new; it reuses the forwarding pattern of the existing promotions (`forwardedEntries`). The maintainer approved lazy pinning and bounded identity retirement on 2026-11-28 ("Ok"). The subsequent active-path decision replaces the per-case eligibility rules. The frontier is every ancestor of the current insertion position through the document root, pre-existing and imported alike, plus the neighbour records at the current insertion position, left and right, whether pre-existing or imported. These are exactly the records the import can still write before it ends. Pages holding frontier records join the pinned region at background or storage-epoch flushes. The reservation is (pre-existing depth of the insertion point + import nesting limit + 2) × record-page frame. The +2 covers the left and right neighbours. Restricting neighbours to pre-existing records incorrectly excluded imported C before its pending sibling-link write; this is a correction to the enumeration, not an additional frontier rule. The earlier eligibility rules omitted count-only ancestors because they enumerated mutation kinds instead of the complete active path. Planned checks retain the neighbour-relink fixture and add repeated count-only ancestor stamping across flushes and intermediate commits. Released slots and forwarding entries retire after a later flush writes the page and durably publishes its disk location, with no unresolved handle carrying the old identity. The required bookkeeping bound is O(maximum depth). If safe retirement cannot be proven, the implementation PR must justify the explicit O(flushes × maximum depth) alternative, never a term in record count. The previous epoch-long tombstone retention conflicted with TXN-907 because shallow imports could accumulate one slot per completed container; prior planned checks covered simultaneous pins and reference resolution, not cumulative identity retention. Reservation admission, nesting-limit enforcement, lazy pinning, safe retirement and the exhaustion path remain unimplemented.

Every streaming import MUST enforce an explicit finite nesting limit. JSON imports MUST use the
Gson `JsonReader` nesting limit (255 at this decision's baseline); XML imports MUST use the parser's
depth limit. Every streaming path, including alternate JSON parsers, the bulk page assembler and
parallel importer, MUST enforce the applicable limit. Raising the limit MUST grow the pin
reservation accordingly.

The import frontier is the active path: every ancestor of the current insertion position through
and including the document root, pre-existing and imported alike, plus the neighbour records at
the current insertion position, left and right, whether pre-existing or imported. These are exactly
the records the import can still write before it ends. A record MUST stay in the frontier until
the import's last pending write to it, including writes after a commit boundary and writer
reinstantiation. This definition applies to every streaming path and supported insertion mode for
JSON and XML, independently of the hash kind.

Pins MUST have a separate reservation outside the storage-epoch intent-log bound. It MUST be sized
as (pre-existing depth of the insertion point + import nesting limit + 2) × record-page frame.
The +2 covers the left and right neighbours. The depth used for the bookkeeping bounds below
includes the pre-existing active path and the imported nesting. A pinned page is a KeyValueLeafPage in its PageContainer. Pages holding frontier
records MUST stay resident and modifiable within the reservation. This residency MUST survive
commit boundaries while the import continues. A page MUST be unpinned when it no longer holds any
frontier record under the lifetime defined above.

The pins MUST live in the transaction intent log's existing pinned region: the `pinnedEntries` and
`pinnedRefs` arrays addressed through the `PINNED_GENERATION` index space, which
`pinUnflushableEntries` fills and background snapshot flushes never write. Pages holding frontier
records, under the definition and lifetime above, MUST join that region only at a background or
storage-epoch flush. Containers that open and close between flushes MUST NOT cause a pin unless
their page still holds a frontier record.
Pin and unpin events MUST be O(flushes × maximum depth). Unpinning is a new step, not a property of
the current region, which keeps an entry pinned until the final commit. When a page leaves the
region, it MUST return to the generation-scoped, flushable log under a new identity. The old pinned
identity MUST forward to the new one, as the existing promotions do through `forwardedEntries`, so a reference
taken before the unpin still resolves to the same page until its disk location is durably published.
The vacated pinned slot MUST remain a tombstone until a later flush writes that page and durably
publishes its disk location. For the required O(maximum depth) bookkeeping bound, the writer MUST
ensure that no unresolved handle carries the old identity at that boundary. The released slot and
its forwarding entry MUST then be retired, permitting slot reuse without aliasing an old reference.
References taken before unpin MUST still resolve to the same page after retirement. If the
implementation PR cannot prove this retirement safe, it MUST
justify the explicit alternative bound of O(flushes × maximum depth) for those slots and entries.
Neither bound MAY contain a term in record count. The reservation MUST be enforced
as a cap on pages holding active-path frontier records in the pinned region at any one time.
Structural pages that the intent log pins for other reasons, such as IndirectPages, HOT pages and
overflow-blocked KeyValueLeafPages, MUST stay outside that cap.

Background and storage-epoch flushes, including KEEP_OPEN_ASYNC_FLUSH, MUST NOT write out, release
or retire pinned pages. Before selecting flushable pages, they MUST pin pages holding active-path
frontier records within the reservation, using the definition and lifetime above. They MAY write
every other page. While the live pages fit within the reservation, the import MUST make zero re-reads for structural, count or hash work,
including at commit boundaries.

A small off-heap budget, parallel imports or a raised nesting limit can exhaust the available
reservation. Frontier records beyond it MUST use ordinary records in the page cache. Their pages
MAY flush and MUST be read back whenever needed, including for child links,
sibling links, frontier hash correction, close and commit stamping. There is no promised reread
schedule or numeric bound in this case. Exhausting the reservation MUST NOT fail the import.
Counts and hashes MUST remain exact under TXN-903 and TXN-905: the in-memory per-open-container
counts and running child-hash sums remain authoritative; the record page stores the result.
Flushing or reading that page MUST NOT reset or freeze those running values.

Every re-read caused by reservation exhaustion MUST be counted under TXN-907, including structural
writes as well as count and hash work. An import that exhausts its reservation MUST log one WARN
summary when it ends: "reservation exhausted at depth N, M pages re-read", where N is the first
exhaustion depth and M counts every such re-read. An import that fits within the reservation MUST
make zero such re-reads and emit no exhaustion warning.

### TXN-905 — Commit boundaries inside an import

- **Level:** MUST
- **Status:** proposed
- **Since:** 1.0
- **Code:** [AbstractNodeTrxImpl.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/node/AbstractNodeTrxImpl.java):`reInstantiate`, `checkAccessAndCommitForInsert`; [JsonNodeTrxImpl.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/node/json/JsonNodeTrxImpl.java):`insertSubtreeInternal` (`perInsertHashAdaptation`)
- **Verified by:** Written ahead of the implementation and disabled until descendant-count step 3 of [CountSteps.java](../bundles/sirix-core/src/test/java/io/sirix/counts/CountSteps.java): [ImportCommitBoundaryConformanceTest.java](../bundles/sirix-core/src/test/java/io/sirix/counts/ImportCommitBoundaryConformanceTest.java). No enabled test is mapped yet. **Planned:** ImportCommitBoundaryConformance. JSON and XML imports auto-commit every 1,000 and every 7 records, and also run under KEEP_OPEN_ASYNC_COMMIT, with `hashKind` NONE and ROLLING. After the import, and again after a cold reopen, the test opens every intermediate revision read-only. It compares each container's count with the oracle on that revision's content. With ROLLING it compares each container's hash with a per-operation reference that inserted the same prefix and committed. A record-modification counter must show at most one modification per open container and per container on the affected chain of TXN-903 at each boundary. XML cases publish a boundary after attribute or namespace insertion, before any structural child closes; the reference hash must include those records, while they add zero to the count. Child-mode cases insert into an existing empty container; sibling-mode cases run in both directions. Skipped-root forests cover scalar and container roots, a commit between roots, a commit while a root is still open, and an empty forest. Counts at each boundary reflect every imported root present in that revision, with no wrapper counted and no earlier delta applied twice at finalization. Frontier cases commit after a child closes and again after its next sibling changes its links, including fused primitive members and roots in a forest; every stored container hash must match the corresponding per-operation prefix. The count-only-ancestor and C/D fixtures of TXN-904 check active-path residency and zero re-reads across these boundaries and writer reinstantiation, including with NONE. The tiny-reservation fixture also checks these boundaries and counts every needed re-read.
- **Evidence class:** doc-only (unverified); decided target has unverified implementation gaps
- **Gap/note:** This follows from TXN-901 (every committed revision is exact) together with TXN-903. Today an auto-committing JSON import keeps exact intermediate revisions by maintaining hashes per insert, for the reason given in `insertSubtreeInternal`: a final repair cannot fix revisions already published.

A revision can be published while a streaming import is still running: by an auto-commit after
`maxNodeCount` modifications, by a KEEP_OPEN_ASYNC_COMMIT epoch, or by any other commit that does
not end the import. In that revision, every container that is open at that point and every
container on the affected chain from the insertion parent through the document root, inclusive,
MUST carry the exact count of the content the revision contains, and with ROLLING the exact hash,
as TXN-901 requires of every committed revision. For an XML element, the stamped hash MUST
include its attribute and namespace records present in that revision, in addition to its child
contributions, under TXN-903's formula. Those records MUST contribute zero to the count. Each
boundary MUST combine the deltas of all imported roots present so far, including still-open
roots in a forest, under TXN-903. It MUST cost at most one record modification per open container
and per container on that chain, with no traversal of imported content. Before stamping, the
writer MUST incorporate TXN-903's frontier corrections, including replacements of contributions
from earlier forest roots, and compute container own hashes from the ordinary path's record
fields. Every page holding an active-path frontier record under TXN-904 MUST remain resident
across these boundaries and writer reinstantiation while the reservation fits, under TXN-904's
record lifetime. This covers both neighbour records at the current insertion position, whether
pre-existing or imported, and the complete pre-existing ancestor chain when hashing is off. With
a fitting reservation, stamping MUST make zero re-reads.
If the reservation is exhausted, pages outside it MAY be read whenever needed under TXN-904;
every such read MUST be counted and reported, and exact metadata MUST be stamped before
publication. The import then
continues in the successor transaction with its running values intact, and later closes overwrite
the stamped values in the later revision.
Storage-only epochs and asynchronous flushes publish nothing and need no stamping. An
auto-committing import therefore uses close-time computation, not per-insert ancestor maintenance.

### TXN-906 — Rollback, crash and revert carry counts with their records

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [AbstractNodeTrxImpl.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/node/AbstractNodeTrxImpl.java):`rollback`, `revertTo`
- **Verified by:** [DescendantCountRecoveryConformanceTest.java](../bundles/sirix-core/src/test/java/io/sirix/counts/DescendantCountRecoveryConformanceTest.java):`rollbackAfterSpilledImportRestoresCounts`, `revertRepublishesCountsAndMutationsStayExact`, `crashLeavesTheLastCommittedRevisionExact`, enabled since descendant-count step 2 of [CountSteps.java](../bundles/sirix-core/src/test/java/io/sirix/counts/CountSteps.java); still planned for step 3: `rollbackAfterExhaustedReservationPublishesNothing`, `crashAfterExhaustedReservationLeavesTheLastCommittedRevisionExact`. The test rolls back part-way through an import after pages have spilled; the rollback after each TXN-902 operation is checked by `rowKeepsCountsExact` of [DescendantCountMaintenanceConformanceTest.java](../bundles/sirix-core/src/test/java/io/sirix/counts/DescendantCountMaintenanceConformanceTest.java) (TXN-902). The previous revision and the writer's view then equal the oracle, and a following import in the same writer starts clean. Committing after the rolled-back import publishes exact counts. The crash case is opt-in like the crash harnesses (`sirix.crash.run=true`) and is skipped otherwise: it kills a forked writer part-way through an import after epochs have spilled, and at a random time in its import-and-commit loop; after recovery, every acknowledged commit is present and every committed revision holds exact document and path-summary counts. A revert to an earlier revision republishes that revision's counts, and following mutations keep exact counts. Planned for step 3: for JSON and XML, flush ordinary page-cache records after exhausting the TXN-904 reservation, then roll back or crash before the commit point; after cold reopen, unpublished counts must not appear.
- **Evidence class:** code+test (source inspection); step 3 parts have unverified implementation gaps
- **Gap/note:** Accepted default of 2026-11-28: no extra mechanism, because counts live in the data records. Since descendant-count step 2 the rollback, revert and crash cases without reservation exhaustion run. The cases after an exhausted TXN-904 reservation are step 3.

Count state MUST NOT be persisted anywhere except inside document and path-summary records.
Rollback, an abandoned transaction, crash recovery (TXN-604) and revert (TXN-403) MUST therefore
need no count-specific mechanism. A revision's counts MUST NOT be exposed as committed data before
its commit point (TXN-302). Count-bearing record pages MAY be staged, spilled or made durable before
that point under TXN-302/304, including storage-epoch spills and page-cache flushes on TXN-904
reservation exhaustion. Those bytes MUST follow the existing recovery protocol, so an unpublished
transaction's counts MUST NOT be visible after rollback or recovery. A recovered resource exposes the last committed revision with the counts it
was committed with. A revert to revision *k* republishes *k*'s counts with *k*'s records.

TXN-903's in-memory running values are the only count state outside the records. They MUST NOT be
persisted as separate bookkeeping. Discarding a transaction, including rollback, MUST discard
those running values, so a later import in the same writer starts clean.

### TXN-907 — Count maintenance work and allocation budgets

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [DescendantCountDiagnostics.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/node/DescendantCountDiagnostics.java):`containerCountModified`, `pathCountModified`, `containerCountModifications`, `pathCountModifications`; [EngineWorkCounters.java](../bundles/sirix-core/src/test/java/io/sirix/budget/EngineWorkCounters.java); [README.md](../bundles/sirix-core/src/test/java/io/sirix/budget/README.md)
- **Verified by:** [DescendantCountWorkBudgetTest.java](../bundles/sirix-core/src/test/java/io/sirix/budget/DescendantCountWorkBudgetTest.java):`leafInsertAndRemoveModifyExactlyTheChain`, `countsOffMakesZeroCountModifications` (clause 1), `subtreeRemovalIsIndependentOfItsSize`, `moveModifiesTheSymmetricDifferenceOfTheChains`, `textMergeAfterMoveModifiesCommonAncestors` (clause 2), `countNeutralOperationsModifyNothing` (clause 3); [DescendantCountAllocationBudgetTest.java](../bundles/sirix-core/src/test/java/io/sirix/budget/DescendantCountAllocationBudgetTest.java):`ordinaryCountMaintenanceAllocatesNothing` (the ordinary half of clause 5); enabled since descendant-count step 2 of [CountSteps.java](../bundles/sirix-core/src/test/java/io/sirix/counts/CountSteps.java). Still planned for step 3: [StreamingImportReReadBudgetTest.java](../bundles/sirix-core/src/test/java/io/sirix/budget/StreamingImportReReadBudgetTest.java):`importLoadsOnlyTheChainAndBoundaryPages`, `tinyReservationCountsReReadsAndStaysExact` (clause 4); `importBookkeepingHasNoTermInTheRecordCount` of the allocation test (the import half of clause 5); and, with TXN-904, `bookkeepingIsIndependentOfTheObjectCount` of [ImportPinRegionConformanceTest.java](../bundles/sirix-core/src/test/java/io/sirix/counts/ImportPinRegionConformanceTest.java), `fullReservationMakesZeroReReads` of [ImportPinReservationConformanceTest.java](../bundles/sirix-core/src/test/java/io/sirix/counts/ImportPinReservationConformanceTest.java), and `tinyReservationImportsExactlyAndReports` and `fittingImportMakesZeroReReads` of [ImportReservationExhaustionConformanceTest.java](../bundles/sirix-core/src/test/java/io/sirix/counts/ImportReservationExhaustionConformanceTest.java). Related bounds today: [JsonHashingWorkBudgetTest.java](../bundles/sirix-core/src/test/java/io/sirix/budget/JsonHashingWorkBudgetTest.java), [JsonStructuralHashingWorkBudgetTest.java](../bundles/sirix-core/src/test/java/io/sirix/budget/JsonStructuralHashingWorkBudgetTest.java), [CommitHashWorkBudgetTest.java](../bundles/sirix-core/src/test/java/io/sirix/budget/CommitHashWorkBudgetTest.java), and for the step 2 import, until clause 4 replaces it, [AsyncFlushImportCountWorkBudgetTest.java](../bundles/sirix-core/src/test/java/io/sirix/budget/AsyncFlushImportCountWorkBudgetTest.java):`importReadsNoRecordBackForItsCount` (an import that writes its storage epochs out in the background reads no imported record back from storage for its count). The enabled tests are in the sirix-core `budget` package, on FILE_CHANNEL, for JSON and XML; the work-budget test measures cold (`Databases.clearGlobalCaches()`), and its clause 1 insert at depth *d* is the positive control.
- **Evidence class:** code+test (source inspection); step 3 parts have unverified implementation gaps
- **Gap/note:** These are official work budgets under CONV-301. Bounds are in counted work, never in time. The constant *c* and the clause 5 tolerance are fixed by the first measurement and are never widened afterwards (CONV-301). The first measurement, in descendant-count step 2, fixed *c* at 21 (`DescendantCountWorkBudgetTest`). Clause 4 and the import part of clause 5, including its tolerance, are step 3.

With counts on and `hashKind` NONE:

1. Inserting or removing a counted leaf (TXN-901) at depth *d* in an ordinary transaction without
   normalization MUST modify exactly *d* container records for counts and read at most *d* + *c*
   records. Count work MUST NOT read a sibling or descendant solely to compute a delta. With
   counts off it MUST make zero count modifications.
2. Every insert, copy, remove, move or replace, including XML normalization, MUST make exactly one
   count modification per ancestor whose net counted-record delta is nonzero, and none for other
   ancestors. Without normalization, moving a subtree rooted at a counted record modifies exactly
   the ancestors of only one of its two positions. Removing a subtree rooted at a counted record
   at depth *d* makes exactly *d* count modifications, whatever the subtree's counted size.
   Text merges after a move or replacement MUST also modify common ancestors whose counts change.
3. A value update or same-kind scalar replacement that adds or removes no counted record, a name
   change, and an XML attribute or namespace operation MUST make zero container modifications for
   counts. An empty-text value update that removes a record MUST obey clause 2.
4. A streaming import of at least eight times the storage-epoch intent-log bound, including its
   commit, MUST load from storage only the document record pages that hold the affected chain
   from the insertion parent through the document root, inclusive, and its boundary records,
   except when the reservation is exhausted under TXN-904. This allowance MUST cover the whole
   import, including skipped-root forests, not each root separately. Within the reservation the
   import MUST make zero re-reads for structural, count or hash work, including frontier
   correction and commit stamping. Every page holding an active-path frontier record MUST count
   in the same reservation under TXN-904's definition, record lifetime and sizing, including both
   neighbours at the current insertion position whether pre-existing or imported. Outside it,
   every re-read MUST be counted and reported by TXN-904's warning; no schedule or numeric bound is promised.
   Without exhaustion, the number of page loads MUST have no term in the import's size. The same
   MUST hold with ROLLING hashing.
   A positive control MUST show that the counter sees the work: reading the imported content
   back after the import loads at least one page per spilled page. The tiny-reservation case
   MUST exercise and count structural and metadata re-reads while preserving exact counts and
   hashes against one-at-a-time insertion.
5. After warm-up, count maintenance in an ordinary transaction MUST allocate zero bytes per
   operation. The count and hash bookkeeping of a streaming import MUST have no term in its record
   count. Import pinned-region slots and forwarding entries MUST be bounded by O(maximum depth),
   with lazy pinning and safe retirement under TXN-904. If the implementation PR cannot prove
   retirement safe, it MUST justify the explicit O(flushes × maximum depth) alternative for that
   bookkeeping. For equal maximum depth, and equal flush count when using that alternative, the
   allocation for 4*N* records minus the allocation for *N* records MUST stay within the tolerance.
   Allocation is measured in the clean allocation JVM under CONV-302's allocation-leg flags.

Each of clauses 1 to 3 MUST have a positive control showing that the counter observes the
modification it bounds: with counts on, inserting a counted leaf at depth *d* shows *d* count
modifications, not zero.

### TXN-908 — Write-path timed acceptance

- **Level:** MUST
- **Status:** proposed
- **Since:** 1.0
- **Code:** [timed_gate.py](../bundles/sirix-query/bench/common/timed_gate.py); [bench_ledger.py](../bundles/sirix-query/bench/common/bench_ledger.py); `bundles/sirix-benchmarks` (new `DescendantCountWriteBenchmark`)
- **Verified by:** The gate definition is written ahead of the implementation: [DescendantCountWriteBenchmark.java](../bundles/sirix-benchmarks/src/jmh/java/io/sirix/benchmark/DescendantCountWriteBenchmark.java) and [txn908_gate.py](../bundles/sirix-query/bench/descendant-counts/txn908_gate.py) (cases, arms, verdict rules; [README](../bundles/sirix-query/bench/descendant-counts/README.md)). No timed run is recorded yet. **Planned:** the CONV-302 timed comparison below, driven by a JMH `DescendantCountWriteBenchmark` in `bundles/sirix-benchmarks`, with its plan written before the run, its conditions recorded under CONV-303, and its verdicts computed by `timed_gate.py`.
- **Evidence class:** doc-only (unverified); decided target has unverified implementation gaps
- **Gap/note:** Decided by the maintainer on 2026-11-28. The baseline is today's default: no hashes and no counts. With counts on, single-insert commits, bulk import and deletes may each be at most 4% slower, and a hashed import must become faster. Under CONV-302, a slowdown of at most 4% beyond the noise threshold is exactly the absence of a `regression` verdict, because 4% is that rule's floor. Holding the hashed-import improvement on an import large enough to spill pages, and adding the counts-off arm, were accepted in the maintainer's review of 2026-11-28. An import that fits in memory re-reads nothing today, so it has nothing to gain. Decided on 2026-12-06: the comparison is split by implementation step. Benchmarks 1 and 3, each with its counts-off arm, run on the step 2 head before the step 2 change merges; benchmark 2 and the hashed import run on the step 3 head before the step 3 change merges.

**Planned / pending baseline arm:** see the [baseline-memory incident and smoke evidence](../docs/postmortems/2026-11-txn908-baseline-memory.md).

Before the implementation merges, it MUST pass a CONV-302 timed comparison. The baseline is the
product built from the `main` commit the implementation branches from, with resources created
under its defaults (`hashKind` NONE, so no counts are stored or maintained). The candidate is the
implementation with its defaults (counts on, `hashKind` NONE). Each benchmark below runs for JSON
and for XML, with each arm in fresh processes as CONV-302 requires:

1. single-insert commits: insert one scalar at depth 8 of a resource holding 100,000 records, then
   commit, repeatedly;
2. bulk import: a streaming import of a corpus at least eight times the storage-epoch intent-log
   bound, with one commit at the end;
3. deletes: remove one scalar at depth 8, then commit; and remove a 1,000-record subtree, then
   commit.

Each benchmark MUST obtain the verdict `unchanged` or `improvement`. A `regression` fails the
comparison. An `unstable` verdict is not acceptance: it is handled under CONV-302's issue rule and
answered by a new run. The same benchmarks, run with the candidate's `descendantCounts` set to
false, MUST also obtain `unchanged` or `improvement` against the baseline. Benchmark 2 with ROLLING
hashing on both arms MUST obtain `improvement`, because the candidate no longer reads imported
pages back. Every benchmark MUST pass CONV-302's allocation check. If benchmark 1 or 3 cannot pass,
the per-operation design of TXN-902 is reconsidered with the maintainer (option Q1 B). No bound is
widened.

### TXN-909 — What a node's hash covers

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** `computeHash` of every record class under [node/json](../bundles/sirix-core/src/main/java/io/sirix/node/json) and [node/xml](../bundles/sirix-core/src/main/java/io/sirix/node/xml); [AbstractNodeHashing.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/node/AbstractNodeHashing.java); [JsonHashingMutation.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/node/json/JsonHashingMutation.java); [JsonNodeTrxImpl.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/node/json/JsonNodeTrxImpl.java):`beginInsertHashes`; [NameHash.java](../bundles/sirix-core/src/main/java/io/sirix/index/name/NameHash.java) (the name part); [AbstractDiff.java](../bundles/sirix-core/src/main/java/io/sirix/diff/AbstractDiff.java) (`isSameName`). [XmlNodeHashing.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/node/xml/XmlNodeHashing.java) (`beforeRelink`, `relinkLeft`, `applyChange`, `inserted`, `closeElement`, `finishImport`) and [XmlNodeTrxImpl.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/node/xml/XmlNodeTrxImpl.java) (`adaptForInsert`, `adaptForRemove`, `insertSubtree`).
- **Verified by:** [NameInNodeHashTest.java](../bundles/sirix-core/src/test/java/io/sirix/diff/NameInNodeHashTest.java) (clauses 7 to 9); [JsonHashedDiffReorderTest.java](../bundles/sirix-core/src/test/java/io/sirix/diff/JsonHashedDiffReorderTest.java):`hashedDiffReportsEveryEditOfTheMatrix`, `hashedDiffReportsAnInteriorReorderOfAScalarArray`, `hashedDiffReportsAnInteriorReorderOfNumbersAndMixedScalars`, `hashedDiffReportsAReorderInsideAnOtherwiseUnchangedSubtree`, `publicJsonDiffReportsAnInteriorReorderOfAScalarArray`, `interiorReorderOfAScalarArrayChangesTheHashOfTheArrayAndOfItsAncestors`, `anAppendLeavesTheHashOfThePreviousSiblingAsItIs`, `hashedDiffReportsAReorderAtEitherEndOfAScalarArray`, `hashedDiffReportsAReorderOfContainersAndOfObjectMembers`, `hashedDiffReportsASameDepthMoveToAnotherParent`; [XmlHashedDiffReorderTest.java](../bundles/sirix-core/src/test/java/io/sirix/diff/XmlHashedDiffReorderTest.java):`hashedDiffReportsEveryEditOfTheMatrix`, `hashedDiffReportsATextNodeMovedAmongItsSiblings`, `hashedDiffReportsATextNodeMovedToTheFirstPosition`, `hashedDiffReportsACommentAndAProcessingInstructionMovedAmongTheirSiblings`, `hashedDiffReportsAMoveInsideAnOtherwiseUnchangedSubtree`, `aTextNodeMovedAmongItsSiblingsChangesTheHashOfItsAncestors`, `hashedDiffReportsAnElementMovedAmongItsSiblings`, `hashedDiffReportsASameDepthMoveToAnotherParent`, `aRenameChangesTheHashOfEveryAncestorAndOfNothingElse` (an element, an attribute, a processing instruction); [HashedDiffEditSequenceTest.java](../bundles/sirix-core/src/test/java/io/sirix/diff/HashedDiffEditSequenceTest.java):`jsonHashedDiffReportsEveryEditAndStoredHashesEqualARecomputation`, `xmlHashedDiffReportsEveryEditAndStoredHashesEqualARecomputation`, `hashedDiffReportsWhatAnFmseImportChanged` (the FMSE import turning a stored document into four given ones); [ObjectNamedLeafHashTest.java](../bundles/sirix-core/src/test/java/io/sirix/node/json/ObjectNamedLeafHashTest.java) (the fields of an object member's own hash); [JsonStructuralHashInvariantTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/node/json/JsonStructuralHashInvariantTest.java) (every JSON stored hash equals the recomputation of clause 1, for every operation kind); [GoldenCompositePageTest.java](../bundles/sirix-core/src/test/java/io/sirix/format/GoldenCompositePageTest.java):`keyValueLeafPageBytesArePinned` (the stored hash of two XML elements, as bytes of a page); [ScalarRecordFieldUpdateTest.java](../bundles/sirix-core/src/test/java/io/sirix/page/ScalarRecordFieldUpdateTest.java) (the left sibling key of a JSON boolean or null value in its page is rewritten alone, beside every other field). The two matrix tests run every move inside one parent and to another parent, every insert, append, removal and rename at the first, a middle and the last position, for every record kind, and require the hashed diff to report exactly the differences of the full comparison. The sequence test does the same for 40 random edit histories of six revisions per data model, over every revision pair. [XmlHashedDiffSubtreeAggregateTest.java](../bundles/sirix-core/src/test/java/io/sirix/diff/XmlHashedDiffSubtreeAggregateTest.java):`namespaceRenameAndRemovalPreserveHashContributionsAfterReopen` (inline and overflow namespace hashes), `renamedValueHashIsCurrentBeforeCommit`, `relinkedValueHashIsCurrentBeforeCommit` (short and overflow value reads before and after commit); [LeafHashTest.java](../bundles/sirix-core/src/test/java/io/sirix/node/LeafHashTest.java):`hashesFollowFieldsAndCannotBeOverridden`, `aLeafWithoutAHashFunctionReportsZero` (all eight leaf kinds, bound, detached, decoded and snapshotted), `aBoundLeafHashesTheValueItsPageStores` (a bound text, comment and processing instruction hash the value their page stores: empty, at the widths of the stored length, and stored compressed), `aBoundLeafBehindAnotherRecordHashesItsOwnStoredValue` (the same behind another record of the page and with link fields several bytes wide). Clause 6 is checked by [XmlHashedDiffSubtreeAggregateTest.java](../bundles/sirix-core/src/test/java/io/sirix/diff/XmlHashedDiffSubtreeAggregateTest.java) (`importsAndTextMergesRefreshTheWholePathAndTheSurvivingNeighbour`, `insertingTextBeforeAnElementRelinksBothSidesAcrossCommit`, `rollbackDiscardsUnfinishedImportFrames`, `everyRevisionPublishedDuringImportHasExactHashes`), [RollingHashEditScriptPropertyTest.java](../bundles/sirix-core/src/test/java/io/sirix/property/RollingHashEditScriptPropertyTest.java) (both models, including committed readers), [XmlHashRefreshWorkBudgetTest.java](../bundles/sirix-core/src/test/java/io/sirix/budget/XmlHashRefreshWorkBudgetTest.java) (`structuralChangesCarryOncePerAncestor`) and [XmlHashFoldAllocationBudgetTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/node/xml/XmlHashFoldAllocationBudgetTest.java) (the import fold and inverse carry over writable records, CONV-306).
- **Evidence class:** code+test (source inspection); decided target has unverified implementation gaps
- **Gap/note:** Clauses 7 to 9 were added on 2027-01-02 ([write-up](../docs/postmortems/name-key-in-node-hash.md)): the own hash covered the 32-bit name keys and not the names, and both comparisons compared the keys, so a rename from one name to another with the same Java string hash could change no hash and appear in no diff. Stored hashes of ROLLING resources with names change once, before the 1.0 format freeze, with no compatibility path. Decided by the maintainer on 2026-12-11: every own hash covers the left sibling key and none covers the right sibling key; stored hash values of ROLLING resources change once, before the 1.0 format freeze, with no compatibility path. Before, the own hash of a JSON array element holding a string, number, boolean or null and of an XML text, comment or processing instruction covered no sibling key, so a move of such a record among its siblings changed no hash and the hashed diff reported nothing ([write-up](../docs/postmortems/rolling-hash-position-blind-own-hashes.md)); containers, object members and elements covered both sibling keys. The left key alone is enough: the left sibling keys of a container's children determine their order, and a moved record always gets a new left sibling. Without the right key an append does not change the hash of the record it is appended behind, and a JSON insert, move, removal or subtree import at the last-child or left-sibling position no longer captures and rewrites the left neighbour it detaches from or attaches behind. XML inserts, removals and imports must also refresh relinked records (maintainer decision, 2026-12-14). TXN-903 to TXN-905 were written while own hashes covered the right sibling key: their frontier corrections for a closed child whose next sibling arrives are no longer needed for that link.

On a resource whose `hashKind` is ROLLING, every document record has a hash. The hashed diff, and
every reader that compares two hashes, treats equal hashes of the same node key in two revisions as
"this subtree is unchanged" and does not look inside. The hash MUST therefore be defined as follows.

1. The hash of a record is its *own hash* plus 77081 times the sum of the hashes of its children,
   in wrapping 64-bit arithmetic. For an XML element the children include its attribute and
   namespace records. The sum does not depend on the order of the children.
2. The own hash of a record MUST cover its node key, its parent key, its kind and, for a record
   that has siblings, its left sibling key. It MUST NOT cover its right sibling key. In addition,
   the own hash of a record that can have children (a JSON object, array or object member holding
   one, an XML element, the document root) MUST cover its child count, its descendant count, its
   first child key and, where the record stores one, its last child key; and the own hash of a record
   with a value MUST cover the value. A value is covered by its bytes, a number by its typed
   encoding, and no length prefix is included. The own hash of a named record MUST cover its name, as
   clause 7 states.
3. A record that cannot have children (a JSON string, number, boolean or null, as an array element
   or as an object member; an XML text, comment, processing instruction or attribute) stores no
   hash: its hash is its own hash, computed from its present fields and its name. An XML namespace
   record stores a hash, and because it has no children that stored hash equals its own hash; one
   that is kept outside its page stores none, and a reader computes it.
4. Between two committed revisions, a change of the order or of the membership of a container's
   children, of a record's parent, of a name or of a value MUST change the hash of the changed
   record's parent, or former and new parents, and of each of their ancestors, up to a 64-bit
   collision. The differences the hashed diff reports MUST equal the differences of the full
   comparison.
5. Creating a record MUST NOT change the own hash of the record that becomes its left sibling.
6. Each XML or JSON insert, removal, move and subtree import MUST update the hash of every
   record it relinks and every affected ancestor through the document root. This includes the
   surviving neighbour after a text merge. After each successful operation, before commit and
   in the committed revision, every stored hash MUST equal a fresh computation under clause 1.
   An import MUST include each imported record exactly once with its final links and counts.
   A failed import MUST NOT publish a partial aggregate (TXN-902).
7. The own hash of a named record is, in wrapping 64-bit arithmetic, the XXH3-64 of the fields of
   clause 2 plus its *name part*. The name part depends on the node key and on the text of the name.
   It MUST NOT depend on the name keys: the key of a removed name can belong to another name in a
   later revision (FMT-503), and a name that comes back can get another key. With `h(t)` the XXH3-64,
   seed 0, of the UTF-8 bytes of a text, and 0 for a part the record does not have (key −1):

   ```text
   w    = h(local name) + rotateLeft(h(prefix), 21) + rotateLeft(h(namespace URI), 42)
   x    = w xor (node key * 0x9E3779B97F4A7C15)
   x    = (x xor (x >>> 30)) * 0xBF58476D1CE4E5B9
   x    = (x xor (x >>> 27)) * 0x94D049BB133111EB
   part = x xor (x >>> 31)
   ```

   A JSON member has a local name only. The node key is inside the mixing because the hashes of
   siblings are added: without it, two siblings that exchange their names would leave their parent's
   hash as it was.
8. A change that leaves the name of a record as it is leaves its name part as it is. The writer MUST
   NOT read a name to maintain hashes for such a change, neither the one of the changed record nor
   those of its neighbours and ancestors. It reads one where a named record is created, removed,
   renamed or moved to another parent; each of these changes uses the name dictionary in any case.
9. A comparison of two records of different revisions, hashed or full, MUST compare their names and
   not their name keys.

Equal hashes remain 64-bit, non-cryptographic evidence. A decision that needs proof of equality
MUST NOT rest on them (TXN-311, REST-308).


### TXN-910 — Hash maintenance of moves and renames

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [AbstractNodeHashing.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/node/AbstractNodeHashing.java):`beginOwnHashRefresh`, `captureOwnHash`, `captureOwnHashPath`, `finishOwnHashRefresh`, `beginMoveBelowCommonAncestor`, `finishMoveBelowCommonAncestor`, `adaptHashesWithMoveFrom`, `adaptHashesWithMoveTo`, `rollingUpdate`, `rollingRemove`, `rollingAdd`; [XmlNodeTrxImpl.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/node/xml/XmlNodeTrxImpl.java):`beginMoveHashes`, `finishMoveHashes`, `setName`; [StoredValuePayload.java](../bundles/sirix-core/src/main/java/io/sirix/node/xml/StoredValuePayload.java) and [GrowingMemorySegment.java](../bundles/sirix-core/src/main/java/io/sirix/node/GrowingMemorySegment.java):`getBackingArrayUnsafe` (an own hash computed without allocation); [JsonHashingMutation.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/node/json/JsonHashingMutation.java):`capturePath`, `finish`; [JsonNodeTrxImpl.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/node/json/JsonNodeTrxImpl.java):`beginMoveHashes`
- **Verified by:** [XmlHashedDiffSubtreeAggregateTest.java](../bundles/sirix-core/src/test/java/io/sirix/diff/XmlHashedDiffSubtreeAggregateTest.java):`hashedDiffReportsATextChangeBelowAnElementThatMovesAwayAndBack`, `hashedDiffReportsATextChangeBelowAnElementThatMovedAwayAndBackInLaterRevisions`, `hashedDiffReportsATextChangeBelowAnElementThatIsRenamedAndRenamedBack`, `hashedDiffReportsATextChangeBelowAnElementThatWasNeverMovedBefore`, `namespaceRenameAndRemovalPreserveHashContributionsAfterReopen` (namespace own hashes and ancestor deltas after rename and removal, inline and overflow), `removingARenamedValueRestoresEveryAncestorHash`, `removingARelinkedValueSubtractsItsPresentContribution` (value contributions after rename or move), `renamedValueHashIsCurrentBeforeCommit`, `relinkedValueHashIsCurrentBeforeCommit` (current value hashes in the write transaction and a fresh committed reader); [HashedDiffEditSequenceTest.java](../bundles/sirix-core/src/test/java/io/sirix/diff/HashedDiffEditSequenceTest.java):`xmlHashedDiffReportsEveryEditAndStoredHashesEqualARecomputation` (after each XML edit, every stored hash against the recomputation, text merges included), `jsonHashedDiffReportsEveryEditAndStoredHashesEqualARecomputation` (after every random JSON edit and in every committed revision, every stored hash against the recomputation); [XmlHashedDiffReorderTest.java](../bundles/sirix-core/src/test/java/io/sirix/diff/XmlHashedDiffReorderTest.java):`hashedDiffReportsEveryEditOfTheMatrix` (moves that merge two texts, renames of elements with children); [JsonStructuralHashInvariantTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/node/json/JsonStructuralHashInvariantTest.java) and [JsonStructuralHashingWorkBudgetTest.java](../bundles/sirix-core/src/test/java/io/sirix/budget/JsonStructuralHashingWorkBudgetTest.java) (JSON moves and renames: exact hashes, no read or rewrite of the unchanged subtree). [XmlHashRefreshWorkBudgetTest.java](../bundles/sirix-core/src/test/java/io/sirix/budget/XmlHashRefreshWorkBudgetTest.java):`boundaryAndParentChangesShareOneRefresh` (source-parent hash preparations, and the document-record reads of the move, to which its hash maintenance adds none, for first-child and both sibling move directions, for a moved element and a moved comment, the same with six containers above the common ancestor of the two parents), `unequalPathsPrepareTheSharedPathOnce` (with the two parents at different depths below their common ancestor, in both directions: that ancestor prepared once by the capture and once by the finish, each record above it by one carry walk and the capture's overshoot, none of them read, and the own hashes of the whole move counted, so that none is computed for a record whose hashed fields the move keeps), `aParentThatIsTheCommonAncestorIsPreparedOnce` (with the new or the former parent being that ancestor, so one path below it is empty: the same two preparations and the overshoot), `aRenameWritesEachAncestorOnce` (clause 7: one preparation per ancestor of a renamed element, no read of an ancestor, one own hash computed by the maintenance); [OwnHashAllocationBudgetTest.java](../bundles/sirix-core/src/test/java/io/sirix/budget/OwnHashAllocationBudgetTest.java):`theOwnHashOfABoundRecordAllocatesNothing` (the own hash of a bound element, text, comment and processing instruction allocates no byte, CONV-306; clause 5); [MoveHashFullRehashPropertyTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/node/MoveHashFullRehashPropertyTest.java):`xmlMoveKeepsEveryStoredHashEqualToAFullRehash`, `xmlRandomMovesKeepEveryStoredHashEqualToAFullRehash`, `jsonMoveKeepsEveryStoredHashEqualToAFullRehash`, `jsonRandomMovesKeepEveryStoredHashEqualToAFullRehash` (from the imported document, every stored hash against a rehash of the whole document after each move: named moves around the former position, across the root element, of first and last children and with text merges, and random sequences); [XmlHashedDiffSubtreeAggregateTest.java](../bundles/sirix-core/src/test/java/io/sirix/diff/XmlHashedDiffSubtreeAggregateTest.java):`aRecordRenamedBackHasTheHashesItHadBefore` (clause 8: an element, an attribute and a processing instruction renamed and renamed back, the record's hash and both ancestors' hashes against the ones from before); [RollingHashEditScriptPropertyTest.java](../bundles/sirix-core/src/test/java/io/sirix/property/RollingHashEditScriptPropertyTest.java):`jsonEditsKeepEveryStoredHashEqualToAFullRehash`, `xmlEditsKeepEveryStoredHashEqualToAFullRehash` (clause 3 on generated documents and generated scripts of inserts, removals, moves, renames and value changes with commits between them: for both models every stored hash against a full rehash after import, each edit and each commit), `jsonHashesDoNotDependOnTheEditPath`, `xmlHashesDoNotDependOnTheEditPath` (clauses 2 and 8: the same script run again with other commit points and with moves, renames and value changes that are undone right away stores the same hash for every record; a failure shrinks to a minimal document and script).
- **Evidence class:** code+test (source inspection); decided target has unverified implementation gaps
- **Gap/note:** Decided by the maintainer on 2026-12-11 together with TXN-909. Before, an XML move stored the moved element's freshly computed own hash as its whole hash, and an XML `setName` did the same for the renamed element: the children's part was dropped from the element, so a later change below it could leave every ancestor hash as it had been and the hashed diff missed a content change ([write-up](../docs/postmortems/rolling-hash-position-blind-own-hashes.md)). An XML move also left the own hashes of the records it relinked as they were. JSON already met this requirement through `JsonHashingMutation`. Clause 5's work bound is verified for JSON by the structural hashing work budgets and for the XML move by its budget: the source parent's hash preparations and the move's document-record reads through the hashing's writer and the transaction's own (none of them the hash maintenance's, with and without six containers above the common ancestor of the two parents; the exact count is specified by `XmlHashRefreshWorkBudgetTest.boundaryAndParentChangesShareOneRefresh`), and the preparations of the common ancestor and of every record above it where the two paths differ in length and where one parent is that ancestor, together with the own hashes the whole move computes. Its allocation bound is verified for XML in two parts: the hash maintenance of a move that removes no record reads no record, so it creates no record view (the exact read count of the move budget), and computing an own hash allocates nothing (the exact-zero budget). No allocation test covers a whole XML move or rename, nor the move that merges two texts, which still reads its captures. [RollingHashMoveBenchmark.java](../bundles/sirix-benchmarks/src/jmh/java/io/sirix/benchmark/RollingHashMoveBenchmark.java) is the benchmark for a timed comparison; its results are recorded with the change that uses it, not here. The JSON hash maintenance (`JsonHashingMutation`) captures both paths up to the document root in every case; clause 6 is stated for XML only. Clause 8 was added when the edit-script property found that `setName` stored no namespace key for a name without a namespace, where the creation of an attribute, a namespace and a processing instruction stores the key of the empty URI: such a record renamed and renamed back kept another own hash than before, so two edit paths to one document stored different hashes. These hash edit-script properties run without a path summary; TXN-911 has edit-script properties of its own.

A move (`moveSubtreeToFirstChild`, `moveSubtreeToRightSibling`, `moveSubtreeToLeftSibling`) and a
rename (XML `setName`, JSON `setObjectKeyName`) keep node keys and change fields that own hashes
cover (TXN-909). On a ROLLING resource:

1. For every record whose own hash the operation changes, the writer MUST replace the record's
   former own hash by its present one in the record's hash, and MUST carry that replacement to each
   ancestor of the record, multiplied by 77081 per level. These records are: the moved or renamed
   record; each record that gets a new left sibling; the former and the new parent; each ancestor
   whose child count, first or last child key or descendant count changes; and, when an XML move
   merges two adjacent texts, the text that keeps the merged value.
2. What a record's children contribute to its hash MUST stay in it: a moved or renamed container
   keeps its children's part, and the whole hash of a moved subtree leaves its former ancestors and
   joins its new ones.
3. After each move or rename, every stored hash MUST equal the recomputation of TXN-909
   clause 1 from the present fields of the records in the subtree.
4. A text record that an XML move merges away MUST leave its ancestors with the hash they hold for
   it, and a value the merge sets on a record MUST reach that record's ancestors exactly once, also
   when the record is the moved one and is detached at that moment.
5. The work MUST be bounded by the records of clause 1 and their ancestors; the writer MUST NOT
   read or rewrite the unchanged records of the moved subtree, and MUST NOT allocate per record.
6. An XML move that removes no record changes no hashed field above the lowest common ancestor of
   the former and the new parent: the counts there are the same after the move as before it. For
   such a move the writer MUST compute own hashes only on the two paths from the former and the
   new parent towards that ancestor, on no more records than twice the longer of the two paths,
   whatever the depth of the ancestor, and MUST carry the collected replacement from that ancestor
   to the document root in one walk, which computes no own hash above it. Of the records it
   visits, it MUST compute an own hash only for those of clause 1 and MUST write each record of
   the two paths in one walk. The move rewrites every record this maintenance needs, so the writer
   MUST read them through the write path and MUST NOT read one a second way. A move that merges
   two adjacent texts removes a record, which changes the descendant count of every ancestor;
   clause 1 then covers both paths up to the document root.
7. An XML rename changes the own hash of the renamed record alone, and in it the name part alone
   (TXN-909 clause 7). The writer MUST write each
   ancestor of the renamed record once, MUST compute no own hash of an ancestor, and MUST NOT read
   an ancestor it writes a second way.
8. A rename MUST store the name keys that the creation of a record of that kind with that name
   stores. A record renamed back to a former name then has the hash it had under that name, and so
   has each ancestor, when nothing else changed; also when the name has another key now.

### TXN-911 — Path summary consistency after every write

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [PathSummaryWriter.java](../bundles/sirix-core/src/main/java/io/sirix/index/path/summary/PathSummaryWriter.java):`adaptPathForChangedNode`, `adaptPathForMovedSubtree`, `remapMovedPath`, `getPathNodeKey`, `remove`, `removePathSummaryNode`; [XmlNodeTrxImpl.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/node/xml/XmlNodeTrxImpl.java):`setName`, `removeName`, `releaseNames`; [JsonNodeTrxImpl.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/node/json/JsonNodeTrxImpl.java):`setObjectKeyName`, `removeName`, `releaseObjectKeyName`; [PathSummaryReader.java](../bundles/sirix-core/src/main/java/io/sirix/index/path/summary/PathSummaryReader.java):`moveTo`, `unreadablePathNode`; [AbstractResourceSession.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/node/AbstractResourceSession.java):`openPathSummary`
- **Verified by:** [PathSummaryRenameRemoveTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/path/summary/PathSummaryRenameRemoveTest.java):`insertBelowTheOtherElementAfterRenameAndRemoval`, `insertAfterACommittedRename` (the reported crash: an insert of a child, an attribute and a namespace below an element whose path class a removal released after a rename), `renameOfASharedAttributeSplitsItsPathClass`, `renameThatSplitsOrMergesThenRemovalAndInsert` (clause 3 for an attribute, a namespace, a processing instruction, an element with a deep subtree, an element with processing instructions and attributes below it, and elements merging into an existing class), `reopenedResourceAfterRenameAndRemovalIsConsistent` (clause 4), `pathIndexAfterTheRenameOfASharedAttribute` (a path index lists each record under the class of its path), `jsonRenameAndRemovalOfASharedMember`; [PathSummaryEditScriptPropertyTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/path/summary/PathSummaryEditScriptPropertyTest.java):`xmlStepsKeepThePathSummaryEqualToAFreshBuild`, `jsonStepsKeepThePathSummaryEqualToAFreshBuild` (clauses 1 to 4 on generated documents and generated scripts of inserts, renames, moves, removals, commits and reopens; the oracle is [PathSummaryOracle.java](../bundles/sirix-core/src/test/java/io/sirix/index/path/summary/PathSummaryOracle.java), which builds the summary afresh in a scratch resource and follows every stored link); [PathSummaryMoveTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/path/summary/PathSummaryMoveTest.java) (moves and renames followed by moves against a fresh build); [XmlRenameIndexTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/XmlRenameIndexTest.java) (clause 5, full keyed PATH, CAS and NAME postings before commit, after commit and in earlier revisions for generated edits and each versioning type); [XmlRenameIndexQueryTest.java](../bundles/sirix-query/src/test/java/io/sirix/query/XmlRenameIndexQueryTest.java):`renamedDescendantsAreFoundAtTheirNewPath` (explicit index scan, fresh index and traversal); [PathSummaryNameReuseTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/path/summary/PathSummaryNameReuseTest.java) (clause 6: a rename and a removal whose old name's key another name can take, with and without an automatic flush; a path that keeps its name when the first of two entries goes); [PathSummaryHistoryPropertyTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/path/summary/PathSummaryHistoryPropertyTest.java) (clauses 1 to 4 and 6 for every revision of a random history, in the process that wrote it and after a reopen, against counts of paths and names from a walk over the document); [PathSummaryLoadFailureTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/path/summary/PathSummaryLoadFailureTest.java) (clause 7 for an absent and a failing record at the root's first child, a class's first child and a right sibling, the next complete open and the released reader)
- **Evidence class:** code+test (source inspection and focused execution); writers outside the ordinary transaction are not covered
- **Gap/note:** Found on 2026-12-23 while working on `xn:diff` ([write-up](../docs/postmortems/path-summary-shared-rename.md)). A rename of a record whose path class other records shared created a new class only for an element or a JSON member. For an attribute, a namespace or a processing instruction it created none, and the renamed record was given its parent's path node, so a path index listed the attribute under the element's path. When the record's element was removed afterwards, that path node lost one reference too many and was deleted while other elements still named it, and the next insert below one of them failed with a `ClassCastException`; a commit in between persisted the dangling link. The same branch also attached the path classes of a renamed element's grandchildren to the wrong parent and skipped its processing instructions, and a rename into an existing class merged descendants by level rather than by parent. Every rename that splits or merges classes now re-attributes the subtree as a move does. JSON was not affected: a JSON rename always renames a member, which that branch handled. The property covers the ordinary transaction's operations; the bulk page assembler, the parallel importer and diff-driven writers are not covered by it. Found on 2026-12-25: after an automatic commit, a path class whose record was read again had no name yet when its last member was removed, so the lookup of children by name kept its entry and the next use of the name failed with a `ClassCastException` ([PathClassLookupAfterCommitTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/path/summary/PathClassLookupAfterCommitTest.java)). Clause 6 was added on 2026-12-25 ([write-up](../docs/postmortems/path-summary-name-key-reuse.md)). A namespace prefix is not part of a path's identity (two elements with one namespace and local name share a class whatever their prefixes are); a class shows the prefix of the record that created it and none after that prefix has left the dictionary. The histories of `PathSummaryHistoryPropertyTest` hold no `truncateTo`.

A path summary holds one path class per distinct path of the document's named records, with its
kind, its name, its level and the number of records that have this path. Every write of a node
transaction (insert, rename, move, remove, a value change and a subtree import) and every commit
keep it so:

1. Every link a path node stores MUST name a path node of the same revision that exists: its
   parent, its first child and its left and right siblings. Each MUST name it back: a child names
   its parent, a right sibling names its left sibling and the reverse, and a first child has no left
   sibling. A child is one level below its parent. Where the resource stores child counts, a path
   node's count is the number of its children.
2. Every record with a path (an element, an attribute, a namespace, a processing instruction, a JSON
   member or array) MUST name a path node that exists, has the record's kind and name, and is a
   child of the path node of the record's closest ancestor with a path, or of the document root.
3. A path node's reference count MUST equal the number of records that name it, and no path node
   with a reference count of zero may remain. After each write the path summary MUST equal the one
   that an import of the same document into an empty resource builds: the same paths, kinds, levels,
   reference counts and child counts, and every record assigned the same path. A rename of a record
   whose class other records share therefore gives the renamed subtree classes of its own, and a
   rename to a path that exists moves the subtree's records into the existing classes.
4. A commit MUST persist only a path summary that meets clauses 1 to 3, so that a reopened resource
   and every reader of the revision see the same classes as the writer did.
5. After a rename that splits or merges path classes, every PATH and CAS index MUST contain the
   same entries as a fresh build over the renamed document. This includes attributes, namespaces,
   processing instructions and values whose path is inherited from their parent. Records outside
   the renamed subtree retain their index entries. A NAME index MUST reflect the renamed record's
   new name and retain the other records' names. These invariants hold before commit and in every
   committed revision, and rolling back a rename restores the earlier entries. A rename that
   changes path classes MUST maintain the affected entries without another subtree walk or
   retaining a list of the document records. Resources without PATH and CAS indexes incur no
   additional subtree work.
6. A path node stores no name, only the keys of its local name and its namespace URI in the name
   dictionary of its kind. While a path node exists, the dictionary MUST hold both names under those
   keys. A name whose last occurrence is given up can free its key (FMT-503), and the next new name
   with the same hash code gets it. An operation that removes or renames a record MUST therefore give
   up the record's names only after the path summary holds no path node for them any more; at no time
   may a path node resolve to a name that none of its records had before or has after the operation.
7. Opening the path summary of a revision MUST read every class of it or fail. A path node that a
   stored link names and that cannot be read, because its record is absent or its page fails to
   load, MUST fail the open with a `SirixIOException` that names the node and the revision and
   carries the failure of the read, if there was one, as its cause. It MUST NOT be answered from the
   classes read before it, nor leave an incomplete summary in a cache, and the refused open MUST
   release the reader it started.
8. The document root belongs to every summary. A cursor move of an open summary to its root that the
   storage cannot answer MUST fail in the same way, never by answering that there is no root: a
   path lookup that went on from where the cursor stood would return the classes below that node as
   if they were all.

### TXN-912 — A write takes effect or is refused

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [KeyValueLeafPage.java](../bundles/sirix-core/src/main/java/io/sirix/page/KeyValueLeafPage.java):`resizeRecord`, `processEntries`; [AbstractNodeHashing.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/node/AbstractNodeHashing.java):`persistIfDetached`, `walkMovePath`; [XmlNodeHashing.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/node/xml/XmlNodeHashing.java):`applyChange`, `closeElement`; [XmlNodeTrxImpl.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/node/xml/XmlNodeTrxImpl.java):`setName`, `moveSubtreeToFirstChild`, `moveSubtreeToRightSibling`; [InsertPos.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/node/xml/InsertPos.java):`processMove`; [JsonNodeTrxImpl.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/node/json/JsonNodeTrxImpl.java):`setBooleanValue`, `moveSubtreeToFirstChild`, `moveSubtreeToRightSibling`; [AbstractIndexController.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/node/AbstractIndexController.java):`requireBuildable`, `buildOrForget`
- **Verified by:** [FullPageWriteTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/node/FullPageWriteTest.java) (one case per way a write was lost, and the two reported programs); [FullPageWritePropertyTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/node/FullPageWritePropertyTest.java):`everyWriteTakesEffect` (clauses 1, 2 and 4 on random JSON and XML documents and random changes against a plain model, with the versioning types, string compression, hashes, counts, DeweyIDs and automatic commits varied); [WriteCursorAccessorTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/node/WriteCursorAccessorTest.java) (clause 4: every accessor without a parameter, for every record kind at every size near a limit, answers through a write cursor what a reader of the reopened resource answers); [JsonAutoCommitMoveTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/node/json/JsonAutoCommitMoveTest.java) (clause 1 for a move into which an automatic commit or flush falls); [GrowingPageWriteTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/node/GrowingPageWriteTest.java) (clause 1 for a move or a rename that makes the page of its record grow); [ArrayBooleanChangeTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/node/json/ArrayBooleanChangeTest.java) (clause 1 for the cursor, the statistics and the index that follow a changed boolean of an array); [JsonMoveAllocationTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/node/json/JsonMoveAllocationTest.java) (what clause 1 may cost a JSON move without hashes: no copy of the moved value); [XmlHashRefreshWorkBudgetTest.java](../bundles/sirix-core/src/test/java/io/sirix/budget/XmlHashRefreshWorkBudgetTest.java):`anAncestorThatStaysWhereItIsIsNotStoredAgain`, `aRenameStoresARecordOutsideItsPageOnce` (what clause 1 may cost the XML hash maintenance and a rename: a record is stored again only when a change moved it out of its page). [FailedIndexCreationTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/node/FailedIndexCreationTest.java) (clause 3 for the creation of indexes: each refusal, a failure during and after the build, and the changes that follow it, in the same and in later transactions). For clause 3, the DeweyID refusal coverage is mapped by [JAPI-305](JAPI-java-api.md#japi-305--stored-deweyids-follow-the-document); refusal beyond the value and name sizes exercised remains unverified.
- **Evidence class:** code+test (source inspection and focused execution)
- **Gap/note:** Found on 2026-12-25 while checking the reports [#1694](https://github.com/sirixdb/sirix/issues/1694) and [#1696](https://github.com/sirixdb/sirix/issues/1696) ([write-up](../docs/postmortems/2026-12-25-writes-lost-in-a-full-page.md)). The property leaves the order of DeweyIDs after a move to the tests of the requirements on DeweyIDs. What string compression has to keep is stated and tested under VER-301. The former clause 3 violation for oversized DeweyIDs is addressed by [JAPI-305](JAPI-java-api.md#japi-305--stored-deweyids-follow-the-document), which owns the length limit, refusal contract and regression coverage. For values and names no limit is known: the tests write values of up to 100,000 characters, and a trial outside the test suite wrote and read back values of up to 40 MiB and names of up to 5 MiB. A limit that no test reached says nothing about how a change beyond it is refused.

A record is stored in its page or, when the page has no room for it or it exceeds the size of a
record in a page, outside it. The page is an implementation detail, so:

1. A call of a node transaction that changes the document and returns normally MUST have taken
   effect: every read of the same transaction after the call, at the cursor or after a move, sees the
   values, names and links the call asked for, the hashes, descendant counts and DeweyIDs that
   follow from them, and every other record unchanged. This MUST hold for every size of the value or
   name, however full the page of any record the call changes is, for every versioning type, with and
   without string compression, hashes, counts and DeweyIDs, and however many changes and automatic
   commits the transaction already made.
2. A commit MUST store the state the transaction read before it, and every later reader of the
   revision, in the same process or after a reopen, MUST see that state. VER-301 states this for
   the pages a commit combines or compresses.
3. A change that cannot be stored MUST be refused with an exception that names the limit. A call MUST
   NOT return normally without its effect, and a commit MUST NOT fail because of values the
   transaction accepted. The creation of indexes is such a change: if it fails, the catalogue MUST hold
   the definitions it held before, so that no commit stores one without its index, and the resource
   takes changes as before. What can never be built MUST be refused before anything is written: a
   path or CAS index in a resource without a path summary, and a CAS index of the type `xs:QName`.
4. Where a record is stored and in which of the two record layouts MUST NOT be observable, neither to
   the writer (TXN-202) nor to a reader. A field
   the resource does not store, such as the child count of a resource without child counts, reads the
   same before and after its record leaves the page, so a hash computed from it stays valid.

A rename with hashing disabled performs no own-hash computation: it has no hash state to
maintain. This cost is checked by `XmlHashRefreshWorkBudgetTest.aRenameWithoutHashesComputesNoHash`.

### TXN-913 — Restricted index membership follows a retained path class

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [PathSummaryWriter.java](../bundles/sirix-core/src/main/java/io/sirix/index/path/summary/PathSummaryWriter.java):`adaptPathForChangedNode`
- **Verified by:** [XmlRenameIndexTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/XmlRenameIndexTest.java):`restrictedIndexesTrackExclusiveRenameMembership`, `eachRevisionAgreesWithAFreshBuild`; [XmlFilteredRenameIndexQueryTest.java](../bundles/sirix-query/src/test/java/io/sirix/query/XmlFilteredRenameIndexQueryTest.java):`filteredPathIndexAfterAnExclusivePathIsRenamed`
- **Evidence class:** code+test (focused execution)
- **Gap/note:** Restricted PATH and CAS definitions depend on path expressions, even when a rename preserves the numeric path class key.

1. If an XML rename keeps the path classes of its descendants, a PATH or CAS index restricted to
   path expressions MUST add the postings of classes that begin to match its expressions and remove
   the postings of classes that cease to match. A posting whose class still matches or still fails
   to match MUST remain as before. CAS values that inherit a parent's class follow that class.
2. Before commit and in every committed revision, these postings MUST equal a fresh build of the
   index. A rollback restores the entries of the prior revision.
3. An unrestricted PATH or CAS definition MUST incur no descendant index maintenance on a retained-class
   rename. Restricted definitions incur a document subtree walk only if their matching class membership
   changes. The implementation MUST NOT retain a list of the document records.

### TXN-914 — JSON array projection membership and maintenance

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [ProjectionIndexHOTStorage.java](../bundles/sirix-core/src/main/java/io/sirix/index/projection/ProjectionIndexHOTStorage.java):`putSegmentPage`, `removeSegmentPage`; [IndexDefs.java](../bundles/sirix-core/src/main/java/io/sirix/index/IndexDefs.java):`requireArrayRecordPath`; [ProjectionIndexChangeListener.java](../bundles/sirix-core/src/main/java/io/sirix/index/projection/ProjectionIndexChangeListener.java); [ProjectionIndexBuilder.java](../bundles/sirix-core/src/main/java/io/sirix/index/projection/ProjectionIndexBuilder.java); [ProjectionBulkLoad.java](../bundles/sirix-core/src/main/java/io/sirix/index/projection/ProjectionBulkLoad.java); [ProjectionIndexRowExtractor.java](../bundles/sirix-core/src/main/java/io/sirix/index/projection/ProjectionIndexRowExtractor.java); [SirixVectorizedExecutor.java](../bundles/sirix-query/src/main/java/io/sirix/query/scan/SirixVectorizedExecutor.java)
- **Verified by:** [ProjectionBuildThenEditTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/projection/ProjectionBuildThenEditTest.java) (a build and edits in one transaction); [XmlFieldContentProjectionTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/projection/XmlFieldContentProjectionTest.java) (content of a projected XML element); [XmlRenameProjectionTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/projection/XmlRenameProjectionTest.java) (renames in XML); [ProjectionIndexDescriptorStorageTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/projection/ProjectionIndexDescriptorStorageTest.java):`aSidePageThatTheAppendBatchStillOwnsIsReplacedAndRemoved`, `aReplacedSegmentOfTheSameBuildIsCommittedWholeOrNotAtAll`, `aReplacedRowGroupOfTheSameBuildIsCommittedWholeOrNotAtAll`, `aPatchedColumnOfTheSameBuildIsCommittedWholeOrNotAtAll`, `aDeletedRowGroupOfTheSameBuildIsGoneOrTheCommitIsRefused`; [StoredHistoryPowerLossTest.java](../bundles/sirix-core/src/test/java/io/sirix/crash/StoredHistoryPowerLossTest.java):`aProjectionEditedByItsBuildIsWholeAfterACrashAtAnyWrite`; [JsonProjectionRecordPathTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/node/json/JsonProjectionRecordPathTest.java); [ProjectionBuildWalkWorkBudgetTest.java](../bundles/sirix-core/src/test/java/io/sirix/budget/ProjectionBuildWalkWorkBudgetTest.java); [JsonProjectionRecordPathQueryTest.java](../bundles/sirix-query/src/test/java/io/sirix/query/JsonProjectionRecordPathQueryTest.java); [ProjectionRecordPathHttpTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/crud/ProjectionRecordPathHttpTest.kt); [QueryTest.kt](../bundles/sirix-kotlin-cli/src/test/kotlin/io/sirix/cli/commands/QueryTest.kt):`aProjectionRecordPathWithoutAnArrayIsRefused`; [ProjectionAccessPolicyTest.java](../bundles/sirix-mcp/src/test/java/io/sirix/mcp/ProjectionAccessPolicyTest.java):`noToolDefinesAProjection`; [JsonProjectionMembershipTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/node/json/JsonProjectionMembershipTest.java); [ProjectionIndexCatalogServingTest.java](../bundles/sirix-query/src/test/java/io/sirix/query/ProjectionIndexCatalogServingTest.java):`mixedArrayCoveredRowsAgreeWithDocument`, `nonArrayAggregateUsesDocumentSemantics`, `unrepresentablePredicatePreservesDocumentError`; [RootArrayGateWorkBudgetTest.java](../bundles/sirix-query/src/test/java/io/sirix/query/budget/RootArrayGateWorkBudgetTest.java); [RootArrayGateAllocationBudgetTest.java](../bundles/sirix-query/src/test/java/io/sirix/query/budget/RootArrayGateAllocationBudgetTest.java); [LiveWriterArrayFieldRegressionTest.java](../bundles/sirix-query/src/test/java/io/sirix/query/scan/LiveWriterArrayFieldRegressionTest.java); [LiveWriterArrayFieldPropertyTest.java](../bundles/sirix-query/src/test/java/io/sirix/query/scan/LiveWriterArrayFieldPropertyTest.java); [PathSummaryArrayChildPropertyTest.java](../bundles/sirix-query/src/test/java/io/sirix/query/scan/PathSummaryArrayChildPropertyTest.java); [TimedCommitRootCheckTest.java](../bundles/sirix-query/src/test/java/io/sirix/access/trx/node/TimedCommitRootCheckTest.java)
- **Evidence class:** code+test (source inspection and focused execution)
- **Gap/note:** The explicit abandonment route for an unsupported maintenance operation is not exercised by these histories.

The record path of a JSON projection MUST end in an array: its rows are the elements of the arrays
that it selects. `/[]`, `/records/[]`, `/a/[]/b/[]`, `//records/[]` and `/.""/[]`
([CONF-116](CONF-configuration.md#conf-116--an-empty-member-name-in-a-json-path)) are record paths. The empty text, `/a`,
`/a/[]/b` and `/`, the member with the empty name, are not, whatever the documents hold there. Every way to define a projection over JSON MUST
refuse such a path: the query functions and through them REST, which answers 400 in its ordinary error
form, and the command line; the definitions of the Java API; and a definition given before the load.
MCP offers no tool that defines an index. The refusal MUST come before anything is written. It leaves
no revision, no definition, no write transaction and no changed byte, and an open write transaction
keeps its uncommitted changes. Its message MUST be one sentence that names the refused path, the reason
and an example of a right path. Reading a catalogue that holds such a definition is an error. An XML
projection is not affected: each element that its record path selects is a row.

A JSON projection MUST contain precisely one row for each
direct element of each matching array, in document order. Scalar, null and nested array
elements contribute rows with no declared fields present. Descendants of those elements and
the matching array container itself do not contribute additional rows. What is not an array at the
place of the record path, an object, a scalar or `null` in some revision, contributes no row; it MUST
neither be served as one nor make a commit fail, and a query reads it from the document. A missing or differently
typed field of an object follows the existing column presence and representability rules. If no array matches, the projection is empty or unavailable.
A build MUST find every matching array, also below objects that have no name of their own, and MUST
read nothing of the document but the way to those arrays, their elements and the fields of these.

Every committed revision MUST satisfy this rule independently of the mutation route or versioning
type. In particular, replacing a matching array or its elements, moving a subtree and renaming an
ancestor MUST preserve the membership rule. Arrays containing both objects and other kinds of
elements MUST remain maintainable. A query whose source semantics cannot be answered completely
from the maintained rows, including the document route’s error semantics, MUST use the document.
In particular, applying `[]` to a non-array document selects no rows: an aggregate MUST NOT
read a same-named field on that document's object root. Comparing an array-valued field as a
scalar MUST preserve the document engine's atomization error, even when no scalar row matches.
Mixed element kinds alone MUST NOT invalidate the projection. Field path classes outside the
selected array cannot supply values to its rows. Each live field path class links to a live
parent path class or to the synthetic document root (key 0). A missing or negative parent
of a live path class is inconsistent persistent state. An array path class uses the canonical
synthetic array name and is unique under its parent. Exact array-child lookup preserves the
path-summary cursor.

In a projection of an XML resource, the cell of a field that names an element depends on what stands directly inside that element
([TXN-916](#txn-916--rows-and-cells-of-an-xml-projection), clause 3). So every change directly inside the element MUST reach its
row, and its place in a sorted view, whatever the path class of the changed node: an element, a comment or a processing
instruction that comes or goes, a text, a move and an import. What lies further down, and the attributes of the element, do
not take part. The index then holds what one that is built after the change holds. A rename gives every path at and below its node
another name, mostly without giving the path class another number. Records and fields that are none by their new path leave
the index, those that become one enter it, and later changes of the same transaction follow the new paths.

If the writer cannot establish correct maintenance for a supported document, the projection MUST
be marked unavailable from that revision onward, with a diagnostic and an explicit rebuild route.
The document edit and commit MUST succeed. Genuine inconsistent persistent state remains an error.
Previously committed revisions retain their own projection state.

One transaction may build a projection and edit the document before its commit, in any order and any
number of times; the committed projection is the one that two transactions, one for the build and one
for the edits, leave. An edit MAY replace or remove a side page that the append batch of the build still
owns. It does so by the reference in the leaf alone, never in the batch, which still writes the old page.
The space of that page is the price: with `KEEP_OPEN_ASYNC_FLUSH`, whose batch goes into the data file, the
bytes stay there without a reference, at most once for each page of the build that an edit touches. In the
other modes the batch goes to the spill file, the commit copies only pages with a reference, and nothing
stays unused. If a write fails in the middle of such a replacement or removal, the transaction MUST become
rollback-only: its commit is refused with that failure as the cause. After a power loss at any write, the
revision before is whole, and the new one is there with its projection and its edits or not at all.
Index maintenance in the middle of an operation MUST NOT wait for the background flush: the end of a flush
gives back record pages, and the writer of the operation stands on one of them. The size of a value decides
whether its page is such a side page; it MUST NOT decide whether the transaction can commit.

Whether the source is an array, and whether a compared field holds arrays, is decided once for each
committed revision. A repeated query over the same source and fields MUST NOT allocate or read a record
for these checks. The first query with comparisons reads what they ask of the revision, the shapes and
names of all compared fields and the kind of the root, with one read transaction. A live writer decides the kind of its root again after a change, a rollback or a
revert, and not between two queries without one.

A query over the uncommitted state of a live writer MUST give the document's answer or the document's
error. The projection answers it only without a comparison, and only when its columns represent every
value: which fields hold arrays or nulls is known for committed revisions alone. Everything else MUST
reach the document over the same transaction; it MUST NOT fail, and MUST NOT ask for the path summary
of a revision that does not exist yet. The writer's cursor moves for the kind of the root only under
the transaction's lock, and returns before the lock is released. The kind is kept only when the
mutation sequence is the same before and after it was read, so that a timed commit on another thread
neither breaks the check nor leaves a wrong answer. Asking again takes no lock.

### TXN-915 — Who sets the flag of a repeated name

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [RepeatedNames.java](../bundles/sirix-core/src/main/java/io/sirix/index/path/summary/RepeatedNames.java); [PathSummaryWriter.java](../bundles/sirix-core/src/main/java/io/sirix/index/path/summary/PathSummaryWriter.java):`memberAdded`, `memberRemoved`, `remapMovedPath`; [BulkJsonTreeAssembler.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/node/json/BulkJsonTreeAssembler.java); [FusedSliceAndScan.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/node/json/FusedSliceAndScan.java); [JsonReplayPaths.java](../bundles/sirix-core/src/main/java/io/sirix/service/json/replay/JsonReplayPaths.java)
- **Verified by:** [RepeatedNameFlagPropertyTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/path/summary/RepeatedNameFlagPropertyTest.java); [RepeatedNameFlagTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/path/summary/RepeatedNameFlagTest.java); [MemberInsertWorkBudgetTest.java](../bundles/sirix-core/src/test/java/io/sirix/budget/MemberInsertWorkBudgetTest.java); [MemberInsertByQueryWorkBudgetTest.java](../bundles/sirix-query/src/test/java/io/sirix/query/budget/MemberInsertByQueryWorkBudgetTest.java)
- **Evidence class:** code+test
- **Gap/note:** Clause 5 sets the flag without need when an object that was stored before this transaction has members on other pages. Reading those pages instead is open; [REPEATED_NAMES.md](../docs/REPEATED_NAMES.md#what-an-insert-costs) has both prices.

A path class of an object member has the flag of [FMT-506](FMT-disk-format.md#fmt-506--the-flag-of-a-repeated-member-name)
in every revision in which an object has the name twice. Every write of a JSON node transaction keeps it so.

1. **Set.** When a member comes into an object that has a member of the same path class, the transaction MUST set
   the flag of that class. A member comes into an object by an insert, by every kind of import, by a copy, by a rename,
   and by a move of its subtree to another object.
2. **Kept.** No removal, rename, move or commit clears a flag. It goes with its path class when the last member of the
   class is gone, and a class that is made later starts without it. A class that is renamed in place keeps it. When a rename
   or a move gives the members of a subtree other classes, each new class MUST get the flag if the old one has it.
3. **History.** A flag belongs to its revision. A rollback and a revert bring back the flags of the revision they
   return to, and a truncation leaves the flags of the revisions that stay as they are. A copy of a history copies them.
4. **No walk where the answer is known.** The transaction MUST NOT read a member of the object to answer clause 1 if
   - the class has no other member, or has the flag;
   - the object or the class was made in this transaction, since its last commit, and the objects got their
     members of the class in the order of their node keys, as they do in every import;
   - the object got its last members in this transaction too, one after the other;
   - a member of the same class was the last one taken out of the object, as in a replacement;
   - the caller has looked the name up in the revision that the transaction continues.
5. **The bound of the walk.** Otherwise it reads the names of the members, and only on pages that the same change has
   read. If a member lies on another page, it MUST set the flag without reading it. In no other case
   does a write set a flag without a repetition; a member that left its object counts for no object. The first walk looks for the one name,
   a second one keeps the classes of all members. After that they are known until the commit, so n inserts into one object
   read its members twice at most.
6. **Work.** No write reads a page for the flag. The memory for clauses 4 and 5 is bounded by the number of path classes,
   and is not by the number of members.

**Acceptance criteria.** Random histories of inserts at each place, imports, renames, moves, copies, replacements,
removals, commits, rollbacks and reverts, over names from a small alphabet and for every versioning type: in each revision, also
after the store was opened again and while older readers are open, a walk over all objects finds a name twice only in classes
with the flag. Histories without a repeated name whose objects fit into a page have no flag at all. Count the members read:
none for the cases of clause 4, each member twice at most for 10,000 inserts one after the other into one object.

### TXN-916 — Rows and cells of an XML projection

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [ProjectionIndexRowExtractor.java](../bundles/sirix-core/src/main/java/io/sirix/index/projection/ProjectionIndexRowExtractor.java); [ProjectionIndexChangeListener.java](../bundles/sirix-core/src/main/java/io/sirix/index/projection/ProjectionIndexChangeListener.java); [ProjectionIndexBuilder.java](../bundles/sirix-core/src/main/java/io/sirix/index/projection/ProjectionIndexBuilder.java); [ProjectionBulkLoad.java](../bundles/sirix-core/src/main/java/io/sirix/index/projection/ProjectionBulkLoad.java)
- **Verified by:** [ProjectionIndexXmlRowsTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/projection/ProjectionIndexXmlRowsTest.java); [XmlNumberTextTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/projection/XmlNumberTextTest.java)
- **Evidence class:** code+test
- **Gap/note:** No XML query reads such an index yet; see [PROJECTION_INDEX_XML.md](../docs/PROJECTION_INDEX_XML.md).

An XML projection is declared by a record path, and by field paths that each begin with the record
path and end at an element or an attribute. Two names are equal when their namespace URI and their
local name are equal; the prefix does not count, and a name without a prefix in the declaration has
no namespace unless the declaration was made where a default element namespace is in scope.

1. **Rows.** In every revision the projection MUST hold precisely one row for each element that the
   record path selects, in document order. A record inside another record has its own row, after
   the row of the outer one. No record gives an empty projection, not an error.
2. **Fields.** The field of a record is what the rest of the field path, after the record path,
   selects when it starts at that record. With the record path `//r`, the field `//r/n` is the child
   `n` of that record and not one of a record inside it, and the field `//r//n` is every `n` below it.
3. **Cells.** A cell is in one of three states.

   | The field selects | Cell |
   |---|---|
   | nothing | absent |
   | one attribute, or one element without element children | present, with its text; the text of an element is all its text nodes put together, and comments and processing instructions do not count |
   | one empty attribute or element | present, with the empty text |
   | one element with element children, also in mixed content | present, without a value |
   | more than one node | present, without a value |

4. **Values.** The declared type decides which texts a present cell can hold. Any other text MUST give
   a cell that is present without a value. It MUST NOT give a wrong value, and MUST NOT fail the
   edit, the build or the commit.

   | Declared type | Texts with a value | Value |
   |---|---|---|
   | string | every text | the text, unchanged |
   | long, integer, int | a number as below, integral, at most 2^53 in magnitude, and not negative zero | the integer |
   | double, decimal, float | a number as below whose value is finite and not negative zero | the `xs:double` that the text casts to |
   | boolean | `true`, `false` | the boolean |
   | date, dateTime | the canonical text of FMT for the column kind | the instant |

   A number is, after white space (space, tab, line feed, carriage return) is removed at both ends, an
   optional sign, ASCII digits with at most one decimal point and at least one digit, and an optional
   exponent. `INF`, `NaN`, hexadecimal forms, type suffixes and other digits are not numbers here. Whether
   a number is integral and within 2^53 is asked of the number that the text denotes, not of the double
   next to it: `9007199254740993` and `1.00000000000000000001` have no value in a column of integers.
5. **The text of a number.** A numeric column MUST record whether the text of each of its cells is the
   plain form of the number ([FMT-312](FMT-disk-format.md#fmt-312--column-flags-row-keys-and-labels-of-an-xml-projection)).
   Where it is not, as in ` 3 `, `007`, `1e2` or `1.50`, the value answers numeric
   questions only, and everything that depends on the text MUST read the document.
6. **Maintenance.** Items 1 to 5 MUST hold in every committed revision, whatever edits led to it: new
   and removed nodes, changed text and attribute values, moves and renames of records, fields and the
   elements above or below them, replaced subtrees, and texts that merge. This is independent of the
   versioning type, of whether the index was created before or after the load, and of other indexes.
   An index MUST NOT make an edit or a commit fail. If correct maintenance cannot be
   established, the projection becomes unavailable from that revision onward, as in TXN-914.
7. **Queries.** A query answered from the projection MUST give the result, or the error, of the
   document. A cell present without a value, a cell whose type does not fit the question, and
   anything else the rows do not decide MUST be read from the document.

### TXN-921 — A value is stored exactly, or the call fails

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [Utf8.java](../bundles/sirix-core/src/main/java/io/sirix/utils/Utf8.java):`encode`, `check`; [Names.java](../bundles/sirix-core/src/main/java/io/sirix/index/name/Names.java):`setName`; [JsonNodeTrxImpl.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/node/json/JsonNodeTrxImpl.java):`preparePrimitiveText`, `setObjectKeyName`; [NodeKind.java](../bundles/sirix-core/src/main/java/io/sirix/node/NodeKind.java):`TEXT`, `COMMENT`, `PROCESSING_INSTRUCTION`; [XmlDeweyIDManager.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/node/xml/XmlDeweyIDManager.java):`computeNewDeweyIDs`; [JsonNumber.java](../bundles/sirix-core/src/main/java/io/sirix/service/json/JsonNumber.java):`of`, `requireStorable`; [AtomicValues.java](../bundles/sirix-query/src/main/java/io/sirix/query/json/AtomicValues.java); [NumberText.java](../bundles/sirix-query/src/main/java/io/sirix/query/json/NumberText.java); [ImportInput.java](../bundles/sirix-query/src/main/java/io/sirix/query/function/ImportInput.java):`json`; [JsonBodyParser.kt](../bundles/sirix-rest-api/src/main/kotlin/io/sirix/rest/JsonBodyParser.kt); [JsonUpdate.kt](../bundles/sirix-rest-api/src/main/kotlin/io/sirix/rest/crud/json/JsonUpdate.kt):`insert`; [ToolHandlers.java](../bundles/sirix-mcp/src/main/java/io/sirix/mcp/ToolHandlers.java):`update`; [JsonShredder.java](../bundles/sirix-core/src/main/java/io/sirix/service/json/shredder/JsonShredder.java):`createStringReader`, `createFileReader`; [JsonPartitioner.java](../bundles/sirix-core/src/main/java/io/sirix/service/json/shredder/JsonPartitioner.java):`reader`; [JacksonJsonShredder.java](../bundles/sirix-core/src/main/java/io/sirix/service/json/shredder/JacksonJsonShredder.java):`createStringParser`; [Compression.java](../bundles/sirix-core/src/main/java/io/sirix/utils/Compression.java):`decompress`; [XmlNodeTrxImpl.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/node/xml/XmlNodeTrxImpl.java):`setName`, `setValue`, `validateOwnedName`, `insertSubtree`, `replaceNode`; [AbstractIndexController.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/node/AbstractIndexController.java):`validateStructuralChange`; [ProjectionIndexChangeListener.java](../bundles/sirix-core/src/main/java/io/sirix/index/projection/ProjectionIndexChangeListener.java):`validateStructuralChange`; [XmlDBNode.java](../bundles/sirix-query/src/main/java/io/sirix/query/node/XmlDBNode.java):`setName`, `replaceWith`; [IndexDef.java](../bundles/sirix-core/src/main/java/io/sirix/index/IndexDef.java):`checkedNames`, `checkedPaths`
- **Verified by:** [HalfSurrogatePairTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/node/json/HalfSurrogatePairTest.java); [IndexDefinitionTextTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/IndexDefinitionTextTest.java); [Utf8PropertyTest.java](../bundles/sirix-core/src/test/java/io/sirix/utils/Utf8PropertyTest.java); [HalfSurrogatePairQueryTest.java](../bundles/sirix-query/src/test/java/io/sirix/query/HalfSurrogatePairQueryTest.java); [CollidingFieldNamesQueryTest.java](../bundles/sirix-query/src/test/java/io/sirix/query/CollidingFieldNamesQueryTest.java); [CompressedTextRoundTripTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/node/xml/CompressedTextRoundTripTest.java); [XmlMovedSubtreeDeweyIDsTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/node/xml/XmlMovedSubtreeDeweyIDsTest.java); [XmlImportExactnessTest.java](../bundles/sirix-core/src/test/java/io/sirix/service/xml/shredder/XmlImportExactnessTest.java); [ExactTextRouteTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/crud/ExactTextRouteTest.kt); [JsonInputExactnessTest.java](../bundles/sirix-core/src/test/java/io/sirix/service/json/shredder/JsonInputExactnessTest.java); [ProjectedValuesQueryTest.java](../bundles/sirix-query/src/test/java/io/sirix/query/ProjectedValuesQueryTest.java); [UnstorableNumberTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/node/json/UnstorableNumberTest.java); [RefusedMutationTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/node/RefusedMutationTest.java); [XmlNameConflictTest.java](../bundles/sirix-query/src/test/java/io/sirix/query/node/XmlNameConflictTest.java); [ExactValueQueryTest.java](../bundles/sirix-query/src/test/java/io/sirix/query/ExactValueQueryTest.java); [JsonBodyParserTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/JsonBodyParserTest.kt); [ExactValueToolTest.java](../bundles/sirix-mcp/src/test/java/io/sirix/mcp/ExactValueToolTest.java); [CollidingXmlNamesTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/name/CollidingXmlNamesTest.java); [JsonFidelityPropertyTest.java](../bundles/sirix-core/src/test/java/io/sirix/fidelity/JsonFidelityPropertyTest.java); [XmlFidelityPropertyTest.java](../bundles/sirix-core/src/test/java/io/sirix/fidelity/XmlFidelityPropertyTest.java); [XmlStartTagNamesTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/node/xml/XmlStartTagNamesTest.java); [XmlImportPositionTest.java](../bundles/sirix-core/src/test/java/io/sirix/service/xml/shredder/XmlImportPositionTest.java)
- **Evidence class:** code+test
- **Gap/note:** The maintainer decided on 2026-12-29 that JSON refuses half a surrogate pair, as XML does. That a load ends rollback-only, instead of being checked before its first record, is a choice of the implementation: a check in advance would read the input twice. When their load is refused, `jn:store` and `jn:load` leave no resource behind ([TXN-407](#txn-407--a-store-adds-its-resources-complete-or-not-at-all)), and REST removes the one it made. A read of a member by a name with half a surrogate pair (`$o."a\uD800"`) still answers with the member `a?`; updates by such a name find nothing. The refusal of NaN and the infinities is a choice of the implementation; storing them would keep what the node API was given, but the printed document would not be JSON. A double or float that a query *computes* is still printed by Brackit, which drops the zeros at the end of an exponent (`3.5e50 * 1` prints `3.5E5`) and rounds a fraction; it is stored exactly. `cast` of such a double to a string has the same fault, so a string index scan for `1e10` looks for `1.0E1`. The repair is one in Brackit (`AbstractNumeric.killTrailingZeros` must stop at the exponent). A load reads JSON with Gson, which refuses a number of 1,024 chars and more and one with about 65 zeros after its first digits, although both are JSON. Refusing them is a choice; storing them needs another tokenizer for loads. The JSON text `-0.0` is stored as a number equal to it, without its sign ([JAPI-307](JAPI-java-api.md#japi-307--equal-json-numbers)); keeping the sign costs a branch for each number of a load. An empty comment that an XML import leaves out follows JAPI-303; keeping it changes that rule and the node keys of every such import. The node API stores such numbers, but a load of the printed document refuses them. A refusal inside a query with several updates leaves the updates before it applied, as any failing update does.

1. After a commit that returned normally, every reader of the revision, in the same process or after a
   reopen, MUST read each value and each name exactly as it was given to the call that stored it: the
   same chars, the same number of the same numeric value, the same kind. This MUST hold for the empty
   name, for U+0000 and other control characters, for every size, and for every setting of the resource.
2. A text or name that has no exact stored form MUST be refused. UTF-8 has none for half a surrogate
   pair. Input bytes that are not UTF-8 stand for no text and MUST be refused by a load. Input that is
   not JSON MUST be refused by a load of JSON; it MUST NOT be taken for a string. The refusal MUST be an `UnstorableTextException`, which is an `UnstorableValueException` and a `SirixUsageException`, that
   names the code unit and its index in the text. It covers string values, member names, commit messages, the name of a revision's author and
   the names in an index definition, on every route that stores them.
3. A refused call for one node MUST have changed nothing: no record, path, name or index entry, and not
   the cursor. The refusal MUST NOT count as a mutation or trigger a count-based automatic commit.
   This applies also to invalid node kinds, insertion positions, move sources and replacement
   targets. A move to either sibling of the document root MUST be refused. A refusal must be determined before mutation accounting or a count-based commit, and
   any cursor movement used to validate the request must restore the original position. A structural move
   or rename that a JSON writer refuses during an append-only projection load obeys the same admission rule; an XML
   writer makes the change and the load gives its index up (TXN-916, item 6). A rename or replacement
   of an XML attribute or namespace MUST refuse an expanded attribute name or namespace prefix already owned by
   another record of the same element before changing or removing the old record. An XML element or
   attribute rename MUST refuse a prefix that conflicts with another name or an explicit namespace
   declaration on the same element.
   The transaction stays usable. A load MUST refuse an invalid destination or insertion position
   before counting or committing, when the refusal is known without consuming the stream.
   A load or streaming replacement reads its input as a stream, so a refusal inside it
   leaves the transaction rollback-only, as malformed input does; nothing of it MUST be committed by
   that transaction, and it is usable again after `rollback()`.
4. Two different names MUST stay two names, whatever their hash values are, in documents, the path
   summary, indexes and queries, over revisions, reverts and a reopen (FMT-503). A reader MUST compare
   the names or their keys in the dictionary. It MUST NOT compare a hash value with a key.
5. The same holds for a value that a query computes or copies: an update stores each atomic value, a number
   as the same number, a boolean and null as such, any other as its text, and drops none. A number that JSON
   has no text for (NaN and the infinities) or of a class that a store has no form for, and a value that is
   no JSON value, MUST be refused with an `UnstorableValueException`. A request body read as JSON keeps each
   number exactly. A stored number that a query prints MUST read back as the same number.
6. An XML document MUST be printable: a name, a namespace URI or a content that XML has no form for MUST be
   refused, by a change of a stored node as by an insert. What an XML import stores is decided by
   [JAPI-318](JAPI-java-api.md#japi-318--a-load-keeps-the-content-of-an-xml-document); every node of the input MUST be kept. Declaring the prefixes in
   use is left to the caller of the node API.
7. Where a resource stores DeweyIDs, every insert and move MUST leave each node with an ID of its own that
   is below its parent's and in document order, also after a commit, a rollback or a revert with the same
   transaction.

### TXN-922 — Every import of JSON takes the same texts

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [JsonText.java](../bundles/sirix-core/src/main/java/io/sirix/service/json/JsonText.java); [BulkJsonScanner.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/node/json/BulkJsonScanner.java); [FusedSliceAndScan.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/node/json/FusedSliceAndScan.java); [JsonShredder.java](../bundles/sirix-core/src/main/java/io/sirix/service/json/shredder/JsonShredder.java); [JacksonJsonShredder.java](../bundles/sirix-core/src/main/java/io/sirix/service/json/shredder/JacksonJsonShredder.java); [JsonPartitioner.java](../bundles/sirix-core/src/main/java/io/sirix/service/json/shredder/JsonPartitioner.java); [JsonBodyParser.kt](../bundles/sirix-rest-api/src/main/kotlin/io/sirix/rest/JsonBodyParser.kt)
- **Verified by:** [SingleValueDocumentTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/node/json/SingleValueDocumentTest.java); [JsonImportRoutesPropertyTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/node/json/JsonImportRoutesPropertyTest.java); [JsonPartitionerTest.java](../bundles/sirix-core/src/test/java/io/sirix/service/json/shredder/JsonPartitionerTest.java); [NdjsonAsArrayInputStreamTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/node/json/NdjsonAsArrayInputStreamTest.java); [JsonImportTextsTest.java](../bundles/sirix-query/src/test/java/io/sirix/query/json/JsonImportTextsTest.java); [JsonBodyParserTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/JsonBodyParserTest.kt)
- **Evidence class:** code+test
- **Gap/note:** The two limits of clause 2 are those that the parser of the ordinary load always had; they are a choice, not a need of the store.

1. An import of one JSON document MUST accept a text if it is one value under RFC 8259 (an object, an array, or a single string,
   number, boolean or null) and keeps the limits of clause 2, and MUST refuse every other text: a value, a separator or any other text behind the document, a missing or
   surplus comma or colon, a member without a value, a bracket closed by the other kind, a leading zero, a fraction or an
   exponent without digits, a literal in another spelling, a control character or an unknown escape sequence in a string, a comment.
2. A text with more than 255 open arrays and objects, with a number of more than 1,023 characters, or with an exponent that no
   number of a store has (FMT-305), MUST be refused. A
   string or a name MUST be taken at any length that the store can hold.
3. One byte order mark (U+FEFF) in front of the document MUST be ignored.
4. Every import of a document MUST decide the same for the same text, and MUST store the same document if it accepts: the load of a
   `JsonReader` or a Jackson `JsonParser` made by Sirix, `JsonNewVersion`, the bulk assembler, the parallel importer and the body of a REST request, from a
   string, a reader, a file or a stream, however the text falls into reads, buffers and chunks. A `JsonReader` is read strictly
   whatever strictness it was given.
5. A refused import MUST leave nothing that a commit could keep (TXN-921, clause 3).
6. Of an array that is split into partitions, each record MUST be read by these rules; an import of all partitions MUST refuse what
   stands between, in front of or behind them, if the array as one document would be refused.
7. In a text of several documents, such as line-delimited JSON, each document MUST be read by these rules, save that the next one
   may follow it.
8. Below a node of a stored document an import adds a fragment, which MUST be an array or an object. A single value is a whole
   document, and is taken below the document root only; inside a document the methods for one value insert it.

### TXN-923 — Where the members of a fragment without its root stand

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [JsonShredder.java](../bundles/sirix-core/src/main/java/io/sirix/service/json/shredder/JsonShredder.java); [JacksonJsonShredder.java](../bundles/sirix-core/src/main/java/io/sirix/service/json/shredder/JacksonJsonShredder.java); [JsonItemShredder.java](../bundles/sirix-core/src/main/java/io/sirix/service/json/shredder/JsonItemShredder.java)
- **Verified by:** [SiblingFragmentTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/node/json/SiblingFragmentTest.java)
- **Evidence class:** code+test
- **Gap/note:** Partial until a passing default-lane result is attributed to the test (CONV-102).

1. An import as left or right sibling that leaves out the root of its text (`SkipRootToken.YES`) MUST put every member of an
   object and every element of an array directly in front of or behind the node of the call, without a gap, as its siblings and
   in the order of the text, whatever the kinds of their values.
2. The hashes, the counts and the differences of the revision MUST be those of the same inserts made one by one.

### TXN-924 — What the cursor of a writer reads

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [AbstractNodeReadOnlyTrx.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/node/AbstractNodeReadOnlyTrx.java):`moveToSingletonWrite`, `frameReplaced`; [PageCursor.java](../bundles/sirix-core/src/main/java/io/sirix/page/PageCursor.java); [KeyValueLeafPage.java](../bundles/sirix-core/src/main/java/io/sirix/page/KeyValueLeafPage.java):`growSlottedPage`, `setCursor`; [NodeStorageEngineWriter.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/page/NodeStorageEngineWriter.java):`getModifiedPageForRead`
- **Verified by:** [WriterCursorInAGrowingPageTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/node/WriterCursorInAGrowingPageTest.java); [MoveInAFullPageTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/path/summary/MoveInAFullPageTest.java); [CursorOnAdoptedPagesTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/page/CursorOnAdoptedPagesTest.java); [AdoptedPageRefusalTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/page/AdoptedPageRefusalTest.java)
- **Evidence class:** code+test
- **Gap/note:** A cursor that stands on the record that is changed may read the field from before the change until it is moved again. Code that needs the new value moves to the record once more.

The cursor of a read-write transaction reads a record where it lies in the page, without a copy. It MUST NOT read memory that
the page has given back, or that holds something else than records.

1. **A page that grows.** A change can make a page too small, and the page moves to a larger block of memory. A cursor that
   stands on a record of this page MUST read the same from every field as before, whichever record was changed, without another
   move. This holds for every kind of node and for a record in its general form. The former block is given back after the
   cursor has left it.
2. **A page that the flush writes over.** A page that a bulk import has finished is encoded in place, over its records. From the
   start of this flush until it has ended the cursor MUST NOT read the page. A move to one of its records waits
   for the end of the flush and then reads what was written.
3. **A finished page before its flush.** Between a bulk import and its commit a move of the cursor MUST reach every record of
   the import, also one that is too long for a slot. To prepare a record of such a page for a change stays refused.
4. **Work.** A move inside a page does nothing for clause 1, and a move to another page stores one reference. A growth
   reads no record. Clause 2 waits only for a flush that holds the page.

**Acceptance criteria.** For every kind of XML and JSON node: put the cursor on it, change another record of the page until the
page has grown, and compare every field, with the memory of released blocks overwritten. Move and rename elements with attributes
in pages that are almost full: the classes of the attributes are below the class of their element after every change. Import
records on one page, on some and on many, with values that are short, too long for a slot and too long for a page; read them
with the importing transaction before, during and after a flush, and with a new one after the commit.

## Conditional write preconditions (TXN-311)

`R` is the token revision, `head` the head revision the writer is based on, and
`stamp(x)` the last-modified revision of record `x` in the head revision (VER-206).
An insertion point is the triple (parent `P`, anchor `A`, side `s`), where `A` is the
node the insertion is expressed relative to and `s` the side it is inserted on; for a
first-child or last-child insert `A` is `P` and the neighbour position is `P`'s first
or last child, and for a sibling insert the neighbour position is `A`'s sibling on `s`.
The context records are `A` only when `A != P`, and the insertion-side neighbour `B`
when present. `P` supplies the context stamp only when the container is empty.
For XML, a subtree includes its root, its descendants, and the attribute and namespace
records owned by every included element; the subtree predicate MUST scan those records.
Attribute or namespace membership changes MUST stamp the owning element (VER-206),
so removal remains visible even though the removed record is absent at `head`.

| Target kind | Rejected when | Explicitly not a conflict |
|---|---|---|
| Update, delete or replace of node `N` | `N` is absent at `head`; or `stamp(x) > R` for any record `x` in `N`'s subtree at `head`, including `N` and, for XML, attribute/namespace records of every included element | any change outside `N`'s subtree, including to `N`'s ancestors, siblings or their subtrees |
| Insert at insertion point (`P`, `A`, `s`) | `P` or `A` is absent at `head`; or `A != P` and (`A`'s parent at `head` is not `P` or `stamp(A) > R`); or the neighbour `B` on side `s` exists at `head` and (`B`'s parent is not `P` or `stamp(B) > R`); or `P` is empty at `head` and `stamp(P) > R` | a changed child count of `P`; an insert, delete or update elsewhere under `P`, including at the other end of the same array or object, provided it leaves the non-parent anchor (`A != P`) and occupied insertion-side neighbour unchanged in value, name, structural links and attribute/namespace membership |
| Whole document root, or a write with no single node target | `head > R` | nothing; this is the deliberately coarse resource-level case |

Every target kind is rejected additionally when the token's incarnation id differs from the
resource's current incarnation id, when `R > head`, or when `R < lastRevertRevision`. A rejection
names the target kind, the token's incarnation id and revision, and the resource's current incarnation id
and head revision. Weak entity tags are rejected by the interfaces that carry the token
(REST-204).

Informative: the predicates are evaluable from the head revision alone. For an update or
delete, walk the target subtree, including every included XML element's attribute and
namespace records, and stop at the first record with a larger stamp. Membership
removal is detected through the surviving owning element's stamp (VER-206).
For an insert, check `P` and `A` exist and, only when `A != P`, check that `A` is still
under `P` and `stamp(A) <= R`. If the insertion-side neighbour `B` exists, check that it
is under `P` and `stamp(B) <= R`. Relinking either context record stamps it, so these
checks establish the unchanged boundary without opening revision `R`. An absent
neighbour does not require `stamp(P)` while `P` is non-empty: after the last child or
before the first child, the unchanged child's insertion-side link proves that the
position is still empty. Only an empty `P` uses `stamp(P) <= R`; changing between
empty and non-empty changes its first-child link. A value, name, structural-link or
attribute/namespace membership change in either context record, including an
opposite-side link change, remains a conservative conflict even if the insertion-side
link is unchanged. Changes to
`P`'s child count and edits elsewhere under `P` that leave those context records
unchanged do not conflict; neither do derived hash or count changes (VER-206).

Rationale (informative): node hashes are not used to decide preconditions, even on a resource
that stores them. A hash exists only where `hashKind` is ROLLING, which is not the default
(CONF-111), and it is a 64-bit non-cryptographic value: a container's hash is its own hash plus
`PRIME` times the order-insensitive sum of its children's hashes (TXN-909), so equal hashes are
evidence of equal content and not proof. When this rule was decided the sum was also blind to some
ordinary edits: the own hash of a JSON array scalar and of an XML text, comment or processing
instruction covered no sibling key, so moving one among its siblings changed no hash, and an XML
move or rename dropped the children's part of the element's hash. TXN-909 and TXN-910 close those
two; every other reorder, and a move to another parent, always changed the hashes, because the own
hash of the moved record covered its parent key and, for the other kinds, its sibling keys. The stamp
predicate needs no hash: a reorder or a move rewrites links and therefore stamps the records it
touches (VER-206).

Rationale (informative): a revision number is a monotone logical clock for the resource, so a token
naming one is the same device as etcd's `mod_revision`, where a transaction compares the revision of
the keys it touches rather than of the whole store, and as Elasticsearch's `if_seq_no` per document.
Kubernetes' `resourceVersion` is the stricter whole-object form, rejected here because it would make
every write to a large document conflict. The incarnation id is the Kubernetes `uid` half of that pair: a
`resourceVersion` is only meaningful together with the `uid` of the object incarnation it came from,
because a deleted and recreated object restarts versioning, and truncate and whole-resource
replacement do exactly that to a Sirix resource. An independent cryptographically secure 64-bit draw
at creation, truncate, replacement and restore avoids allocator state being reset by database deletion
or backup restore; reproduction of a particular old id has probability 2^-64 (FMT-209). Paying nothing at write time and deciding on demand is what
distinguishes this from a stored per-subtree token such as the retired node hashes: the hash had to be
maintained up every ancestor on every commit, whereas the stamps TXN-311 reads are a by-product of
writing the records anyway.

## Model and error cases

A persistent commit has four observable stages: private mutation, appended but unacknowledged
pages, durable revision-record commit point, published head. The three outcomes are known pre-point failure (ordinary error, rollback/retry), known committed N (normal success despite cleanup faults), and unknown durability (CommitOutcomeUnknownException, writes stopped, no fsync retry). Cleanup and listener delivery occur after durability;
their failures cannot make the durable stage disappear. The file/device durability assumption
excludes lying flush implementations and arbitrary destruction of both valid copies.

Default source mappings use the core TestCore lanes; REST mappings use TestRestApi. Crash
harnesses run in [durability.yml](../.github/workflows/durability.yml) with `sirix.crash.run=true`. Mapping a suite does not imply every clause
is asserted. Planned conformance cases intentionally include double failures, cold reopen,
interruption, stalled workers and stale-forward secondary beacons.

## Deferred implementation and verification

- TXN-602: the two-crash model needs analysis. The future CommitRecovery model includes marker
  durability independently from page durability; TXN-616 decided that marker loss is tolerated
  rather than prevented.
- TXN-802–806: durable replay/resume and timeline-aware token registration remain follow-up work. The implemented bounded queue, overflow policy and callback ownership are specified in those requirements; configuration is owned by CONF-201.
- TXN-102: existing 5-second node-writer and 20-second page-writer admission bounds are recorded; any API consolidation is outside this P0 draft.
- TXN-311: the check, its exception, the subtree walk and its work-budget assertion are implemented. Conformance cases for a token from before a resource replacement, a database recreation and a backup restore, for a node inserted after a revert (a new key, never a reused one: VER-104) and for a pruned token revision remain planned; they depend on the FMT-209 incarnation id being regenerated by TXN-405 replacement (REST-210 and the query replace functions) and TXN-613/614 restore.
- Was open (CONV-101) while the rolling hash was blind to some reorders: what a node's hash covers
  and how a move and a rename maintain it are now specified by
  [TXN-909](#txn-909--what-a-nodes-hash-covers) and
  [TXN-910](#txn-910--hash-maintenance-of-moves-and-renames), and the hashed diff shortcut in
  [AbstractDiff.java](../bundles/sirix-core/src/main/java/io/sirix/diff/AbstractDiff.java) and
  [DiffFactory.java](../bundles/sirix-core/src/main/java/io/sirix/diff/DiffFactory.java) reports the
  differences of the full comparison once those requirements hold (TXN-909 clause 4). Equal hashes
  remain 64-bit non-cryptographic evidence of equal content, so a decision that needs proof of
  equality does not rest on them (TXN-311,
  [REST-308](REST-api.md#rest-308--change-sources-and-identical-results)).
- TXN-404: the reader fence is implemented for the readers of one process. A process that reads the files without the database lock and storage providers outside this repository are not covered.
- TXN-901–908: descendant-count maintenance is decided (maintainer interview of 2026-11-28). Implemented since descendant-count step 2: per-operation maintenance under the `descendantCounts` gate (TXN-901, TXN-902), recovery without reservation exhaustion (TXN-906) and the ordinary-transaction budgets (TXN-907 clauses 1 to 3 and the ordinary half of clause 5). Unimplemented: close-time computation that replaces the postorder pass and the JSON repair walk, lazy pinning of the active-path frontier defined by TXN-904, with left and right neighbours at the current insertion position whether pre-existing or imported, at flushes with bounded identity retirement (or the explicitly justified TXN-904 fallback), stamping at commit boundaries, the import budgets and the timed gate. The maintainer's review of 2026-11-28 settled the remaining choices: a pin reservation sized as (pre-existing insertion-point depth + import nesting limit + 2) × record-page frame outside the storage-epoch intent-log bound, zero re-reads within it and ordinary cache reads whenever needed on exhaustion, counted and reported without a fixed bound or import failure (TXN-904/907); frontier own-hash refresh with replacement of accumulated contributions across commit boundaries and writer reinstantiation under TXN-904's record lifetime (TXN-903/905); refusal on leaves as well as containers (JAPI-112); and path-summary counts under the same `descendantCounts` gate (FMT-501).
- TXN-405: the staged resource, the publish, the reopen cleanup and the incarnation-id draw are
  implemented; the crash conformance suite, token invalidation (TXN-311) and the stable-API manifest
  entry for the entry point remain. An IN_MEMORY resource cannot be replaced and is refused.
- The three commit outcomes and CommitOutcomeUnknownException, IN_MEMORY marker exclusion, current-head revert append,
  copying `$derived` and the hook model are decided, not open alternatives.

Planned models: CommitRecovery checks acknowledged survival, atomic candidate revisions,
no stale-offset cache reads and no discarded-revision resurrection. AsyncPipeline checks
exactly-once permit release, no worker use-after-free and callback-independent close.
Both models remain planned. The durability workflow covers the existing crash scenarios.

## Traceability

| Requirement | Existing or planned verification | Status |
|---|---|---|
| TXN-101 | [DatabaseOwnershipTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/DatabaseOwnershipTest.java) | partial |
| TXN-102 | [ResourceSessionTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/node/json/ResourceSessionTest.java); [AbstractResourceSessionWriteFailureCleanupTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/node/AbstractResourceSessionWriteFailureCleanupTest.java) **Planned:** WriterAdmissionConformance: same resource through two handles, independent resource progress, timeout and interruption on both admission paths. | partial |
| TXN-103 | [CrashRecoveryOrderingTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/CrashRecoveryOrderingTest.java):`recoveryTruncatesBeforeTheRecoveringTransactionReadsAnything` | partial |
| TXN-104 | [AsyncCommitTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/AsyncCommitTest.java); [AsyncAutoCommitTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/AsyncAutoCommitTest.java) **Planned:** AsyncAdmissionConformance: every storage/mode/timer combination, assert unchanged head and reusable permit on rejection. | partial |
| TXN-105 | See [requirement mapping](#txn-105--waiting-for-the-writer-permit). | partial |
| TXN-201 | [JsonConcurrentAccessTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/node/json/JsonConcurrentAccessTest.java):`testSnapshotIsolation`; [JsonConcurrentAccessTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/node/json/JsonConcurrentAccessTest.java):`testWriterModifiesReaderUnaffected`; [CrashRecoveryTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/CrashRecoveryTest.java):`concurrentReader_survivesWriterCrashAndRecovery` | partial |
| TXN-202 | [JsonConcurrentAccessTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/node/json/JsonConcurrentAccessTest.java):`testReadOnlyDuringWrite`; [JsonConcurrentAccessTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/node/json/JsonConcurrentAccessTest.java):`testReadBeforeCommit`; [JsonConcurrentAccessTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/node/json/JsonConcurrentAccessTest.java):`testReadAfterCommit`; [WriterReadsEveryRecordFormTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/node/WriterReadsEveryRecordFormTest.java) | partial |
| TXN-203 | [AsyncCommitTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/AsyncCommitTest.java):`asyncCommit_createsQueryableRevisions`; [AsyncCommitFrontierOrderingTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/node/AsyncCommitFrontierOrderingTest.java) **Planned:** PublicationBarrierConformance: pause before record durability, repeatedly open readers, cross the commit point, inject cleanup failure and verify exactly the old then new committed view. | designed |
| TXN-204 | [JsonRoundTripPropertyTest.java](../bundles/sirix-core/src/test/java/io/sirix/property/JsonRoundTripPropertyTest.java):`committingNewRevisionsNeverAltersEarlierRevisions`; [JsonModelBasedOracleTest.java](../bundles/sirix-core/src/test/java/io/sirix/property/JsonModelBasedOracleTest.java):`fixedSeedOperationSequenceMatchesOracle` | partial |
| TXN-205 | [FailedReaderOpenTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/node/FailedReaderOpenTest.java) | partial |
| TXN-206 | [LateReaderAfterRemovalTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/node/LateReaderAfterRemovalTest.java) | partial |
| TXN-301 | [CommitSafetyTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/node/CommitSafetyTest.java):`failedCommitKeepsTransactionUsableAndGuardsClose`; [MultipleCommitTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/node/xml/MultipleCommitTest.java) **Planned:** RevisionOutcomeAllocationConformance: empty commits, known pre-point failure plus rollback/retry, known durable cleanup failure and unknown outcome resolved both present and absent; assert revision numbers and no duplicate retry. | designed |
| TXN-302 | [PowerLossSimulationTest.java](../bundles/sirix-core/src/test/java/io/sirix/crash/PowerLossSimulationTest.java):`anyPowerLossInstantPreservesAcknowledgedCommits`; [CrashRecoveryInjectionTest.java](../bundles/sirix-core/src/test/java/io/sirix/crash/CrashRecoveryInjectionTest.java):`killedWriterNeverCorruptsAcknowledgedData` and [DerivedIndexCrashRecoveryTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/aggregate/DerivedIndexCrashRecoveryTest.java):`restartsAtDurableDerivedFrontier` **Planned:** CommitPointOutcomeConformance: inject before/at/after revision-record durability with independent crash storage; verify complete N after every success, no N for known pre-point failure, and both atomic recovery outcomes for uncertainty. Include synchronous/asynchronous and all persistent profiles. | designed |
| TXN-303 | [PowerLossSimulationTest.java](../bundles/sirix-core/src/test/java/io/sirix/crash/PowerLossSimulationTest.java):`anyPowerLossInstantPreservesAcknowledgedCommits` and [CrashRecoveryInjectionTest.java](../bundles/sirix-core/src/test/java/io/sirix/crash/CrashRecoveryInjectionTest.java):`killedWriterNeverCorruptsAcknowledgedData` | partial |
| TXN-304 | [PowerLossSimulationTest.java](../bundles/sirix-core/src/test/java/io/sirix/crash/PowerLossSimulationTest.java) | designed |
| TXN-305 | [CommitSafetyTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/node/CommitSafetyTest.java):`failedCommitKeepsTransactionUsableAndGuardsClose`; [AsyncFlushFailurePathTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/page/AsyncFlushFailurePathTest.java); [FailedPageWriteRetryTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/node/FailedPageWriteRetryTest.java) **Planned:** KnownPrePointFailureConformance: pre-hook, serialization and known-not-durable publication failures, retained edits, rollback then retry, and an uncertainty control that must instead stop resource writes. | designed |
| TXN-306 | [WriterCatalogueRecoveryTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/page/WriterCatalogueRecoveryTest.java); [IndexCatalogueUnchangedCommitTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/page/IndexCatalogueUnchangedCommitTest.java) | partial |
| TXN-307 | [PostDurableCleanupFailureTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/node/PostDurableCleanupFailureTest.java), including `postBeaconReportingFailurePreservesDurableSuccess` and `predecessorAcknowledgementFailureRejectsTheWaitingOperation`; [PostDurableStorageCleanupTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/page/PostDurableStorageCleanupTest.java); [NodeTransactionAbortLifecycleTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/node/NodeTransactionAbortLifecycleTest.java):`failedMarkerDeletionPreservesPublishedRevisionAndBlocksFalseCleanAdmission`, `pendingRootCleanupRetainsFirstFailure`; [FaultInjectingWriterTest.java](../bundles/sirix-core/src/test/java/io/sirix/io/fault/FaultInjectingWriterTest.java). **Planned:** Per-step storage cleanup and combined-failure conformance. | partial |
| TXN-308 | [AbstractNodeTrxImplTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/node/AbstractNodeTrxImplTest.java):`onlyARollbackLetsAWriterWorkAfterAFailedRemoval` and [XmlImportFailureRollbackTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/node/XmlImportFailureRollbackTest.java):`anImportThatFailsPartWayCommitsNothing` for the rollback-only sentence; no test mapped for the atomic-scope sentence. **Planned:** AtomicCommitGuardConformance: attempt sync/async commits inside nested scopes, inject post-publication failure, assert rejection then successful rollback recovery. | gap |
| TXN-309 | [CommitSafetyTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/node/CommitSafetyTest.java):`autoCommitDoesNotSplitJsonReplaceObjectRecordValue`; [CommitSafetyTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/node/CommitSafetyTest.java):`autoCommitDoesNotSplitXmlMoveSubtree` | partial |
| TXN-310 | [CommitTimestampPrecisionConformanceTest.java](../bundles/sirix-core/src/test/java/io/sirix/io/CommitTimestampPrecisionConformanceTest.java):`aTieAndABackwardsClockStepAreAdjustedToOneMicrosecondAfterThePredecessor`, `revertUsesTheLatestCommittedTimestamp` (JSON/XML, both persistent backends, warm and cold), `wallClockCommitsStrictlyIncreaseAndKeepMicrosecondPrecision`, `retryUsesItsTimestampAfterSyncOrAsyncPhaseOneFailure`, `retryAfterAutomaticAsyncPhaseOneFailureUsesExplicitTimestamp`; [CommitTimestampLateFailureTest.java](../bundles/sirix-core/src/test/java/io/sirix/io/CommitTimestampLateFailureTest.java) (post-root final-flush failures, warm index, history and lookup before cold reopen, both persistent backends and synchronous/asynchronous phase one); [RevisionIndexIntegrationTest.java](../bundles/sirix-core/src/test/java/io/sirix/io/RevisionIndexIntegrationTest.java); [AsyncCommitTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/AsyncCommitTest.java) **Planned:** StrictCommitTimestampConformance: controlled repeating/regressing live clocks and max(previous+1us,clock) oracle; import equal/decreasing/increasing source sequences with conditional adjustment oracle; original metadata queryability, preserved order, first and unchanged timestamps, live commit after import, sync/async and JSON/XML reopen/recovery without wall-clock timing assertions. | designed |
| TXN-311 | [JsonConditionalWriteConformanceTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/node/json/JsonConditionalWriteConformanceTest.java); [XmlConditionalWriteConformanceTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/node/xml/XmlConditionalWriteConformanceTest.java); [ConditionalWritePropertyTest.java](../bundles/sirix-core/src/test/java/io/sirix/property/ConditionalWritePropertyTest.java); [ConditionalWritePreconditionBudgetTest.java](../bundles/sirix-core/src/test/java/io/sirix/budget/ConditionalWritePreconditionBudgetTest.java) **Planned:** ConditionalWritePreconditionConformance remainder, see the requirement. | partial |
| TXN-313 | [HOTUnchangedPageCommitTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/hot/HOTUnchangedPageCommitTest.java); [HOTCarryForwardAllocationBudgetTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/hot/page/HOTCarryForwardAllocationBudgetTest.java); [HOTAscendingSearchPropertyTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/hot/page/HOTAscendingSearchPropertyTest.java); [HOTUnchangedPageEdgeCaseTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/hot/HOTUnchangedPageEdgeCaseTest.java); [HOTUnchangedPagePropertyTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/hot/HOTUnchangedPagePropertyTest.java); [HOTStoredLeafReuseTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/hot/HOTStoredLeafReuseTest.java); [HOTStoredNodeSpliceTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/hot/HOTStoredNodeSpliceTest.java); [HOTLeafPostingUnionTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/hot/page/HOTLeafPostingUnionTest.java); [HOTTraversalResolutionTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/hot/HOTTraversalResolutionTest.java); [HOTLeafUnchangedImageTest.java](../bundles/sirix-core/src/test/java/io/sirix/page/HOTLeafUnchangedImageTest.java); [HOTLeafUnchangedImageWithoutAssertionsTest.java](../bundles/sirix-core/src/test/java/io/sirix/page/HOTLeafUnchangedImageWithoutAssertionsTest.java); [HOTLeafValueEqualsTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/hot/page/HOTLeafValueEqualsTest.java); [HOTStoredRouteWorkTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/hot/HOTStoredRouteWorkTest.java); [HOTLeafKnownPositionTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/hot/page/HOTLeafKnownPositionTest.java) | partial |
| TXN-315 | See [TXN-315 verification](#txn-315--a-load-that-fails-commits-no-part). | partial |
| TXN-401 | [RollbackStateTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/node/json/RollbackStateTest.java); [AsyncFlushFailurePathTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/page/AsyncFlushFailurePathTest.java) **Planned:** RollbackMatrixConformance: JSON/XML, all versioning types, sync/async failure, compare serialization, indexes and diff after retry. | partial |
| TXN-402 | See [requirement mapping](#txn-402--rollback-failure). | designed |
| TXN-403 | [XmlRevertTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/node/xml/XmlRevertTest.java); [JsonIdentityHistoryTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/node/json/JsonIdentityHistoryTest.java); [RevertHandlerTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/RevertHandlerTest.kt):`optionalHeadAndMessageAndRevertToHeadAppendARevision`; [RevertHandlerTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/RevertHandlerTest.kt):`prunedTargetFailsWithoutAppendingOrReplacingTheTarget` **Planned:** RevertParityConformance: Java/REST/MCP, JSON/XML, current head/old head/pruned target, unchanged history after cold reopen. | partial |
| TXN-404 | [ReissuedRevisionCacheTest.java](../bundles/sirix-core/src/test/java/io/sirix/cache/ReissuedRevisionCacheTest.java); [ExplicitRollbackCrashSimulationTest.java](../bundles/sirix-core/src/test/java/io/sirix/crash/ExplicitRollbackCrashSimulationTest.java); [NodeStorageEngineWriterTruncateToRevisionIntegrationTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/page/NodeStorageEngineWriterTruncateToRevisionIntegrationTest.java); [RAMStorageTruncateToTest.java](../bundles/sirix-core/src/test/java/io/sirix/io/ram/RAMStorageTruncateToTest.java); [SparseRevisionHistoryTest.java](../bundles/sirix-core/src/test/java/io/sirix/io/SparseRevisionHistoryTest.java); [JsonDiffSidecarIdentityTest.java](../bundles/sirix-core/src/test/java/io/sirix/diff/JsonDiffSidecarIdentityTest.java); [TruncateReaderFenceConformanceTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/node/TruncateReaderFenceConformanceTest.java); [TruncateReaderFencePropertyTest.java](../bundles/sirix-core/src/test/java/io/sirix/property/TruncateReaderFencePropertyTest.java); [ReaderOpenWorkBudgetTest.java](../bundles/sirix-core/src/test/java/io/sirix/budget/ReaderOpenWorkBudgetTest.java) | partial |
| TXN-405 | See [requirement mapping](#txn-405--atomic-resource-replacement). | partial |
| TXN-406 | See [requirement mapping](#txn-406--a-history-copy-carries-the-last-revert-revision). | proposed |
| TXN-407 | [ResourceCreationTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/ResourceCreationTest.java); [FailedStoreTest.java](../bundles/sirix-query/src/test/java/io/sirix/query/FailedStoreTest.java) | partial |
| TXN-501 | [CommitSafetyTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/node/CommitSafetyTest.java):`failedCommitKeepsTransactionUsableAndGuardsClose` | partial |
| TXN-502 | See [requirement mapping](#txn-502--close-preserves-the-classified-async-outcome). | designed |
| TXN-503 | See [requirement mapping](#txn-503--independent-cleanup). | partial |
| TXN-504 | See [requirement mapping](#txn-504--worker-ownership-fence). | partial |
| TXN-505 | See [requirement mapping](#txn-505--session-abort). | designed |
| TXN-506 | See [requirement mapping](#txn-506--a-close-waits-for-the-change-in-progress). | partial |
| TXN-601 | See [requirement mapping](#txn-601--marker-identity). | partial |
| TXN-602 | [PowerLossSimulationTest.java](../bundles/sirix-core/src/test/java/io/sirix/crash/PowerLossSimulationTest.java); [CrashRecoveryTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/CrashRecoveryTest.java):`tornWriteWithoutMarker_lastCommittedRevisionStillReadable`; [DirectoryEntryDurabilityTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/DirectoryEntryDurabilityTest.java):`lostRecoveryMarkerLeavesCommittedStateAndWriterAdmissionIntact` **Planned:** MarkerLossCrashConformance: stale-forward SECONDARY then second crash. | designed |
| TXN-603 | See [requirement mapping](#txn-603--marker-removal). | partial |
| TXN-604 | See [requirement mapping](#txn-604--recover-from-durable-disk-frontier). | designed |
| TXN-605 | [AsyncCommitTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/AsyncCommitTest.java); [AsyncCommitFrontierOrderingTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/node/AsyncCommitFrontierOrderingTest.java) | partial |
| TXN-606 | See [requirement mapping](#txn-606--failed-recovery-refuses-admission). | designed |
| TXN-607 | See [requirement mapping](#txn-607--in-memory-resources-never-write-markers). | partial |
| TXN-608 | See [requirement mapping](#txn-608--marker-creation-failure-obligation). | partial |
| TXN-609 | [CrashRecoveryTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/CrashRecoveryTest.java):`concurrentReader_survivesWriterCrashAndRecovery` **Planned:** ReadAdmissionRecoveryConformance: marker plus unreachable tail; assert unchanged tail size and marker on reads, then repaired state on writer admission. | partial |
| TXN-610 | [CrashRecoveryTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/CrashRecoveryTest.java):`tornWriteWithoutMarker_lastCommittedRevisionStillReadable`; [PreallocatedCommitTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/PreallocatedCommitTest.java); [RevisionRecordDurabilityFrontierTest.java](../bundles/sirix-core/src/test/java/io/sirix/io/RevisionRecordDurabilityFrontierTest.java) | partial |
| TXN-611 | [InterruptedFirstCommitRecoveryTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/InterruptedFirstCommitRecoveryTest.java); [InterruptedFirstCommitRecoveryStoreFeaturesTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/InterruptedFirstCommitRecoveryStoreFeaturesTest.java) | partial |
| TXN-612 | [DerivedIndexCrashRecoveryTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/aggregate/DerivedIndexCrashRecoveryTest.java):`restartsAtDurableDerivedFrontier`; [DerivedRevisionMappingTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/aggregate/DerivedRevisionMappingTest.java) | partial |
| TXN-613 | See [TXN-613 verification and gaps](#txn-613--backups-include-derived-resources) above. | partial |
| TXN-614 | [BackupStartSnapshotConformanceTest.java](../bundles/sirix-core/src/test/java/io/sirix/backup/BackupStartSnapshotConformanceTest.java); [BackupStartSnapshotPropertyTest.java](../bundles/sirix-core/src/test/java/io/sirix/backup/BackupStartSnapshotPropertyTest.java); [BackupRestoreTest.java](../bundles/sirix-core/src/test/java/io/sirix/backup/BackupRestoreTest.java) | partial |
| TXN-615 | [RAMStorageCommittedRevisionTest.java](../bundles/sirix-core/src/test/java/io/sirix/io/ram/RAMStorageCommittedRevisionTest.java) (AC1); [LocalDatabaseInMemoryLifetimeTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/LocalDatabaseInMemoryLifetimeTest.java) (AC2-AC5, AC8, AC9, AC11); [DatabasesInMemoryLifetimeTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/DatabasesInMemoryLifetimeTest.java) (AC6, AC7, AC12, AC15); [InMemoryLifetimeForkedJvmTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/InMemoryLifetimeForkedJvmTest.java) (AC10, AC13); [BackupManagerInMemoryResourcesTest.java](../bundles/sirix-core/src/test/java/io/sirix/backup/BackupManagerInMemoryResourcesTest.java) (AC14) **Planned:** AC4 token bullet; FMT-209/TXN-311/JAPI-111 no longer block it. | partial |
| TXN-616 | [DirectoryEntryDurabilityTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/DirectoryEntryDurabilityTest.java); [DurableFilesTest.java](../bundles/sirix-core/src/test/java/io/sirix/io/DurableFilesTest.java); [PosixDirectoryBarriersTest.java](../bundles/sirix-core/src/test/java/io/sirix/io/PosixDirectoryBarriersTest.java); [WindowsDirectoryBarriersTest.java](../bundles/sirix-core/src/test/java/io/sirix/io/WindowsDirectoryBarriersTest.java) | partial |
| TXN-617 | [DatabaseCreationFailureTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/DatabaseCreationFailureTest.java); [StoreCreationFailureTest.java](../bundles/sirix-query/src/test/java/io/sirix/query/StoreCreationFailureTest.java) | partial |
| TXN-618 | [DerivedMaintainerCloseTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/aggregate/DerivedMaintainerCloseTest.java) | partial |
| TXN-619 | [BackwardReferenceFileWalkTest.java](../bundles/sirix-core/src/test/java/io/sirix/format/BackwardReferenceFileWalkTest.java) | partial |
| TXN-620 | See [requirement mapping](#txn-620--derived-maintenance-yields-to-commits-in-progress). | partial |
| TXN-701 | [AsyncAutoCommitTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/AsyncAutoCommitTest.java); [AsyncFlushColdReopenVersioningTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/page/AsyncFlushColdReopenVersioningTest.java); [WriteCursorOnFullPageTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/node/WriteCursorOnFullPageTest.java) | partial |
| TXN-702 | See [requirement mapping](#txn-702--abandoned-prewrites). | partial |
| TXN-703 | See [requirement mapping](#txn-703--depth-one-async-commit-pipeline). | partial |
| TXN-704 | [UnknownCommitOutcomeConformanceTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/node/UnknownCommitOutcomeConformanceTest.java): the pipelined asynchronous commit with every barrier failed in turn (mutate, commit, rollback, revert and a second session are refused with the first cause, no barrier follows, the reopen resolves the outcome), `closeIsTheFirstToLearnOfAFailedPipelinedCommit`, `aNeighbouringResourceKeepsCommitting`; [AsyncFlushFailurePathTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/page/AsyncFlushFailurePathTest.java) **Planned:** a cleanup failure that follows the uncertain force, and the time- and node-count-triggered schedules together. | partial |
| TXN-705 | See [requirement mapping](#txn-705--unknown-durability-outcome-and-no-fsync-retry). | partial |
| TXN-706 | See [requirement mapping](#txn-706--a-failing-disk-costs-no-committed-revision). | partial |
| TXN-707 | See [requirement mapping](#txn-707--a-commit-in-the-background-ends-in-bounded-time). | partial |
| TXN-708 | See [requirement mapping](#txn-708--a-background-flush-depends-on-no-serializer-thread). | partial |
| TXN-709 | [ImportMemoryBoundTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/node/ImportMemoryBoundTest.java) | partial |
| TXN-710 | See [requirement mapping](#txn-710--a-removal-needs-bounded-memory). | partial |
| TXN-711 | See [requirement mapping](#txn-711--creating-an-index-needs-bounded-memory). | partial |
| TXN-801 | See [requirement mapping](#txn-801--pre-commit-hooks). | partial |
| TXN-802 | See [requirement mapping](#txn-802--post-commit-dispatcher-and-view). | partial |
| TXN-803 | See [requirement mapping](#txn-803--bounded-listener-shutdown). | partial |
| TXN-804 | See [requirement mapping](#txn-804--close-from-every-callback-context). | partial |
| TXN-805 | See [requirement mapping](#txn-805--revision-token-replay-and-bounded-queue). | partial |
| TXN-806 | See [requirement mapping](#txn-806--listener-failure-and-callback-view-ownership). | partial |
| TXN-901 | See [TXN-901 verification](#txn-901--descendant-count-definition-and-exactness). | partial |
| TXN-902 | See [TXN-902 verification](#txn-902--per-operation-maintenance-in-ordinary-transactions). | partial |
| TXN-903 | See [TXN-903 verification](#txn-903--close-time-computation-during-streaming-imports). | proposed |
| TXN-904 | See [TXN-904 verification](#txn-904--import-pin-reservation-and-exhaustion). | proposed |
| TXN-905 | See [TXN-905 verification](#txn-905--commit-boundaries-inside-an-import). | proposed |
| TXN-906 | See [TXN-906 verification](#txn-906--rollback-crash-and-revert-carry-counts-with-their-records). | partial |
| TXN-907 | See [TXN-907 verification](#txn-907--count-maintenance-work-and-allocation-budgets). | partial |
| TXN-908 | See [TXN-908 verification](#txn-908--write-path-timed-acceptance). | proposed |
| TXN-909 | See [TXN-909 verification](#txn-909--what-a-nodes-hash-covers). | partial |
| TXN-910 | See [TXN-910 verification](#txn-910--hash-maintenance-of-moves-and-renames). | partial |
| TXN-911 | See [TXN-911 verification](#txn-911--path-summary-consistency-after-every-write). | partial |
| TXN-912 | See [TXN-912 verification](#txn-912--a-write-takes-effect-or-is-refused). | partial |
| TXN-913 | See [TXN-913 verification](#txn-913--restricted-index-membership-follows-a-retained-path-class). | partial |
| TXN-914 | See [TXN-914 verification](#txn-914--json-array-projection-membership-and-maintenance). | partial |
| TXN-915 | See [TXN-915 verification](#txn-915--who-sets-the-flag-of-a-repeated-name). | partial |
| TXN-916 | See [TXN-916](#txn-916--rows-and-cells-of-an-xml-projection) for tests and open cases. | partial |
| TXN-921 | See [TXN-921 verification](#txn-921--a-value-is-stored-exactly-or-the-call-fails). | partial |
| TXN-924 | See [TXN-924 verification](#txn-924--what-the-cursor-of-a-writer-reads). | partial |
