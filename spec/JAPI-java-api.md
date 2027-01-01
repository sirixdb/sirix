# JAPI — Embedded Java API

Spec target: **1.0.0**. Chapter status: **Draft for adoption before the approximately
9 December 2026 freeze**. Code baseline: `13f65148b117b9c8e1858a7f1510d2f65501bad9` (17 November 2026).
[Conventions](CONV-conventions.md) define requirement status, evidence and conformance.
Existing test links are evidence inventories, not assertions that tests passed in this task.

## Scope

P0 API stability manifest, typed entry points, ownership, threading, errors, hooks and required JSON replacement identity. Query function signatures and a full node-model chapter remain separate work.

## Requirements

### JAPI-101 — Small stable Java core

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [Databases.java](../bundles/sirix-core/src/main/java/io/sirix/access/Databases.java); [Database.java](../bundles/sirix-core/src/main/java/io/sirix/api/Database.java); [ResourceSession.java](../bundles/sirix-core/src/main/java/io/sirix/api/ResourceSession.java); [NodeTrx.java](../bundles/sirix-core/src/main/java/io/sirix/api/NodeTrx.java); [SirixQueryContext.java](../bundles/sirix-query/src/main/java/io/sirix/query/SirixQueryContext.java); [SirixCompileChain.java](../bundles/sirix-query/src/main/java/io/sirix/query/SirixCompileChain.java); [DiffFactory.java](../bundles/sirix-core/src/main/java/io/sirix/diff/DiffFactory.java)
- **Verified by:** [CommittedManifestTest.java](../tools/api-manifest/src/test/java/io/sirix/apimanifest/CommittedManifestTest.java) (the inventory is the one the code gives). **Planned:** JavaApiCompatibilityConformance: compile a consumer covering every core category against the frozen jar, run against candidate jar.
- **Evidence class:** code+test for the inventory (local execution); decided target has unverified implementation gaps
- **Gap/note:** Maintainer decision 17 November 2026 fixes the small stable core and three-tier boundary. The [manifest](JAPI-stable-api-manifest.md) is generated from the compiled classes (JAPI-119), so inherited members and exposed types are in it. Members and exposed types that no one had classified carry a [proposed tier](JAPI-stable-api-manifest.md#proposed-tiers-japi-109) that the maintainer has not confirmed. No external client is compiled or run against it, and no runtime compatibility certification is claimed.

The 1.0 stable Java API MUST be a small user-facing core covering database/resource opening, read/write transactions, revisions and time travel, diff, history, query entry points and configuration builders. Its explicit manifest MUST classify type identities and individual public/protected signatures, including inherited signatures and exposed support types; public visibility or package membership alone MUST NOT grant stable status. Stable signature or behavioral incompatibilities after freeze MUST follow CONV-105. Low-level members exposed through a stable interface MUST retain their explicit internal classification.

### JAPI-102 — JSON and XML entry points

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [Databases.java](../bundles/sirix-core/src/main/java/io/sirix/access/Databases.java); [Database.java](../bundles/sirix-core/src/main/java/io/sirix/api/Database.java):`beginResourceSession`; [JsonResourceSession.java](../bundles/sirix-core/src/main/java/io/sirix/api/json/JsonResourceSession.java); [XmlResourceSession.java](../bundles/sirix-core/src/main/java/io/sirix/api/xml/XmlResourceSession.java)
- **Verified by:** [JsonDatabaseLifecycleTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/node/json/JsonDatabaseLifecycleTest.java); [DatabaseConfigurationTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/conf/DatabaseConfigurationTest.java) **Planned:** JavaEntryPointConformance: create/open/reopen both types, wrong type, missing database/resource and valid configuration round trip.
- **Evidence class:** code+test (source inspection)
- **Gap/note:** Source/test inspection only; the stable manifest is a review baseline, not a published compatibility certification.

Databases.createJsonDatabase/openJsonDatabase and createXmlDatabase/openXmlDatabase MUST provide the corresponding typed resource sessions and transactions. Opening a resource MUST respect its persisted database type/configuration and MUST NOT reinterpret JSON as XML or vice versa.

### JAPI-103 — Handle ownership

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [DatabaseHandle.java](../bundles/sirix-core/src/main/java/io/sirix/access/DatabaseHandle.java):`close`; [AbstractResourceSession.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/node/AbstractResourceSession.java):`close`; [AbstractNodeTrxImpl.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/node/AbstractNodeTrxImpl.java):`close`
- **Verified by:** [FormatRepairBoundaryTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/FormatRepairBoundaryTest.java):`failedDerivedOpenReleasesOwnershipAndRepeatsRefusal`; [DatabaseOwnershipTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/DatabaseOwnershipTest.java); [JsonDatabaseLifecycleTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/node/json/JsonDatabaseLifecycleTest.java); [SessionCloseDuringReadTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/node/SessionCloseDuringReadTest.java):`aSessionClosedDuringAReadHoldsNoPage` **Planned:** JavaOwnershipConformance: two handles/two sessions, close in either order, use-after-close, dirty close, failed cleanup/retry and callbacks.
- **Evidence class:** code+test (source inspection)
- **Gap/note:** Failure-resistant teardown and hook guards now have source-mapped regressions in TXN-502 through TXN-504 and TXN-801 through TXN-804. The unknown durability outcome is TXN-705.

Closing a database handle MUST release that handle’s ownership without invalidating another live handle’s independent ownership. Resource sessions and transactions MUST follow TXN teardown and worker-fence requirements; after successful close, operations requiring live state MUST fail clearly. A read of a transaction that runs while another thread closes its session MAY succeed or fail, and its answer MUST NOT be used; a change is finished first or refused whole ([TXN-506](TXN-transactions-durability.md#txn-506--a-close-waits-for-the-change-in-progress)); the close MUST still give back all that the transaction held. Try-with-resources MUST NOT imply commit of dirty data. A resource open that fails before returning a session MUST release ownership acquired by that attempt, preserve existing ownership, and repeat any outstanding compatibility checks on a retry.

Global database shutdown MUST remain explicit through `Databases.shutdown()` or manager close;
loading the library MUST NOT register automatic process-exit database teardown. Applications own
the ordering of final commits and database shutdown.

### JAPI-104 — Transaction threading boundary

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [NodeTrx.java](../bundles/sirix-core/src/main/java/io/sirix/api/NodeTrx.java):`runLocked`; [AbstractNodeTrxImpl.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/node/AbstractNodeTrxImpl.java):`runLocked`
- **Verified by:** [JsonConcurrentAccessTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/node/json/JsonConcurrentAccessTest.java); [AutoCommitRevisionReadStressTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/node/AutoCommitRevisionReadStressTest.java); [SessionCloseDuringReadTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/node/SessionCloseDuringReadTest.java) **Planned:** TransactionThreadingConformance: independent snapshots concurrent with writer, timer races with writer-visible index serving under runLocked.
- **Evidence class:** code+test (source inspection)
- **Gap/note:** The source NodeTrx threading contract is explicit; exhaustive Java API thread-affinity annotations are not present. A timed commit restores the cursor position it found when it began, so a move that its owner makes outside `runLocked` meanwhile is undone or fails; nothing detects that ([open point](../docs/JOINED_REPAIRS.md#open)).

Callers MUST confine mutable node-cursor operations to one thread unless an API explicitly coordinates them. Timed auto-commit coordination MUST use the transaction lock, including writer-visible reads that flush pending maintenance. Every write transaction has this lock, and a close takes it too. It orders changes, commits and the close and MUST NOT be advertised as general concurrent cursor safety. A thread that holds it, inside `runLocked` or an open XML atomic operation, MUST NOT close the transaction or its session; the close fails with `IllegalStateException`. Independent readers MAY execute on separate transactions. A database handle and a resource session MAY be shared by several threads, each using its own transactions; sharing them MUST NOT change what each transaction sees. Closing one session MUST NOT change what a transaction of another session sees.

### JAPI-105 — Cursor movement failure

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [NodeCursor.java](../bundles/sirix-core/src/main/java/io/sirix/api/NodeCursor.java):`moveTo`; [AbstractNodeReadOnlyTrx.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/node/AbstractNodeReadOnlyTrx.java):`moveTo`; [AbstractNodeReadOnlyTrx.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/node/AbstractNodeReadOnlyTrx.java):`moveToItemList`; [AbstractNodeReadOnlyTrx.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/node/AbstractNodeReadOnlyTrx.java):`moveToLegacy`
- **Verified by:** [JsonNodeTrxMoveTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/node/json/JsonNodeTrxMoveTest.java), [NamedUnreadablePageTest.java](../bundles/sirix-core/src/test/java/io/sirix/damage/NamedUnreadablePageTest.java) (unreadable pages); [CursorPageGuardTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/node/CursorPageGuardTest.java); [CursorMoveModelPropertyTest.java](../bundles/sirix-core/src/test/java/io/sirix/property/CursorMoveModelPropertyTest.java) **Planned:** CursorMovementConformance: JSON/XML absent/deleted/negative keys from root and non-root, retained historical keys, assert position unchanged.
- **Evidence class:** code+test (source inspection)
- **Gap/note:** Source/test inspection only; the stable manifest is a review baseline, not a published compatibility certification.

moveTo(key) MUST return false for an absent node and preserve the prior cursor position; successful movement MUST select exactly that node key. A node on an unreadable page is not absent: the movement MUST fail as [FMT-248](FMT-disk-format.md#fmt-248--a-page-that-cannot-be-read) requires and MUST preserve the prior position as well. Accessors MUST observe the selected revision’s node. Callers MUST check failed movement before mutation or serialization rather than accidentally using the document root.

### JAPI-106 — Errors preserve outcome distinctions

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [SirixUsageException.java](../bundles/sirix-core/src/main/java/io/sirix/exception/SirixUsageException.java); [SirixIOException.java](../bundles/sirix-core/src/main/java/io/sirix/exception/SirixIOException.java); [SirixRevisionPrunedException.java](../bundles/sirix-core/src/main/java/io/sirix/exception/SirixRevisionPrunedException.java); [SirixRevisionInUseException.java](../bundles/sirix-core/src/main/java/io/sirix/exception/SirixRevisionInUseException.java); [UnsupportedStoreFeatureException.java](../bundles/sirix-core/src/main/java/io/sirix/exception/UnsupportedStoreFeatureException.java); [AbstractNodeTrxImpl.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/node/AbstractNodeTrxImpl.java):`commitInternal`; [CommitOutcomeUnknownException.java](../bundles/sirix-core/src/main/java/io/sirix/exception/CommitOutcomeUnknownException.java); [CommitOutcome.java](../bundles/sirix-core/src/main/java/io/sirix/api/CommitOutcome.java); [ResourceSession.java](../bundles/sirix-core/src/main/java/io/sirix/api/ResourceSession.java):`resolveCommitOutcome`
- **Verified by:** [SparseRevisionHistoryTest.java](../bundles/sirix-core/src/test/java/io/sirix/io/SparseRevisionHistoryTest.java); [StoreFeaturesTest.java](../bundles/sirix-core/src/test/java/io/sirix/page/StoreFeaturesTest.java); [CommitSafetyTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/node/CommitSafetyTest.java); [UnknownCommitOutcomeConformanceTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/node/UnknownCommitOutcomeConformanceTest.java) (CommitOutcomeUnknownException for uncertain I/O, preserved cause, fenced writer state and the resolved result after reopen) **Planned:** the normal revision-N receipt after each cleanup fault; ensure legacy durable-failure classification is absent.
- **Evidence class:** code+test (local execution of the mapped classes for the unknown outcome; source inspection otherwise)
- **Gap/note:** The unknown outcome has its API: `CommitOutcomeUnknownException` (database, resource, revision, commit timestamp, cause, `isRefusal` for an operation refused because of another transaction's commit, and `findIn` for wrapped failures), the three-valued `CommitOutcome` and `ResourceSession.resolveCommitOutcome`; [TXN-705](TXN-transactions-durability.md#txn-705--unknown-durability-outcome-and-no-fsync-retry) states their behaviour and the [manifest](JAPI-stable-api-manifest.md) their signatures. Still open: NodeTrx.commit returns the transaction object instead of a revision-N receipt. Known durable cleanup failures follow [TXN-307](TXN-transactions-durability.md#txn-307--known-durable-commit-survives-cleanup-failure).

Java APIs MUST distinguish ordinary known pre-commit-point failures, successful committed revision N and unknown durability outcomes. Known post-durable cleanup failures MUST return N normally, log the failure, flag repair and close the writer under TXN-307; they MUST NOT throw a distinct durable-failure exception. Uncertain durability MUST throw CommitOutcomeUnknownException, preserve its I/O cause, stop resource writes without fsync retry, and expose the recovered N-present/N-absent result after reopen. Other APIs MUST distinguish invalid arguments, lifecycle errors, unsupported features, corrupt I/O, pruned revisions and revisions that open readers keep from being truncated (`SirixRevisionInUseException`, TXN-404). Reentrant hook lifecycle calls MUST use IllegalStateException.

### JAPI-107 — Explicit transaction controls

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [NodeTrx.java](../bundles/sirix-core/src/main/java/io/sirix/api/NodeTrx.java); [ResourceSession.java](../bundles/sirix-core/src/main/java/io/sirix/api/ResourceSession.java):`getMostRecentRevisionNumber`; [AbstractNodeTrxImpl.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/node/AbstractNodeTrxImpl.java):`revertTo`
- **Verified by:** [MultipleCommitTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/node/xml/MultipleCommitTest.java); [XmlRevertTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/node/xml/XmlRevertTest.java); [NodeStorageEngineWriterTruncateToRevisionIntegrationTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/page/NodeStorageEngineWriterTruncateToRevisionIntegrationTest.java) **Planned:** JavaTransactionStateConformance: compare writer/session/read-only revision numbers before/after all control operations.
- **Evidence class:** code+test (source inspection)
- **Gap/note:** Source/test inspection only; the stable manifest is a review baseline, not a published compatibility certification.

commit, rollback, revertTo and truncateTo MUST have the distinct semantics in TXN/VER. Empty commit MUST advance history; revertTo alone MUST NOT publish it. The API MUST expose the pending writer revision separately from the latest committed session revision without conflating them.

### JAPI-108 — Resource-local transaction scope

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [LocalDatabase.java](../bundles/sirix-core/src/main/java/io/sirix/access/LocalDatabase.java):`beginTransaction`; [Database.java](../bundles/sirix-core/src/main/java/io/sirix/api/Database.java):`beginTransaction`; [TransactionImpl.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/TransactionImpl.java); [TransactionManagerImpl.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/TransactionManagerImpl.java); [TransactionCommitException.java](../bundles/sirix-core/src/main/java/io/sirix/exception/TransactionCommitException.java)
- **Verified by:** [TransactionImplTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/TransactionImplTest.java); [TransactionFailureConformanceTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/TransactionFailureConformanceTest.java); [PostDurableCleanupFailureTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/node/PostDurableCleanupFailureTest.java); [TransactionCompensationPropertyTest.java](../bundles/sirix-core/src/test/java/io/sirix/property/TransactionCompensationPropertyTest.java) **Planned:** MultiResourceBoundaryConformance: invoke beginTransaction and assert explicit unsupported failure with unchanged resource heads.
- **Evidence class:** code+test (source inspection)
- **Gap/note:** LocalDatabase currently throws UnsupportedOperationException. The manifest classifies beginTransaction and Transaction/TransactionManager as internal; public presence does not add a stable multi-resource guarantee.

The 1.0 embedded baseline MUST NOT advertise implemented multi-resource atomic transactions through Database.beginTransaction. The current unsupported entry point MUST fail explicitly; resource-local beginNodeTrx retains the TXN guarantees. The internal Transaction/TransactionManager declarations MUST NOT imply a stable or implemented cross-resource coordinator.

For the internal sequential coordinator with independent, synchronous, reusable writers,
`Transaction.commit()` MUST return the same transaction only when every participant commits.
On a participant commit failure it MUST throw an unchecked `TransactionCommitException`
(a `SirixException`) with the zero-based failed participant index in enlistment order, the
outcome, and the original commit exception as its cause. The exception requires a non-negative
index, a non-null outcome and a non-null cause. A fatal `Error` MUST propagate
unwrapped, carrying that `TransactionCommitException` as a suppressed exception so the index and
the outcome reach the caller; no throwable may be suppressed onto itself.

For a proven pre-publication failure, the coordinator MUST roll back the failed and
unattempted writers in enlistment order, then truncate successful participants in reverse
order to their respective pre-commit heads. It MUST continue independent safe cleanup after
individual cleanup failures, retaining secondary failures as suppressed exceptions with
participant index and operation details. The outcome MUST distinguish:

- `COMPENSATED`: the failure preceded publication and every required cleanup succeeded.
- `INCOMPLETE`: the failure preceded publication and cleanup failed, without proof of a split.
- `MIXED`: there is positive evidence that at least one participant's commit survives and
  at least one did not commit or was compensated.
- `UNKNOWN`: the failed participant's commit might have become durable. This takes precedence
  over the other outcomes, even if independent cleanup succeeds or fails. The coordinator MUST
  use explicit knowledge of the publication phase, never exception-message matching or a
  successful rollback as evidence of non-publication. It MUST leave the uncertain participant
  to resource recovery, avoiding cleanup that could retry the write or discard recovery evidence.
  The other independent participants still receive safe cleanup.

A normal participant return includes known durable success with cleanup trouble under TXN-307.
Ordinary truncation errors do not establish that the earlier revision survived, as truncation
can throw after it changes the durable head. Compensation cannot retract earlier observations
or notifications. This is local cleanup, with no distributed crash guarantee. The resource
recovery API remains governed by JAPI-106 and TXN-705.

`Transaction.rollback()` MUST attempt the rollback of every participant once, in enlistment
order, and continue after a participant whose rollback fails. It MUST return the same transaction
only when every participant rolled back. Otherwise it MUST throw an unchecked `SirixException`
whose message names the zero-based index of the first failed participant and the operation, and
whose cause is that participant's original exception; every later failure MUST be retained as a
suppressed exception with its participant index and operation details. A fatal `Error` MUST
propagate unwrapped, carrying the report of the first failed participant as a suppressed
exception; no throwable may be suppressed onto itself. A participant that is already closed, or
terminal under TXN-307, fails its own rollback and MUST NOT keep its siblings from being rolled
back. The pending changes of a participant whose rollback failed remain with its resource owner.
`Transaction.close()` MUST behave as `rollback()`.

Once a rollback attempt starts, the facade MUST clear its participants and deregister, whether or
not a participant fails. An aborted facade MUST NOT commit afterwards: neither a repeated `close()`
nor `TransactionManager.close()`, including a retried one, may commit any of its participants or
fail because of them, and no revision is published for them, not even the empty revision that an
idle writer would publish under JAPI-107. Only a callback lifecycle refusal, which precedes the
first participant rollback, leaves the facade pending. A closed participant takes part in no
callback, so neither `rollback()` nor `commit()` may report its closed state as such a refusal;
the operation that follows the callback check reports it instead.

Callback lifecycle refusal MUST precede mutation and leave the facade pending, as MUST every
refusal before the first participant commit is attempted, including reading the pre-commit heads:
no participant is committed, no writer's state changes, and the facade keeps both its participants
and its manager registration. A closed participant is reported where its pre-commit head is read,
which is such a refusal. Once a commit attempt starts, the
facade MUST clear its participants and deregister in terminal cleanup, including after
compensation failure or a fatal error. Subsequent close or manager shutdown MUST
NOT replay the attempt. `TransactionManager.close()` MUST preserve commit-on-close, snapshot
its pending transactions, attempt each once, and throw the first failure with later failures
suppressed. A failed manager close does not undo successful independent transactions, and a
retry MUST NOT replay completed attempts.

### JAPI-109 — Stable, expert and internal tiers

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [NodeCursor.java](../bundles/sirix-core/src/main/java/io/sirix/api/NodeCursor.java); [StorageEngineReader.java](../bundles/sirix-core/src/main/java/io/sirix/api/StorageEngineReader.java); [StorageEngineWriter.java](../bundles/sirix-core/src/main/java/io/sirix/api/StorageEngineWriter.java); [IndexController.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/node/IndexController.java); [PreCommitHook.java](../bundles/sirix-core/src/main/java/io/sirix/api/PreCommitHook.java); [PostCommitHook.java](../bundles/sirix-core/src/main/java/io/sirix/api/PostCommitHook.java)
- **Verified by:** [TiersTest.java](../tools/api-manifest/src/test/java/io/sirix/apimanifest/TiersTest.java) (a member may be weaker than its type and never stronger; a line for something that does not exist is refused); [ManifestTest.java](../tools/api-manifest/src/test/java/io/sirix/apimanifest/ManifestTest.java) (a member without a line is `undecided`, an internal type passes its tier on). **Planned:** JavaApiTierConformance: assert storage/index/controller/cache/record access stays internal even on stable session/transaction types, and expert callbacks are visibly labelled in the code.
- **Evidence class:** code-only (implementation inspected); decided target has unverified implementation gaps
- **Gap/note:** Three-tier policy is decided. This manifest makes concrete draft declaration classifications; code annotations/Javadoc labels and exact expert deprecation/support windows are still to be completed. Existing index controllers are internal; no unsupported custom-index-hook signature is invented.

The manifest MUST clearly label the stable core, an expert extension tier with weaker compatibility guarantees, and internal APIs. Low-level page, storage, index and cursor internals MUST be explicitly internal and MAY change in any release. Expert extension points, such as custom index hooks when exposed, MUST be labelled outside the stable 1.x signature guarantee; the expert label MUST NOT waive specified behavioral invariants. Basic navigation on user-facing read/write transactions remains part of their explicit stable contract; it MUST NOT stabilize backing cursor implementations. Every inventoried declaration MUST carry a tier, and a stable type MUST NOT implicitly promote an internal member or transitive implementation type.

Until the 1.0 freeze a declaration that nobody has classified MUST be shown as `undecided`. That is an open question to the maintainer and not a fourth tier: it promises nothing, no tool may turn it into a tier, and the freeze MUST be refused while one is left (JAPI-120). A tier that a contributor proposes MUST say in the tier file that it is a proposal, and the manifest MUST show that with the declaration.

### JAPI-110 — Signature compatibility gate from 1.0

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [CompatibilityGate.java](../tools/api-manifest/src/main/java/io/sirix/apimanifest/CompatibilityGate.java); [build.gradle](../tools/api-manifest/build.gradle); [gradle.yml](../.github/workflows/gradle.yml)
- **Verified by:** [CompatibilityGateTest.java](../tools/api-manifest/src/test/java/io/sirix/apimanifest/CompatibilityGateTest.java) (fixture jars: removed, changed and inherited stable members and changed supertypes, generics and exceptions fail; compatible additions and expert or internal changes pass); [CompatibilityGatePropertyTest.java](../tools/api-manifest/src/test/java/io/sirix/apimanifest/CompatibilityGatePropertyTest.java) (random releases against a plain model). **Planned:** JavaApiSignatureGateConformance: an external client links and executes against the candidate.
- **Evidence class:** code+test (local execution; the CI job arrives with the same change)
- **Gap/note:** The rule and the tool are ready and run in default CI. They compare nothing until the 1.0 baseline exists, because there is no release to be compatible with (JAPI-120). japicmp does not report a changed value of a compile-time constant, a changed `permits` clause or a changed nullness annotation; the manifest diff (JAPI-119) shows them, and no check judges them.

From 1.0, default CI MUST enforce the stable manifest with a signature-compatibility check of the japicmp style against the frozen supported release baselines. It MUST detect incompatible removal, signature/generic/supertype changes and relevant inherited or exposed-type changes, and MUST fail unapproved stable incompatibilities. Expert/internal changes MUST NOT be treated as stable API breaks merely because the declarations are public. The 1.0 release MUST NOT require JPMS export lockdown; documentation, the manifest and CI define the boundary. Signature checks MUST be complemented by behavioral conformance because unchanged signatures do not prove unchanged behavior.

### JAPI-111 — Conditional write precondition

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [NodeTrx.java](../bundles/sirix-core/src/main/java/io/sirix/api/NodeTrx.java):`checkPrecondition`; [WritePrecondition.java](../bundles/sirix-core/src/main/java/io/sirix/api/WritePrecondition.java); [SirixPreconditionFailedException.java](../bundles/sirix-core/src/main/java/io/sirix/exception/SirixPreconditionFailedException.java); [AbstractNodeTrxImpl.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/node/AbstractNodeTrxImpl.java):`checkPrecondition`
- **Verified by:** [JsonConditionalWriteConformanceTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/node/json/JsonConditionalWriteConformanceTest.java) (each precondition kind accepted and rejected in both hash modes with identical verdicts, the exception's fields and message, argument errors separated from stale tokens, zero and high-bit-set incarnation ids, a closed writer, a check after rollback and after the writer's own commit, the guarded mutation and commit); [XmlConditionalWriteConformanceTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/node/xml/XmlConditionalWriteConformanceTest.java) (XML targets, the unsupported last-child point, a guarded replace); [ConditionalWritePropertyTest.java](../bundles/sirix-core/src/test/java/io/sirix/property/ConditionalWritePropertyTest.java) **Planned:** JavaConditionalWriteConformance remainder: the stable-manifest comparison of the new descriptors once the compiled artifact exists (JAPI-101).
- **Evidence class:** code+test (source inspection)
- **Gap/note:** Implemented as `NodeTrx.checkPrecondition(WritePrecondition)`, the value type `WritePrecondition` with its three factories and `SirixPreconditionFailedException`; REST calls this one method and holds no check of its own. The value type has identity equality: nothing in the contract compares two preconditions. The descriptors are recorded in the [candidate manifest](JAPI-stable-api-manifest.md).

The write transaction MUST expose exactly one stable-tier conditional check implementing TXN-311, taking a precondition value and evaluating it immediately against the head revision the writer is based on. The precondition value MUST carry the token — the resource incarnation id and the token revision — together with one of the three target kinds of TXN-311: a node whose subtree must be unchanged (including attribute and namespace records owned by every included XML element), an insertion point that must be unchanged, and the resource itself unchanged. The insertion-point form MUST follow TXN-311 in both directions: first-child and last-child use `A = P`, so the anchor-parent relationship and `stamp(A)` tests apply only to sibling modes (`A != P`); occupied insertion-side neighbours are checked, and `stamp(P)` is checked only for an empty container. Changes elsewhere under `P` MUST NOT conflict unless they change a context record's value, name, structural links or attribute/namespace membership; membership changes MUST stamp the owning element under VER-206, and the subtree form MUST scan every included element's attribute and namespace records under TXN-311. An opposite-side link change in a context record remains a conflict. One method MUST therefore guard an update, a delete, a replace and an insert without a separate method per mutation. The value MUST NOT carry a node hash and the check MUST behave identically on hashed and hashless resources, as TXN-311 requires. A failed check MUST throw a distinct precondition-failure exception carrying the token's incarnation id and revision, the resource's current incarnation id and head revision, the target and the failing kind, and MUST leave the transaction usable for a re-read and retry, with no revision consumed. The exception MUST be distinguishable from invalid-argument and lifecycle errors under JAPI-106: a negative revision or malformed token is an argument error, while a stale, rewound or above-head token is a precondition failure. The incarnation id MUST accept every unsigned 64-bit value, including a set high bit. A pruned token revision MUST NOT by itself raise `SirixRevisionPrunedException` here, since TXN-311 does not read the token revision. REST MUST build on this one Java core check rather than reimplement conflict detection.

### JAPI-112 — Descendant-count option and honest refusal

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [ResourceConfiguration.java](../bundles/sirix-core/src/main/java/io/sirix/access/ResourceConfiguration.java):`Builder`, `hasDescendantCounts`; [DescendantCountSupport.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/node/DescendantCountSupport.java):`refusedCombination`, `refusal`; [NodeReadOnlyTrx.java](../bundles/sirix-core/src/main/java/io/sirix/api/NodeReadOnlyTrx.java):`getDescendantCount`; [XmlNodeReadOnlyTrx.java](../bundles/sirix-core/src/main/java/io/sirix/api/xml/XmlNodeReadOnlyTrx.java); [AbstractNodeReadOnlyTrx.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/node/AbstractNodeReadOnlyTrx.java):`getDescendantCount`; [ForwardingNodeReadOnlyTrx.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/node/ForwardingNodeReadOnlyTrx.java); [PathSummaryReader.java](../bundles/sirix-core/src/main/java/io/sirix/index/path/summary/PathSummaryReader.java):`getDescendantCount`; [JsonReplayGraphValidator.java](../bundles/sirix-core/src/main/java/io/sirix/service/json/replay/JsonReplayGraphValidator.java); [JsonReplayTransitionValidator.java](../bundles/sirix-core/src/main/java/io/sirix/service/json/replay/JsonReplayTransitionValidator.java)
- **Verified by:** [DescendantCountApiConformanceTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/node/DescendantCountApiConformanceTest.java):`builderAndAccessorReportTheSetting`, `buildRefusesHashesWithoutCounts`, `stableManifestListsBothMembers`, `refusesOnEveryNodeKindWithoutCounts`, `returnsExactCountsWithCounts`, `rootAndEmptyContainerCounts`; [DescendantCountReplayValidatorConformanceTest.java](../bundles/sirix-core/src/test/java/io/sirix/service/json/replay/DescendantCountReplayValidatorConformanceTest.java):`validatorsAreGatedOnTheAccessor`; enabled since descendant-count step 2 of [CountSteps.java](../bundles/sirix-core/src/test/java/io/sirix/counts/CountSteps.java). `rollingWithoutCountsIsRefusedBeforeAnythingIsCreated` of [DescendantCountSettingConformanceTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/DescendantCountSettingConformanceTest.java) (CONF-110) and `coldReopenRoundTrip` of [DescendantCountRecordLayoutConformanceTest.java](../bundles/sirix-core/src/test/java/io/sirix/format/DescendantCountRecordLayoutConformanceTest.java) (FMT-501) also carry this requirement. `Builder.descendantCounts(boolean)` and `ResourceConfiguration.hasDescendantCounts()` are exercised with the default, true, false and the refused hash combination (CONF-110). On JSON and XML resources without counts, `getDescendantCount()` is called on every node, attributes and namespaces included, from a read-only transaction on the latest and on an old revision, from the writer, and through a forwarding transaction. Each call throws `UnsupportedOperationException` naming the resource and `descendantCounts`. The cursor stays where it was, and the next navigation call succeeds. On resources with counts, the call returns the TXN-901 count for containers and 0 for leaves, attributes and namespaces. The JSON replay validators check counts where they exist and do not call the refusing method where they do not. The stable manifest lists both new members.
- **Evidence class:** code+test (source inspection)
- **Gap/note:** Decided by the maintainer on 2026-11-28 (Q4 A). Since descendant-count step 2 `getDescendantCount()` throws `UnsupportedOperationException` on a resource without counts, on every node kind and on the path-summary reader too. Before, it answered 0, so a caller could not tell an empty container from a resource without counts. The JSON replay validators decide whether counts exist from `hasDescendantCounts()`. `Builder.descendantCounts` and `hasDescendantCounts()` are in the stable manifest. Refusing on leaves as well as containers, so that the outcome depends on the resource and never on the node, was accepted in the maintainer's review of 2026-11-28.

`ResourceConfiguration.Builder` MUST offer `descendantCounts(boolean)` and `ResourceConfiguration`
MUST offer `hasDescendantCounts()`. Both are in the stable tier (JAPI-109) and report the
persisted value of CONF-110. `build()` MUST refuse the combination that CONF-110 forbids with
IllegalArgumentException.

On a resource with counts, `getDescendantCount()` MUST return the TXN-901 count of the current
node: the stored count for a container, and 0 for a leaf, including XML attributes and namespaces.
This holds on `NodeReadOnlyTrx`, on its JSON and XML sub-interfaces and on every forwarding
implementation.

On a resource without counts, the method MUST NOT return a number. It MUST throw
UnsupportedOperationException, the unsupported-feature category of JAPI-106, with a message that
names the resource and the `descendantCounts` setting. It MUST do so for every node kind, leaves
included, so that the outcome depends on the resource and never on the node. The call MUST leave
the cursor where it was and the transaction usable. It MUST NOT compute a count by traversal, and
it MUST NOT return 0 as a stand-in. Engine code that can work without a count, such as the JSON
serializers (REST-215), the planner (QRY-702) and the JSON replay validators, MUST test
`hasDescendantCounts()` first rather than catch the exception. When the members land, the
[stable manifest](JAPI-stable-api-manifest.md) MUST list them. `getDescendantCount()` keeps its
stable signature; its documented contract changes from "0 when unavailable" to the refusal above.

### JAPI-113 — Hash-kind API domain

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [HashType.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/node/HashType.java):`fromString`; [ResourceConfiguration.java](../bundles/sirix-core/src/main/java/io/sirix/access/ResourceConfiguration.java):`Builder.hashType`
- **Verified by:** [HashKindApiConformanceTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/HashKindApiConformanceTest.java):`enumValuesAreExactlyNoneAndRolling`, `clientsCreateAndReopenWithEachKind`, `builderNamesTheChoiceOnce`, `diagnosticsNameTheChoiceUnderHashType`, `fromStringReturnsSupportedKinds`, `fromStringRefusesUnsupportedNames`, `refusalChangesNothingAndASupportedRetrySucceeds`, `manifestExposesOnlySupportedConstants`, enabled since descendant-count step 1 of [CountSteps.java](../bundles/sirix-core/src/test/java/io/sirix/counts/CountSteps.java). The public enum values are exactly NONE and ROLLING. A client selects each through `Builder.hashType`, creates JSON and XML resources and reads the persisted choice after cold reopen. The configuration and the builder render the chosen type under `hashType` and no longer under `HashKind`. `HashType.fromString` returns each supported kind and throws `IllegalArgumentException` for POSTORDER and an unknown name, naming the rejected input and both supported kinds. Parsing refusals leave an existing resource unchanged and allow a subsequent supported creation. The stable manifest exposes only the two supported constants.
- **Evidence class:** code+test (source inspection)
- **Gap/note:** CONF-111 records the maintainer's decision of 2026-11-28. POSTORDER is removed from the enum, its parser and the candidate manifest. The manifest itself is still a draft inventory (JAPI-101), so the frozen-artifact check of this requirement waits for that freeze.

`HashType` MUST expose exactly NONE and ROLLING. `ResourceConfiguration.Builder.hashType` MUST
accept only these kinds, MUST NOT offer POSTORDER and MUST be the builder's only name for the choice. `HashType.fromString("POSTORDER")` and
parsing any other unsupported name MUST throw IllegalArgumentException with a clear message
naming the rejected input and the supported kinds, NONE and ROLLING. No resource MAY be created
or changed by that refusal. `ResourceConfiguration` and its builder MUST name the choice
`hashType` in their diagnostic rendering as well, so that only the persisted settings member keeps
the name `hashKind` (CONF-102). When the implementation lands, the stable manifest MUST drop the
POSTORDER constant before the 1.0 API is frozen.

### JAPI-114 — One JVM option

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [build.gradle](../build.gradle) `compileJava`; [RuntimeRequirements.java](../bundles/sirix-core/src/main/java/io/sirix/access/RuntimeRequirements.java)
- **Verified by:** [PublishedClassesTest.java](../bundles/sirix-query/src/test/java/io/sirix/query/startup/PublishedClassesTest.java) (class files); [FewestOptionsTest.java](../bundles/sirix-query/src/test/java/io/sirix/query/startup/FewestOptionsTest.java) (child JVMs).
- **Evidence class:** code+test (local execution)
- **Gap/note:** The option list and the reason for each entry are in the [operations guide](../docs/operations.md#2-jvm-options). The Vector API leaves incubation in no released JDK, and a jar manifest has no entry that adds a module, so the option cannot move into an artifact. Third-party jars are covered by the child JVMs only, not by the class-file check.

A program that uses the published jars MUST need exactly one JVM option on JDK 25, `--add-modules=jdk.incubator.vector`, for every operation of the Java API: create, open, write, commit, read of any revision, import, difference, history, serialization and query, for JSON and for XML, with each versioning type and each storage type.

It MUST NOT need `--enable-preview`, `--add-exports` or `--add-opens`. No class file of `sirix-core` or `sirix-query` may depend on a preview feature of the JDK, or name a type in a package that its module does not export to every module.

Without `--enable-native-access=ALL-UNNAMED` the same operations MUST return the same results. JDK 25 then prints one warning. The option becomes necessary in a JVM that denies native access.

### JAPI-115 — A missing JVM option is named by the first call

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [RuntimeRequirements.java](../bundles/sirix-core/src/main/java/io/sirix/access/RuntimeRequirements.java); [Databases.java](../bundles/sirix-core/src/main/java/io/sirix/access/Databases.java); [SirixVerticle.kt](../bundles/sirix-rest-api/src/main/kotlin/io/sirix/rest/SirixVerticle.kt); [SirixMcpServer.java](../bundles/sirix-mcp/src/main/java/io/sirix/mcp/SirixMcpServer.java)
- **Verified by:** [RuntimeAdmissionTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/RuntimeAdmissionTest.java) and [REST RuntimeAdmissionTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/RuntimeAdmissionTest.kt) (in-process admission refusals); [RuntimeRequirementsTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/RuntimeRequirementsTest.java); [MissingJvmOptionTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/MissingJvmOptionTest.java) (child JVMs); [RuntimeRequirementsAllocationBudgetTest.java](../bundles/sirix-core/src/test/java/io/sirix/budget/RuntimeRequirementsAllocationBudgetTest.java); [RestMissingJvmOptionTest.java](../bundles/sirix-rest-api/src/test/java/io/sirix/rest/RestMissingJvmOptionTest.java) and [McpMissingJvmOptionTest.java](../bundles/sirix-mcp/src/test/java/io/sirix/mcp/McpMissingJvmOptionTest.java) (child JVMs).
- **Evidence class:** code+test (local execution)
- **Gap/note:** A JDK older than 25 refuses the class files before any check of this library can run; the JVM's own message names both versions.

Creating a database, opening one, and asking for the global buffer manager MUST first check the options of JAPI-114. If the vector module is missing, or the JVM denies native access to this library, the call MUST throw `SirixUsageException` whose message

1. names the one missing option exactly as it has to be typed, and no option that is not missing;
2. says where to add it for the `java` command, for Maven and for Gradle.

The REST server and the MCP server MUST make the same check before they accept a request, and end with that message on standard error.

The refused call MUST NOT create a file or a directory. Every later call in the same JVM MUST fail in the same way, not with `NoClassDefFoundError`.

The check MUST run once per process. A later call reads one constant and allocates nothing, and nothing on the path of a transaction, a commit, a page read or a query performs it. A native image MUST skip it, because its options are fixed when the image is built.

### JAPI-116 — The console belongs to the program

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [logback.xml](../bundles/sirix-core/src/main/resources/logback.xml); [build.gradle](../bundles/sirix-query/build.gradle)
- **Verified by:** [FewestOptionsTest.java](../bundles/sirix-query/src/test/java/io/sirix/query/startup/FewestOptionsTest.java) (output of child JVMs); [PublishedClassesTest.java](../bundles/sirix-query/src/test/java/io/sirix/query/startup/PublishedClassesTest.java) (one configuration file).
- **Evidence class:** code+test (local execution)
- **Gap/note:** `sirix-core` still brings Logback and its configuration file. A program with a `logback.xml` of its own gets Logback's report of two files. Whether the libraries should bring no logging backend at all is open for the maintainer; see [the decision](../docs/FIRST_HOUR.md#decisions-for-the-maintainer).

A program that stores, reads and queries through `sirix-core` and `sirix-query`, and configures no logging, MUST find nothing on standard output that it did not print itself. Standard error MAY carry warnings of the JVM and log events of level ERROR, and WARN where the shipped configuration says so. The library jars together MUST ship at most one `logback.xml`, and Logback MUST read it without a warning, because one warning makes Logback print its whole start-up report to standard output.

### JAPI-117 — One dependency is enough to compile

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [build.gradle](../bundles/sirix-query/build.gradle)
- **Verified by:** [first-program.sh](../tests/examples/first-program.sh) in its mode `build`: Maven and Gradle compile and run the documented program against a published `sirix-query` alone.
- **Evidence class:** code+test (local execution)
- **Gap/note:** Checked for `sirix-query` only. Transitive closure of the other modules belongs to JAPI-101.

The public API of `sirix-query` exposes types of `sirix-core`. Its published metadata MUST therefore declare `sirix-core` as a compile dependency, so that a program that names only `io.sirix:sirix-query` compiles in Maven and in Gradle.

### JAPI-118 — A new version in one call

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [JsonNewVersion.java](../bundles/sirix-core/src/main/java/io/sirix/service/json/JsonNewVersion.java); [JsonFMSEImport.java](../bundles/sirix-core/src/main/java/io/sirix/diff/service/JsonFMSEImport.java):`importNewVersion`; [Import.java](../bundles/sirix-query/src/main/java/io/sirix/query/function/jn/io/Import.java)
- **Verified by:** [JsonNewVersionTest.java](../bundles/sirix-core/src/test/java/io/sirix/service/json/JsonNewVersionTest.java); [JsonNewVersionFailureTest.java](../bundles/sirix-core/src/test/java/io/sirix/service/json/JsonNewVersionFailureTest.java); [JsonNewVersionUncertainOutcomeTest.java](../bundles/sirix-core/src/test/java/io/sirix/service/json/JsonNewVersionUncertainOutcomeTest.java); [JsonNewVersionPropertyTest.java](../bundles/sirix-core/src/test/java/io/sirix/property/JsonNewVersionPropertyTest.java); [JsonNewVersionOraclePropertyTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/node/json/JsonNewVersionOraclePropertyTest.java); [SirixDeweyIDSiblingOrderPropertyTest.java](../bundles/sirix-core/src/test/java/io/sirix/node/SirixDeweyIDSiblingOrderPropertyTest.java); [SirixDeweyIDRelationsTest.java](../bundles/sirix-core/src/test/java/io/sirix/node/SirixDeweyIDRelationsTest.java)
- **Evidence class:** code+test (local execution)
- **Gap/note:** Listed as [expert](JAPI-stable-api-manifest.md), so its signature is no 1.x promise yet. JSON only. XML has the same import in `xn:import`, but its difference exists as an XQuery script in `sirix-query` only; which form a Java caller should get is open for the maintainer ([decision](../docs/FIRST_HOUR.md#decisions-for-the-maintainer)). The call reads both documents completely and builds the new one in a temporary database beside the target.

A program that holds the complete new text of a JSON document MUST be able to store it as the next revision and learn what changed with one call and without a query: `JsonNewVersion.store(session, document)`.

1. **One revision.** A successful call MUST commit exactly one revision. That revision holds `document`: the same values, the same member names, the same order. Every earlier revision stays as it was. On resources with Dewey IDs, sibling IDs MUST remain strictly increasing in document order, including after moving or inserting repeated array values. A sibling ID generated between two bounds MUST be strictly greater than the left bound and strictly less than the right bound, including refined bounds. A document equal to the newest revision is committed as well; its difference is empty.
2. **The answer.** The call MUST return what `BasicJsonDiff.generateDiff` returns for the revision the document was compared with and the revision it became, also when other writers commit before or after it. The answer names both revision numbers. A failure after the new revision is durable MUST NOT hide it ([TXN-307](TXN-transactions-durability.md#txn-307--known-durable-commit-survives-cleanup-failure)): if only the write transaction or the staged document cannot be closed, the call MUST log that and return its answer; if the difference cannot be read, the exception MUST say that the revision is stored and name it.
3. **Refusal.** Text that is not exactly one JSON value under RFC 8259, or is nested more than 255 levels deep, MUST be refused with `SirixUsageException`. After any failure before the new revision is durable, a failed commit included, there MUST be no new revision, no open write transaction and no file left behind, and the next call MUST work. A commit of the target whose outcome is unknown is the one exception ([TXN-705](TXN-transactions-durability.md#txn-705--unknown-durability-outcome-and-no-fsync-retry)): the call MUST throw its `CommitOutcomeUnknownException` for the target, leave no open write transaction and no staged file, and every later call MUST be refused until the database is reopened. The same refusal follows a truncation that left the history in doubt. A failed barrier while the document is staged beside the target concerns no revision of the target, so it is an ordinary failure.
4. **Ownership.** The call opens and closes its own write transaction. If the session already has one, the call MUST fail as `beginNodeTrx` does. It MUST NOT close the session.
5. **One algorithm.** `jn:import` MUST store the same revision for the same text.

### JAPI-119 — The inventory is generated from the compiled classes

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [ApiInventory.java](../tools/api-manifest/src/main/java/io/sirix/apimanifest/ApiInventory.java); [SignatureRenderer.java](../tools/api-manifest/src/main/java/io/sirix/apimanifest/SignatureRenderer.java); [Tiers.java](../tools/api-manifest/src/main/java/io/sirix/apimanifest/Tiers.java); [Manifest.java](../tools/api-manifest/src/main/java/io/sirix/apimanifest/Manifest.java); [JAPI-api-tiers.txt](JAPI-api-tiers.txt)
- **Verified by:** [CommittedManifestTest.java](../tools/api-manifest/src/test/java/io/sirix/apimanifest/CommittedManifestTest.java) (the committed manifest against the engine's classes); [SignatureTest.java](../tools/api-manifest/src/test/java/io/sirix/apimanifest/SignatureTest.java) (every part of a signature, from compiled fixtures); [ManifestTest.java](../tools/api-manifest/src/test/java/io/sirix/apimanifest/ManifestTest.java) (inherited members, exposed types, types in no tier, the names in a failure); [TiersTest.java](../tools/api-manifest/src/test/java/io/sirix/apimanifest/TiersTest.java); [ManifestPropertyTest.java](../tools/api-manifest/src/test/java/io/sirix/apimanifest/ManifestPropertyTest.java) (generated types against a plain model: exactly the public and protected members, in the same order whatever the declaration order).
- **Evidence class:** code+test (local execution; the CI job arrives with the same change)
- **Gap/note:** Until this requirement the manifest was copied from the sources by hand; 13 of its 62 checksums no longer matched and members were missing ([write-up](../docs/postmortems/2026-12-25-hand-kept-api-manifest.md)). Only `sirix-core` and `sirix-query` are read; the Kotlin, REST and MCP bundles have no Java API in the stable core.

The declarations in the [manifest](JAPI-stable-api-manifest.md) MUST be generated from the compiled classes of the engine and MUST NOT be edited by hand. The text a person writes - the tier, the reason and a note of a type or a member - MUST live in [JAPI-api-tiers.txt](JAPI-api-tiers.txt) and is merged in by the generator; the generator MUST NOT write that file.

For every listed type the manifest MUST show its declaration and every public and protected member: constructors, enum constants, fields and methods, also those the compiler adds without marking them synthetic, such as `valueOf` of an enum and the accessors of a record. A listed type outside the internal tier MUST also show each member it inherits from an engine type that is internal or in no tier, with the type that declares it. A public or protected type nested in a listed type is listed itself; without a line of its own it is internal when its outer type is, and `undecided` otherwise. `values()` and `valueOf(String)` of an enum have the tier of the enum: they exist exactly as long as it does.

A signature MUST state the modifiers a caller can observe, type parameters with their bounds, generic types, variable arity, thrown exceptions, the value of a compile-time constant, and every annotation the class file keeps, on declarations and on types. Parameter names, `synchronized`, `native` and source-only annotations such as `@Override` are no part of it. A type is written with its simple name, and the section names its package, so a type that moves to another package changes the manifest.

The manifest MUST also list:

- every type that the signature of a type or member outside the internal tier exposes, and for an engine type in no tier the signatures that expose it;
- every public type in no tier whose package holds a listed stable or expert type, or is named by a `package` line because the documentation tells users to import from it;
- every declaration that is `undecided`.

The order MUST depend on names and signatures only, never on declaration order, compiler or file system.

A line of the tier file that is malformed, repeated, names a type or member that does not exist, or gives a member a stronger tier than its type MUST be refused, naming the line. When the committed manifest differs from what the classes give, the default CI lane MUST fail and MUST name each type and member that was added, removed or changed. `./gradlew :sirix-api-manifest:updateApiManifest` brings it up to date.

### JAPI-120 — Freezing a release and comparing later ones with it

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [ApiBaseline.java](../tools/api-manifest/src/main/java/io/sirix/apimanifest/ApiBaseline.java); [ApiJar.java](../tools/api-manifest/src/main/java/io/sirix/apimanifest/ApiJar.java); [CompatibilityGate.java](../tools/api-manifest/src/main/java/io/sirix/apimanifest/CompatibilityGate.java)
- **Verified by:** [ApiBaselineTest.java](../tools/api-manifest/src/test/java/io/sirix/apimanifest/ApiBaselineTest.java) (each refusal leaves nothing behind, equal input gives equal bytes); [CompatibilityGateTest.java](../tools/api-manifest/src/test/java/io/sirix/apimanifest/CompatibilityGateTest.java); [CommittedManifestTest.java](../tools/api-manifest/src/test/java/io/sirix/apimanifest/CommittedManifestTest.java) (the engine against the baselines in the repository, of which there are none yet).
- **Evidence class:** code+test (local execution; the CI job arrives with the same change)
- **Gap/note:** No baseline exists, so the comparison is off and nothing is promised yet. Whether an abstract method added to an interface of the stable core counts as a break is decided by the strict reading below until the maintainer names the interfaces that users may implement.

`./gradlew :sirix-api-manifest:freezeApiBaseline -PapiBaseline=<major.minor.patch>` MUST freeze the API of the current build in one step. It writes `spec/api-baseline/<version>/api.jar`, which holds the declarations of the listed types and of the engine types they need, without code, and `tiers.txt`, a copy of the tier file. The same classes and tiers MUST give the same bytes. It MUST refuse, name the cause and write nothing when a declaration is `undecided`, when a stable signature exposes a public engine type in no tier, when the committed manifest is not up to date, when the version is malformed or when that baseline already exists.

The baselines in the repository are the switch, and there is no other. While there is none, the check MUST pass and compare nothing. From the first one on, default CI MUST compare the current build with every baseline and MUST fail, naming baseline, type, member and kind of change, when

- a type or member that the baseline lists as stable is removed, or changed in a way that japicmp reports as not binary compatible or not source compatible, including its supertypes and exceptions, and including a member it inherits from an engine type in no tier;
- the generic signature of such a type or member changes: its type parameters with every bound, its type arguments at any depth, or the type arguments of a supertype it keeps. A renamed type variable is reported, too;
- a type or member that the baseline lists as stable is no longer listed as stable;
- a stable type gains a stable or undecided member that breaks existing implementations or subclasses, such as an abstract method in an interface;
- the current manifest has an `undecided` declaration.

Changes to what the baseline lists as expert or internal, and compatible additions, MUST pass. A break the maintainer approves is one line of `spec/api-baseline/<version>/approved.txt`, the reported line followed by ` -- ` and the reason. An approval that matches no reported break MUST fail, so the list cannot keep more than it needs.

### JAPI-121 — A cursor holds the page of its record

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [AbstractNodeReadOnlyTrx.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/node/AbstractNodeReadOnlyTrx.java):`moveToSingleton`, `moveToOtherPage`, `bindRecord`, `holdPageOfFirstRecord`; [NodeStorageEngineReader.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/page/NodeStorageEngineReader.java):`acquireDocumentPage`, `handOverCurrentPageGuard`; [PageGuard.java](../bundles/sirix-core/src/main/java/io/sirix/cache/PageGuard.java):`release`
- **Verified by:** [CursorPageGuardTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/node/CursorPageGuardTest.java); [CursorMoveModelPropertyTest.java](../bundles/sirix-core/src/test/java/io/sirix/property/CursorMoveModelPropertyTest.java); [DocumentPageLookupTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/page/DocumentPageLookupTest.java); [CursorMoveAllocationBudgetTest.java](../bundles/sirix-core/src/test/java/io/sirix/budget/CursorMoveAllocationBudgetTest.java)
- **Evidence class:** code+test (local execution)
- **Gap/note:** The clauses on held pages concern read-only cursors. A write cursor reads pages that its transaction's intent log keeps, or takes a detached copy of the record, and holds no page guard; [cursor page lookup](../docs/CURSOR_PAGE_LOOKUP.md) names the price of that choice. Two kinds of record are copied out of their page on every move and are therefore outside the allocation clause: a record stored in its generic form because it is too long for the short one, and a record whose value lies on overflow pages. So is the DeweyID of a resource that stores DeweyIDs.

A record that a read-only cursor stands on is read from its page, in place. The cursor MUST hold that
page from the end of the move that reached it until it leaves the page, takes a detached copy of the
record or is closed. The document root on which a new cursor stands is such a record: the cursor MUST
hold its page from the moment it is opened. While it is held, no eviction, replacement, invalidation or closing by anyone
else frees or reuses the bytes of the page.

A cursor MUST hold its page exactly once, and a move to another page MUST take one guard and release
one. The new page MUST be held before the old one is given up. After the cursor is closed it MUST hold
none. A close on another thread may meet a move that is under way: each guard MUST then be given back by
exactly one of the two, and a guard that the move takes after the close MUST be given back by the move.

A page can be evicted, closed or orphaned at any moment before it is held. A move that finds such a
page MUST look the page up again. It MUST NOT report the record as absent for that reason, MUST NOT
read the page, and MUST NOT release a guard that it did not take.

A move that returns false or throws MUST leave the cursor on its previous record, with every value of
that record readable, and MUST leave the cursor holding what it held before and nothing else. This
includes a move that meets damaged bytes: a kind that does not exist or that no document node has, a
record that ends early, a chunk that cannot be expanded, a symbol table that is missing. Such a move
MUST throw.

A move of a read-only cursor to a record that lies complete in a page in memory MUST NOT allocate,
whether the code is interpreted or compiled. The same holds for reading the structural keys and the
kind of the record.

A move of a read-only cursor to the record it already stands on, while it holds the page of that
record, MUST find what the cursor has: it MUST NOT look the page up or read the record again, and a
copy of the record that the cursor has made MUST be handed out again rather than made anew.

### JAPI-201 — Hook API guarantees

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [PreCommitHook.java](../bundles/sirix-core/src/main/java/io/sirix/api/PreCommitHook.java); [PostCommitHook.java](../bundles/sirix-core/src/main/java/io/sirix/api/PostCommitHook.java); [DatabaseNotifications.java](../bundles/sirix-core/src/main/java/io/sirix/access/DatabaseNotifications.java)
- **Verified by:** See the individual [TXN-801–806 mappings](TXN-transactions-durability.md#txn-801--pre-commit-hooks).
- **Evidence class:** code+test (source inspection)
- **Gap/note:** Dispatcher delivery and callback-owned read-only views are implemented. Resume/replay and its API signatures remain follow-up work under TXN-805.

The Java hook API MUST implement [TXN-801 through TXN-806](TXN-transactions-durability.md#txn-801--pre-commit-hooks). Those requirements own timing, revision identity, bounded best-effort delivery, lifecycle rejection, view ownership and failure handling. [CONF-201](CONF-configuration.md#conf-201--dispatcher-queue-and-close-defaults) owns the dispatcher configuration. See the [hook guide](../docs/hooks.md) for operational use.

### JAPI-301 — JSON type-changing value replacement

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [JsonNodeTrxImpl.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/node/json/JsonNodeTrxImpl.java):`replaceObjectRecordValue`; [JsonNodeTrxImpl.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/node/json/JsonNodeTrxImpl.java):`updateObjectRecordValue`; [JsonNodeTrxImpl.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/node/json/JsonNodeTrxImpl.java):`adaptUpdateOperationsForReplace`; [AbstractDiff.java](../bundles/sirix-core/src/main/java/io/sirix/diff/AbstractDiff.java); [JsonDiffSerializer.java](../bundles/sirix-core/src/main/java/io/sirix/diff/JsonDiffSerializer.java); [DiffFactory.java](../bundles/sirix-core/src/main/java/io/sirix/diff/DiffFactory.java)
- **Verified by:** [BasicJsonDiffTest.java](../bundles/sirix-core/src/test/java/io/sirix/service/json/BasicJsonDiffTest.java); [JsonDiffSerializerStaleTupleRegressionTest.java](../bundles/sirix-core/src/test/java/io/sirix/diff/JsonDiffSerializerStaleTupleRegressionTest.java); [CommitSafetyTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/node/CommitSafetyTest.java):`autoCommitDoesNotSplitJsonReplaceObjectRecordValue` **Planned:** JsonReplaceIdentityConformance: every scalar same-kind pair and every different JSON-kind pair, object field and array item, fused/overflow, rollback/reopen, assert node keys, REPLACEDOLD/REPLACEDNEW and exact patch result.
- **Evidence class:** code+test (source inspection)
- **Gap/note:** Current fused-object same-kind scalar fast path preserves key; type-changing path removes/reinserts and records REPLACEDNEW sidecar tuple. Sidecar serialization may collapse a semantic pair into one replace operation; that is not a missing semantic diff event. Comprehensive public diff-pair assertions remain planned.

A JSON value replacement that changes its JSON type MUST replace the node: the old identity ends and the new value receives a new node key. Semantic diff MUST represent it as a REPLACEDOLD/REPLACEDNEW pair with the corresponding old/new keys. A same-type scalar value update MUST keep node identity and appear as an update (or no change for an equal value), not a replacement. Same-type here means JSON scalar kind, not the Java Number implementation class; [JAPI-307](#japi-307--equal-json-numbers) defines equal numbers. Historical content and old node identities MUST remain readable at retained older revisions.

### JAPI-302 — Replacement copies do not alias source identity

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [JsonNodeTrxImpl.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/node/json/JsonNodeTrxImpl.java):`replaceObjectRecordValue`; [JsonNodeTrxImpl.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/node/json/JsonNodeTrxImpl.java):`copySubtreeAsFirstChild`
- **Verified by:** [JsonIdentityCopyIntegrationTest.java](../bundles/sirix-core/src/test/java/io/sirix/service/json/shredder/JsonIdentityCopyIntegrationTest.java) **Planned:** JsonReplacementCopyConformance: replace with a source object/array, compare keys and values, mutate source independently and verify replacement snapshot.
- **Evidence class:** code+test (source inspection)
- **Gap/note:** Sirix identity rule is consistent with the external replacement models cited below; those standards do not prescribe Sirix physical node keys.

A replacement copied from another JSON item MUST NOT reuse that source item’s identity as the replacement target identity. Future mutation of the source MUST NOT mutate the copied replacement. Structural subtree replacement MUST create replacement structure; same-type scalar value-change identity preservation in JAPI-301 MUST NOT be misread as retaining every descendant of a replaced object/array.

### JAPI-303 — XML subtree copies are exact

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [XmlNodeTrxImpl.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/node/xml/XmlNodeTrxImpl.java):`copy`, `copyNode`, `copyRecord`, `copyElement`, `insertSubtree`; [AbstractShredder.java](../bundles/sirix-core/src/main/java/io/sirix/service/xml/shredder/AbstractShredder.java):`nextPosition`
- **Verified by:** [XmlSubtreeCopyTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/node/xml/XmlSubtreeCopyTest.java); [XmlSubtreeCopyPropertyTest.java](../bundles/sirix-core/src/test/java/io/sirix/property/XmlSubtreeCopyPropertyTest.java); [XmlSubtreeCopyFidelityTest.java](../bundles/sirix-core/src/test/java/io/sirix/service/xml/shredder/XmlSubtreeCopyFidelityTest.java); [XmlNodeReplacementCopyTest.java](../bundles/sirix-query/src/test/java/io/sirix/query/node/XmlNodeReplacementCopyTest.java); [XmlImportPositionTest.java](../bundles/sirix-core/src/test/java/io/sirix/service/xml/shredder/XmlImportPositionTest.java)
- **Evidence class:** code+test (CI verification pending)
- **Gap/note:** Partial only until the tests have passed in a default CI lane. Until 2026-12-24 a copy refused for an attribute or namespace source kept its read transaction open ([write-up](../docs/postmortems/2026-12-24-xml-copy-refused-source-reader.md)). The JSON copy opens its reader the same way but has no refusal between opening and closing it. Until 2026-12-30 a document node as the source stood for the first node below it, so a comment before the root element was copied instead of the root element ([write-up](../docs/postmortems/2026-12-30-xml-load-changed-the-text.md)). The source kinds accepted by a replacement are specified in [JAPI-314](#japi-314--an-xml-replacement-is-one-change).

`copySubtreeAsFirstChild`, `copySubtreeAsLeftSibling`, `copySubtreeAsRightSibling` and `replaceNode(XmlNodeReadOnlyTrx)` MUST insert a subtree that equals the source subtree node by node, for a source of any retained revision of the same or of another resource. Equal means, in document order: the node kind; the prefix, local name and namespace URI; the value of every text, comment, processing instruction and attribute, character for character, including leading, trailing and inner white space, a text that holds only white space, and an empty comment, attribute or processing instruction; and the namespace and attribute nodes of every element in their stored order. Node keys, DeweyIDs and hashes belong to the target and are not part of the comparison. The source MUST be unchanged, and so MUST the position of the caller's source cursor.

The copy holds the nodes of the subtree and no others: a namespace binding declared by an ancestor of the source root is not added to it. Only a copied root that is itself a text merges with a text beside it, as any inserted text does; the texts inside a copied element never merge with the target's. An element MUST be refused beside the document node, and as a second root element ([JAPI-304](#japi-304--an-xml-document-has-at-most-one-root-element)), and the three `copySubtreeAs` calls MUST refuse a source that stands on an attribute or a namespace, which roots no subtree; a refused copy MUST insert nothing, also when the source is a document node and items stand before its root element. A copy reads its source through a read transaction of its own on the source's resource session. Whether it copies, copies nothing or is refused, it MUST close that transaction before it returns or throws, so the source session's number of open node transactions and of open storage readers is the same after the call as before it. A copy that fails after it inserted a node leaves the transaction rollback-only ([TXN-315](TXN-transactions-durability.md#txn-315--a-load-that-fails-commits-no-part)).

For the three `copySubtreeAs…` calls, a source that resolves to the document node of an empty document copies nothing: the call MUST insert no node and MUST NOT raise an error. `copySubtreeAsFirstChild`, `copySubtreeAsLeftSibling` and `copySubtreeAsRightSibling` then leave this transaction's cursor on the current node's existing first child, left sibling or right sibling, and on the current node itself when it has none, so the node key they report is not the key of a copy. That is unchanged behaviour and not claimed as a design.

A document node as the source stands for all of its children: the call MUST insert every one of them in document order at the given position, the comments and processing instructions before and after the root element included. The cursor then stands on the first of them after `copySubtreeAsFirstChild` and `copySubtreeAsRightSibling`, and on the last after `copySubtreeAsLeftSibling`.

A copy keeps what is stored, and [JAPI-318](#japi-318--a-load-keeps-the-content-of-an-xml-document) decides what a load stores. A copy takes no part in the option to leave out text of white space only.

### JAPI-304 — An XML document has at most one root element

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [XmlNodeTrxImpl.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/node/xml/XmlNodeTrxImpl.java):`refuseSecondRootElement`, `moveSubtreeToRightSibling`, `replaceCurrentNode`, `applyEditScript`; [FMSE.java](../bundles/sirix-core/src/main/java/io/sirix/diff/algorithm/fmse/FMSE.java):`diff`; [XmlDBNode.java](../bundles/sirix-query/src/main/java/io/sirix/query/node/XmlDBNode.java)
- **Verified by:** [XmlSingleRootElementTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/node/xml/XmlSingleRootElementTest.java); [XmlTopLevelHistoryPropertyTest.java](../bundles/sirix-core/src/test/java/io/sirix/property/XmlTopLevelHistoryPropertyTest.java); [FMSERootElementTest.java](../bundles/sirix-core/src/test/java/io/sirix/diff/algorithm/FMSERootElementTest.java); [XmlRootElementOfAnImportTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/node/xml/XmlRootElementOfAnImportTest.java); [XmlRootElementGuardBudgetTest.java](../bundles/sirix-core/src/test/java/io/sirix/budget/XmlRootElementGuardBudgetTest.java); [XmlDBNodeRootElementTest.java](../bundles/sirix-query/src/test/java/io/sirix/query/node/XmlDBNodeRootElementTest.java); [FailedContentOfAnOpenWriterTest.java](../bundles/sirix-query/src/test/java/io/sirix/query/node/FailedContentOfAnOpenWriterTest.java) (updating queries); [XmlRootElementUpdateTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/crud/XmlRootElementUpdateTest.kt) (the update request)
- **Evidence class:** code+test (CI verification pending)
- **Gap/note:** Partial only until the tests have passed in a default CI lane.

The document node MUST have at most one element among its children: in every committed revision, and in a write transaction after every call that returned normally. A stored document may have no root element; serializing it MUST emit the nodes that are present, including nothing for an empty document.

1. **Rule.** Whether an element may become a child of the document node depends on the document at that moment and on nothing else: it is accepted when the document node has no element child, and refused when it has one. The position the caller names and the comments and processing instructions beside it MUST NOT change the answer. A document that holds only comments and processing instructions has no root element, so one can be inserted at any place among them.
2. **Scope.** The rule holds for every operation that makes an element a child of the document node: `insertElementAsFirstChild`, `insertElementAsLeftSibling`, `insertElementAsRightSibling`, the imports `insertSubtreeAs…` and `XmlShredder`, the copies `copySubtreeAs…`, the moves `moveSubtreeTo…`, both forms of `replaceNode`, the difference import `FMSE`, and the calls of `XmlDBNode` that take a node, a parser or a node kind. A rename MUST keep the kind of the node, so it cannot make a second root element. Moving the root element itself among the comments and processing instructions beside it is no second root element and stays allowed.
3. **Refusal.** The refusal MUST be a `SecondRootElementException`, which is an `IllegalStateException`. (No move puts any node at the first place below the document node; that refusal is a `SirixUsageException`, as before.) A refused single-node insert, copy or move MUST leave the document, the indexes, the path summary and the cursor as they were, and MUST leave the transaction able to edit and to commit. A refused single-node insert or move MUST NOT count as a modification and MUST NOT cause an automatic commit. `insertSubtreeAs…` leaves the transaction rollback-only after every failure, as [TXN-308](TXN-transactions-durability.md#txn-308--atomic-operation-guard) has it.
4. **Replacing the root element.** A replacement MUST remove the old root element before it inserts the new one, so the document has no second root element at any moment. [JAPI-314](#japi-314--an-xml-replacement-is-one-change) says what a replacement promises. The edit script of an import is one call: until it ends, the old and the new root element may stand beside each other, so that a part of the stored document can become the new one and keep its node keys ([JAPI-309](#japi-309--an-import-keeps-the-identity-of-what-did-not-change)). No commit publishes a state in between, and a script that ends with two root elements MUST fail and leave the transaction rollback-only. Two updates of one query are no replacement: a query applies its inserts before its deletes, so an element that is inserted beside a root element which the same query deletes MUST be refused, and the query changes nothing. `replace node` exchanges the two.
5. **Release.** A call on an `XmlDBNode` of a read transaction opens a writer when the resource has none. If the call fails, for whatever reason, it MUST roll back and close that writer, so that the resource can be written again.
6. **Cost.** The rule reads the document node and its children, and only for an element whose parent is the document node. An element below another node MUST NOT cause a read or an allocation for it.

**Choices.** (a) The rule asks the document instead of keeping a count of root elements in the transaction. A count would answer without a read, but it would have to follow every insert, move, removal, rollback and `revertTo`, and a mistake in one of them would let a second root element through or refuse the first one. The price of asking is one walk over the top-level nodes for each element that is inserted there, which is one element for most documents. (b) A document with comments but without a root element is accepted as a state between two edits and in a revision, because documents are built and taken apart step by step and removing the root element was always allowed. Refusing to commit such a document would need a check in every commit and would break callers that commit an empty resource first. (c) The refusal is an `IllegalStateException`, as it was for imports and copies beside the root element, and not a `SirixException`; callers that already handle it keep working. Its own type tells it apart from other illegal states, which the REST server needs for its answer. (d) The rule is about elements. A text beside the root element is not well-formed XML either, but it is still accepted.

### JAPI-305 — Stored DeweyIDs follow the document

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [XmlNodeTrxImpl.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/node/xml/XmlNodeTrxImpl.java):`moveSubtreeToFirstChild`, `moveSubtreeToLeftSibling`, `moveSubtreeToRightSibling`; [XmlDeweyIDManager.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/node/xml/XmlDeweyIDManager.java):`computeNewDeweyIDs`; [JsonDeweyIDManager.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/node/json/JsonDeweyIDManager.java):`computeNewDeweyIDs`; [AbstractDeweyIDManager.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/node/AbstractDeweyIDManager.java):`requireStorable`, `requireInsertStorable`; [DeweyIDEncoder.java](../bundles/sirix-core/src/main/java/io/sirix/node/DeweyIDEncoder.java):`guaranteedDivisionCount`; [SirixDeweyID.java](../bundles/sirix-core/src/main/java/io/sirix/node/SirixDeweyID.java):`newBetween`
- **Verified by:** [XmlMoveDeweyIdTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/node/xml/XmlMoveDeweyIdTest.java); [DeweyIdLengthLimitTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/node/DeweyIdLengthLimitTest.java) for the length limit; [DeweyIdAllocationBudgetTest.java](../bundles/sirix-core/src/test/java/io/sirix/budget/DeweyIdAllocationBudgetTest.java); [XmlDeweyIdHistoryTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/node/xml/XmlDeweyIdHistoryTest.java); [XmlDeweyIdHistoryPropertyTest.java](../bundles/sirix-core/src/test/java/io/sirix/property/XmlDeweyIdHistoryPropertyTest.java); [JsonMoveDeweyIdTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/node/json/JsonMoveDeweyIdTest.java); [SirixDeweyIDRelationsTest.java](../bundles/sirix-core/src/test/java/io/sirix/node/SirixDeweyIDRelationsTest.java); [XmlMoveSelectionHistoryTest.java](../bundles/sirix-query/src/test/java/io/sirix/query/node/XmlMoveSelectionHistoryTest.java)
- **Evidence class:** code+test (CI verification pending)
- **Gap/note:** Partial only until the tests have passed in a default CI lane.

On a resource that stores DeweyIDs, every document node MUST have one. In every committed revision, and in a write transaction after each edit that returned normally, the DeweyIDs MUST satisfy:

1. They are distinct.
2. Ascending DeweyIDs are document order: a node, its namespaces in stored order, its attributes in stored order, then its children in sibling order, each with its subtree. Comparing DeweyIDs and comparing their encoded bytes give the same order.
3. Every node lies below its parent. The parent of the DeweyID of a child or namespace is the DeweyID of its parent node; the DeweyID of an attribute lies below the attribute root of its element.

`moveSubtreeToFirstChild`, `moveSubtreeToLeftSibling` and `moveSubtreeToRightSibling` MUST give the moved node and every node below it, namespaces and attributes included, a DeweyID of the new position. An insert, a removal, a copy and a move MUST leave the DeweyID of every other node as it was, and so MUST a move to the position the subtree already has. Each of the three moves MUST return the transaction it was called on, also when the subtree already has the position.

This holds wherever the edit falls in the transaction: before and after an explicit or automatic commit, a rollback and a `revertTo`, and for any number of moves of one subtree within the length limit below. Such a boundary MUST NOT make an edit fail. [TXN-309](TXN-transactions-durability.md#txn-309--compound-mutation-boundary) says where an automatic commit may fall.

**Length limit.** An encoded DeweyID has at most 1,021 bytes in an XML resource and at most 893 bytes in a JSON resource, where a page keeps the header of an object field beside the DeweyID. Every node whose DeweyID is within the limit MUST commit and read back, whatever its kind and the size of its value. An insert, a copy, an import or a move that needs a longer DeweyID, or one behind the last a division can count, MUST fail in that call with `SirixUsageException`, and MUST NOT return normally and fail at the commit. It leaves the transaction rollback-only ([TXN-308](TXN-transactions-durability.md#txn-308--atomic-operation-guard)). After the rollback the last committed revision is unchanged and the transaction works again.

**Insert work.** An insert MUST count the encoded length of its new DeweyID at most once, including the count its encoder already performs. The length limit MUST introduce no additional per-insert allocation. The guard MUST leave encoding to the node factory whenever the number of divisions alone guarantees that even the largest encodable division values would fit. This includes the largest such count for each resource limit.

A DeweyID grows by at least one byte for each level of the document, and with the default sibling distance, by one byte for about every four nodes that are placed one after the other at the same place between two siblings or before a first child.

### JAPI-306 — A flat JSON diff applied to the first revision yields the second

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [AbstractDiff.java](../bundles/sirix-core/src/main/java/io/sirix/diff/AbstractDiff.java):`diffAlgorithm`; [JsonDiff.java](../bundles/sirix-core/src/main/java/io/sirix/diff/JsonDiff.java); [JsonDiffSerializer.java](../bundles/sirix-core/src/main/java/io/sirix/diff/JsonDiffSerializer.java); [JsonNetOperations.java](../bundles/sirix-core/src/main/java/io/sirix/diff/JsonNetOperations.java); [BasicJsonDiff.java](../bundles/sirix-core/src/main/java/io/sirix/service/json/BasicJsonDiff.java); [Diff.java](../bundles/sirix-query/src/main/java/io/sirix/query/function/jn/diff/Diff.java); [DiffHandler.kt](../bundles/sirix-rest-api/src/main/kotlin/io/sirix/rest/crud/DiffHandler.kt)
- **Verified by:** [JsonDiffReplayPropertyTest.java](../bundles/sirix-core/src/test/java/io/sirix/diff/JsonDiffReplayPropertyTest.java); [JsonNetOperationsTest.java](../bundles/sirix-core/src/test/java/io/sirix/diff/JsonNetOperationsTest.java); [JsonDiffChangedSiblingTest.java](../bundles/sirix-core/src/test/java/io/sirix/diff/JsonDiffChangedSiblingTest.java); [JsonNetOperationsWorkBudgetTest.java](../bundles/sirix-core/src/test/java/io/sirix/budget/JsonNetOperationsWorkBudgetTest.java); [JsonDiffFunctionPropertyTest.java](../bundles/sirix-query/src/test/java/io/sirix/query/function/jn/diff/JsonDiffFunctionPropertyTest.java); [FlatDiffReplayTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/crud/FlatDiffReplayTest.kt)
- **Evidence class:** code+test (CI verification pending)
- **Gap/note:** Partial only until the tests have passed in a default CI lane. The operations are exact, not the fewest possible. Two sources may describe one change by different operations, for example a delete and an insert against one replacement. An enriched REST cache file written by an earlier build is served as it was written until it is removed ([FMT-218](FMT-disk-format.md#fmt-218--update-diff-sidecar-identity)).

The flat diff of two revisions of a JSON resource is the `diffs` array that `BasicJsonDiff.generateDiff`, the REST `/diff` route, `jn:diff` and the MCP diff tool answer. For any two revisions `a` and `b`, whichever is older, its operations applied to `a` MUST give `b`: the same nodes with the same node keys, names and values, in the same order. REST and `jn:diff` accept only a pair whose first revision is the older one.

**Application.** Take the document of `a`. `delete` removes the node `nodeKey` with its subtree. `replace` puts the subtree that `newNodeKey` has in `b` into the place of the node `oldNodeKey`, which goes with its subtree. `update` gives the node `nodeKey` the member name `name` and the value `value`, each where present. Then `insert` adds the subtree that `nodeKey` has in `b`: as the first child of `insertPositionNodeKey`, or directly behind that node. The place an insert names may itself come from another insert; the order of the operations carries no meaning. A moved node is a `delete` at its old place and an `insert`, or one side of a `replace`, at its new one.

1. **Nothing without effect.** An `update` MUST carry only a name or value that differs from the one in `a`; [JAPI-307](#japi-307--equal-json-numbers) decides for numbers. A node that keeps its parent and its place among its siblings MUST NOT be reported as moved, also when it gets a new name or value in the same step: that is one `update`.
2. **Nothing twice.** A node MUST NOT be deleted, replaced or updated inside a node that is deleted or replaced, nor inserted inside a node that is inserted or that replaces another.
3. **Nothing missing.** Where fragment data is asked for, `data` MUST be the content the node has in `b`.
4. **Recorded operations.** The file a commit writes ([FMT-218](FMT-disk-format.md#fmt-218--update-diff-sidecar-identity)) is a log of what the transaction did and may name a node several times or name changes that were later undone. A flat diff that is served from it MUST serve the net effect of the log under clauses 1 to 3. The log on disk MUST NOT be rewritten for it, and `JsonNodeReadOnlyTrx.getUpdateOperations` keeps answering the log.
5. **Selection.** With a start node or a depth limit, the diff MUST contain exactly the operations [REST-208](REST-api.md#rest-208--json-only-diff) selects. The net effect leaves out what changed inside a moved node (clause 2), so a file MUST NOT answer for a start node that moved, itself or with a node around it, whatever DeweyID it has now; the diff is then computed.
6. **Work.** To derive the net effect of `R` recorded operations on nodes at depth at most `d`, at most `8 × R × (d + 2) + 16` records may be read, whatever the size of the document and the lengths of the child lists; a start node at depth `s` adds at most `s + 2`. `R` counts all operations of the commit, also when a selection keeps few of them. A commit whose log holds only updates of existing nodes takes nothing away and brings nothing in, so no ancestor is walked and at most `2 × R + 16` records may be read: each update compares its node in the two revisions. Where an operation has to be written that the log does not hold in the needed form, because a node was moved back after its name or value changed or because a replacing node was moved on, its `path` is found as every flat diff finds it: by reading, at most once per revision, the left siblings of the array elements on that path. A commit does no work for this requirement.

### JAPI-307 — Equal JSON numbers

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [JsonNumber.java](../bundles/sirix-core/src/main/java/io/sirix/service/json/JsonNumber.java):`sameValue`; [JsonDiff.java](../bundles/sirix-core/src/main/java/io/sirix/diff/JsonDiff.java); [JsonDiffSerializer.java](../bundles/sirix-core/src/main/java/io/sirix/diff/JsonDiffSerializer.java); [DiffReadValues.java](../bundles/sirix-core/src/main/java/io/sirix/service/json/serialize/DiffReadValues.java)
- **Verified by:** [JsonNumberSameValueTest.java](../bundles/sirix-core/src/test/java/io/sirix/service/json/JsonNumberSameValueTest.java); [EqualNumberDiffTest.java](../bundles/sirix-core/src/test/java/io/sirix/diff/EqualNumberDiffTest.java); [JsonDiffReplayPropertyTest.java](../bundles/sirix-core/src/test/java/io/sirix/diff/JsonDiffReplayPropertyTest.java); [DiffReadModelPropertyTest.java](../bundles/sirix-core/src/test/java/io/sirix/service/json/serialize/DiffReadModelPropertyTest.java)
- **Evidence class:** code+test (CI verification pending)
- **Gap/note:** Partial only until the tests have passed in a default CI lane.

Two stored JSON numbers are equal exactly when their JSON texts denote the same decimal number, the JSON text being the one the serializer writes. The Java class, the scale, trailing zeros, the notation and the sign of zero do not count: `1`, `1.0`, `1.00` and `1e0` are equal however they are stored, `0` and `-0.0` are equal, and the decimal `0.1` equals the double `0.1`. The comparison is exact: `9007199254740993` and the double `9007199254740992.0` differ. A stored value JSON has no text for, such as NaN, equals only itself.

Every comparison of two JSON revisions MUST use this rule: the flat diff in all its sources ([JAPI-306](#japi-306--a-flat-json-diff-applied-to-the-first-revision-yields-the-second)) and the change entries of a diff-annotated read ([REST-302](REST-api.md#rest-302--change-entries-are-a-function-of-the-two-revisions)). A revision that only spells a number differently therefore holds no change of it. The number itself is stored and served as it was written, and the node hash, which covers the stored encoding ([TXN-909](TXN-transactions-durability.md#txn-909--what-a-nodes-hash-covers)), changes with it. Comparing two integral numbers of at most 64 bits MUST allocate nothing.

### JAPI-308 — A new version keeps the identity of its fields

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [TreeMatcher.java](../bundles/sirix-core/src/main/java/io/sirix/diff/algorithm/fmse/TreeMatcher.java):`matchMembers`
- **Verified by:** [JsonNewVersionPropertyTest.java](../bundles/sirix-core/src/test/java/io/sirix/property/JsonNewVersionPropertyTest.java); [JsonNewVersionOraclePropertyTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/node/json/JsonNewVersionOraclePropertyTest.java); [JsonNewVersionTest.java](../bundles/sirix-core/src/test/java/io/sirix/service/json/JsonNewVersionTest.java)
- **Evidence class:** code+test (local execution)
- **Gap/note:** Array elements have no name. They are matched by what they contain ([JAPI-309](#japi-309--an-import-keeps-the-identity-of-what-did-not-change)), and this requirement does not promise which element is matched with which beyond rule 4. A key of its own for array elements, such as an `id` member, is open for the maintainer ([decision](../docs/FIRST_HOUR.md#decisions-for-the-maintainer)).

When a complete new JSON document is imported over an old one (`jn:import`, [JAPI-118](#japi-118--a-new-version-in-one-call)), the history of a field MUST NOT end because its value changed. A node is **kept** if it has the same node key in both revisions.

1. The root value MUST be kept if it is an object in both versions or an array in both versions.
2. If an object is kept, wherever it is, each of its members MUST be kept if the object has a member with the same name in both versions and both values have the same JSON type: object, array, string, number, boolean or null. This MUST hold also if an equal member exists in another object.
3. A kept member whose string, number or boolean differs MUST appear in the flat diff as one `update`, not as a deletion and an insertion, unless it or an object around it also moved among its siblings: a moved node is a `delete` and an `insert` with the same node key, content included ([JAPI-306](#japi-306--a-flat-json-diff-applied-to-the-first-revision-yields-the-second)). A member whose value changed its JSON type is a replacement under [JAPI-301](#japi-301--json-type-changing-value-replacement).
4. An object in an array of which one member changed, while its other members and all other elements are unchanged and at least half of its descendants stay, MUST be kept.

If an object holds a name more than once, rule 2 applies to the first occurrence in each version.

### JAPI-309 — An import keeps the identity of what did not change

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [TreeMatcher.java](../bundles/sirix-core/src/main/java/io/sirix/diff/algorithm/fmse/TreeMatcher.java); [SimilarPairs.java](../bundles/sirix-core/src/main/java/io/sirix/diff/algorithm/fmse/SimilarPairs.java); [XmlNodeContent.java](../bundles/sirix-core/src/main/java/io/sirix/diff/algorithm/fmse/XmlNodeContent.java); [JsonNodeContent.java](../bundles/sirix-core/src/main/java/io/sirix/diff/algorithm/fmse/json/JsonNodeContent.java); [EditScript.java](../bundles/sirix-core/src/main/java/io/sirix/diff/algorithm/fmse/EditScript.java)
- **Verified by:** [ImportIdentityPropertyTest.java](../bundles/sirix-core/src/test/java/io/sirix/diff/importing/ImportIdentityPropertyTest.java); [ImportIdentityConformanceTest.java](../bundles/sirix-core/src/test/java/io/sirix/diff/importing/ImportIdentityConformanceTest.java); [ImportSingleEditPropertyTest.java](../bundles/sirix-core/src/test/java/io/sirix/diff/importing/ImportSingleEditPropertyTest.java); [SimilarPairsPropertyTest.java](../bundles/sirix-core/src/test/java/io/sirix/diff/algorithm/fmse/SimilarPairsPropertyTest.java); [WordHashesTest.java](../bundles/sirix-core/src/test/java/io/sirix/diff/algorithm/fmse/WordHashesTest.java); [TreeMatcherTest.java](../bundles/sirix-core/src/test/java/io/sirix/diff/algorithm/fmse/TreeMatcherTest.java); [TreeSnapshotTest.java](../bundles/sirix-core/src/test/java/io/sirix/diff/algorithm/fmse/TreeSnapshotTest.java); [JsonNodeContentTest.java](../bundles/sirix-core/src/test/java/io/sirix/diff/algorithm/fmse/json/JsonNodeContentTest.java); [ImportWorkBudgetTest.java](../bundles/sirix-core/src/test/java/io/sirix/budget/ImportWorkBudgetTest.java); [ImportAllocationBudgetTest.java](../bundles/sirix-core/src/test/java/io/sirix/budget/ImportAllocationBudgetTest.java)
- **Evidence class:** code+test (CI verification pending)
- **Gap/note:** Partial only until the tests have passed in a default CI lane. Until 2026-12-29 an XML import with one new entry in front of others gave each entry the node of its left neighbour ([write-up](../docs/postmortems/import-changes-identity.md)).

The identity of a node is its node key; the history of a node is what its key held in each revision. An import has only two documents to tell which node is which. A *subtree* is a node with its attributes and descendants. It is *significant* if its nodes and the letters of its values, XML attributes included, are at least 12 together. Two subtrees are *equal* if they differ at most in the order of the attributes and namespace declarations of an element.

1. The outermost element, object or array MUST be kept if its name, or in JSON its type, is the same in both documents, also if the stored document is a part of the new one. A significant subtree inside it that occurs exactly once in the stored and exactly once in the new document, and is no part of a larger such subtree with other partners, MUST keep the keys of all its nodes, wherever it is in the new document. Before a match by name or position alone, an equal subtree of any size that occurs exactly once in each document MUST keep its keys; content evidence among children of matched parents and the single-edit rule 4 take precedence for small subtrees. If an id attribute is given, this holds for subtrees that are not under two different ids. In JSON it holds for a member of an object as far as rule 6 does not decide.
2. If an id attribute is given, the element with an id that occurs once in each document MUST be the same one. Every element with that attribute counts as an occurrence, including a descendant with the same id as an ancestor. Nodes under different ids MUST NOT be matched. An id on one side only decides nothing.
3. Children of an element, object or array that is kept MUST be matched by content before position: equal ones, first those beside a kept one, then those that begin or end both lists, then others; after them those with the most words in common, those whose name alone changed, then unique equal subtrees of any size anywhere in the documents, and only then as the only child of that name that is left on both sides, or by the place between two neighbours that are kept. An entry that was only renumbered is therefore still the same entry. The first 4,096 words of a node and its descendants, in document order, decide what it is similar to; once they are found, a further descendant MUST NOT be read for it.
4. The edit script MUST contain nothing for equal documents. If one subtree was inserted or removed, or one value changed and kept its type, every other node MUST keep its key, its parent and its order, also if entries beside it are equal to it or resemble it, and as far as rule 1 does not decide; the script then holds one operation for a changed value or a removed subtree. For one moved subtree among entries with different texts it holds one operation. Of the children that keep their parent, as few as possible move.
5. The values read, the memory and the allocated bytes MUST grow with the number of nodes and not with the product of the two documents: a value is read at most four times in each document for a list of entries, and in nested parts once more for each level above it that equality does not decide, and the import of such a list over an equal one allocates at most 1,024 bytes for each node of the two documents.
6. In JSON, a name decides about the members of an object that is kept, before their content does: rule 2 of [JAPI-308](#japi-308--a-new-version-keeps-the-identity-of-its-fields).

Words that very many nodes share may be left out when partners are looked for. What is not promised: which one of several equal small texts is which when their context changed too (a unique small subtree follows rule 1), and the identity of a text of which most words changed. A reader of the history MUST NOT take a kept key as proof that a person changed this very node.

### JAPI-310 — An import ends and holds exactly the imported document

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [EditScript.java](../bundles/sirix-core/src/main/java/io/sirix/diff/algorithm/fmse/EditScript.java):`apply`, `placeChildren`; [XmlEditScript.java](../bundles/sirix-core/src/main/java/io/sirix/diff/algorithm/fmse/XmlEditScript.java); [JsonEditScript.java](../bundles/sirix-core/src/main/java/io/sirix/diff/algorithm/fmse/json/JsonEditScript.java); [TreeSnapshot.java](../bundles/sirix-core/src/main/java/io/sirix/diff/algorithm/fmse/TreeSnapshot.java); [XmlNodeTrxImpl.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/node/xml/XmlNodeTrxImpl.java):`setName`, `applyEditScript`; [FMSEImport.java](../bundles/sirix-core/src/main/java/io/sirix/diff/service/FMSEImport.java); [JsonFMSEImport.java](../bundles/sirix-core/src/main/java/io/sirix/diff/service/JsonFMSEImport.java)
- **Verified by:** [ImportExactnessPropertyTest.java](../bundles/sirix-core/src/test/java/io/sirix/diff/importing/ImportExactnessPropertyTest.java); [ImportIndexPropertyTest.java](../bundles/sirix-core/src/test/java/io/sirix/diff/importing/ImportIndexPropertyTest.java) (indexes); [ImportConformanceTest.java](../bundles/sirix-core/src/test/java/io/sirix/diff/importing/ImportConformanceTest.java); [ImportCommitFailureTest.java](../bundles/sirix-query/src/test/java/io/sirix/query/function/xml/io/ImportCommitFailureTest.java) and [its counterpart for a session that stays open](../bundles/sirix-core/src/test/java/io/sirix/diff/importing/ImportCommitFailureTest.java) (XML); [ImportCloseFailureTest.java](../bundles/sirix-query/src/test/java/io/sirix/query/function/ImportCloseFailureTest.java) (rule 6); [ImportStagingRemovalTest.java](../bundles/sirix-core/src/test/java/io/sirix/diff/importing/ImportStagingRemovalTest.java) (rules 4 to 6, the staged document); [XmlNamesOfAnImportTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/node/xml/XmlNamesOfAnImportTest.java) (names when a script ends); [XmlPrefixRenameTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/node/xml/XmlPrefixRenameTest.java)
- **Evidence class:** code+test (CI verification pending)
- **Gap/note:** Partial only until the tests have passed in a default CI lane. Until 2026-12-29 an XML import that matched by an id attribute never ended, and an XML import lost or misplaced comments, processing instructions, namespace declarations and prefixes, or failed ([write-up](../docs/postmortems/import-with-id-never-ends.md)). A failed commit of `xn:import` left its writer open ([write-up](../docs/postmortems/import-failure-keeps-writer-open.md)); for `jn:import` rule 5 is verified by [JsonNewVersionFailureTest.java](../bundles/sirix-core/src/test/java/io/sirix/service/json/JsonNewVersionFailureTest.java).

An import takes the head revision of a resource to a new document as one revision: `xn:import`, `jn:import`, `FMSEImport` and `JsonFMSEImport`, by whatever way the query functions are called (Java API, REST, shell, MCP). For any stored document, any new document and any id attribute, present or not, unique or not:

1. The import MUST end. Its work is bounded by the sizes of the two documents.
2. The new revision MUST hold exactly the new document as the import read it: the same nodes in the same order with the same kinds, names with their prefixes, namespace declarations, attributes and values, and nothing else. The new document is compared as the resource holds it that an import of the same source into an empty resource creates. What a load keeps of an XML document, white space and the items outside the root element included, is said by [JAPI-318](#japi-318--a-load-keeps-the-content-of-an-xml-document), and so is the option to leave out texts of white space only, which an import takes too. The order of the attributes and of the namespace declarations of one element is not part of a document (XML 1.0, section 3.1) and may differ. The order of the members of a JSON object MUST be that of the new document.
3. Every older revision MUST stay as it was.
4. An import that fails MUST say so to its caller, MUST commit nothing, and MUST leave no temporary database behind.
5. An import that fails, in its commit too, MUST leave no write transaction open: the next writer of the resource, an import or any other, works without a restart and starts from the last committed revision. If the outcome of the commit is unknown, [TXN-705](TXN-transactions-durability.md#txn-705--unknown-durability-outcome-and-no-fsync-retry) decides about both rules: the new revision exists completely or not at all, and no write transaction stays open either.
6. An import has failed only if its revision is not stored. If its commit returned and the write transaction, the staged database or its files cannot be closed or removed afterwards, the import MUST log that and return as after any other success; the importers of the Java API return the number of the stored revision ([TXN-307](TXN-transactions-durability.md#txn-307--known-durable-commit-survives-cleanup-failure)).

`XmlNodeTrx.setName` MUST store the whole name it is given. A name that differs from the present one in its prefix alone is another name. Outside an import a rename MUST be refused when its prefix is bound to another namespace by the element, by an attribute or by a declaration on it. The edit script of an import is one call, as in rule 4 of [JAPI-304](#japi-304--an-xml-document-has-at-most-one-root-element): until it ends, the names, attributes and declarations of an element MAY contradict each other, and an import MUST NOT be refused for that. Two names may exchange their prefixes, so no order of the single steps avoids it. When the script has ended, the rule of a rename MUST hold again for every element on which the script renamed the element, an attribute or a declaration, or inserted a declaration or an attribute with a prefix. A script that ends with a contradiction MUST fail with an `XmlNameConflictException` and leave the transaction rollback-only, so nothing of it can be committed. The check reads those elements alone: an element that the script does not touch costs nothing. No XML text can cause this failure, because a parser accepts no such element; a source that was written name by name through the API can.

### JAPI-311 — A store creates only a database that is not there

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [Databases.java](../bundles/sirix-core/src/main/java/io/sirix/access/Databases.java):`createAndOpenJsonDatabase`, `createAndOpenXmlDatabase`; [BasicJsonDBStore.java](../bundles/sirix-query/src/main/java/io/sirix/query/json/BasicJsonDBStore.java):`createNew`; [BasicXmlDBStore.java](../bundles/sirix-query/src/main/java/io/sirix/query/node/BasicXmlDBStore.java):`createNew`; [NewDatabase.java](../bundles/sirix-query/src/main/java/io/sirix/query/NewDatabase.java); [CreationRollback.java](../bundles/sirix-query/src/main/java/io/sirix/query/CreationRollback.java); [TakenDatabasePath.java](../bundles/sirix-query/src/main/java/io/sirix/query/TakenDatabasePath.java); [ShredderTarget.java](../bundles/sirix-core/src/main/java/io/sirix/service/ShredderTarget.java); [WikipediaImport.java](../bundles/sirix-core/src/main/java/io/sirix/service/xml/shredder/WikipediaImport.java)
- **Verified by:** [TakenDatabaseNameTest.java](../bundles/sirix-query/src/test/java/io/sirix/query/TakenDatabaseNameTest.java); [TakenShredderTargetTest.java](../bundles/sirix-core/src/test/java/io/sirix/service/TakenShredderTargetTest.java); [DatabaseCreationFailureTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/DatabaseCreationFailureTest.java); [UriCreationOwnershipTest.java](../bundles/sirix-query/src/test/java/io/sirix/query/UriCreationOwnershipTest.java); [RefusedCreateThenNewVersionTest.java](../bundles/sirix-query/src/test/java/io/sirix/query/RefusedCreateThenNewVersionTest.java) (beside [JAPI-118](#japi-118--a-new-version-in-one-call)); [UnknownOutcomeOfACreationTest.java](../bundles/sirix-query/src/test/java/io/sirix/query/UnknownOutcomeOfACreationTest.java); [UnknownOutcomeOfAnImporterTest.java](../bundles/sirix-core/src/test/java/io/sirix/service/UnknownOutcomeOfAnImporterTest.java) (a commit whose outcome is unknown)
- **Evidence class:** code+test (CI verification pending)
- **Gap/note:** Decided by the maintainer on 2026-12-29. Until then every `create` with content removed an existing database, with all its resources, before it read its input, so unreadable input, a full disk or a crash left neither the old content nor the new. Partial until the tests have passed in a default CI lane. A crash during a creation can leave the unfinished new database under its name. For cleanup, including when settings were not written yet, use `Databases.removeDatabase` ([TXN-617](TXN-transactions-durability.md#txn-617--creating-a-database-says-why-it-failed)); store `drop` requires a database with settings.

Every `create` of the two library stores MUST refuse a name under which a database exists: `create`,
`createFromPaths`, `createFromUris`, `createFromJsonStrings` and `createParallel` of
`BasicJsonDBStore`, and every `create` of `BasicXmlDBStore`. There MUST NOT be an option that replaces
the database instead. The refusal MUST come before the call reads its input, opens a file, a URI or a
stream, or changes anything in the directory. URI creation MUST claim the target before opening any
URI, including when the path holds an incomplete database. It MUST open every URI before loading any
resource; an acquisition failure MUST close all acquired inputs and roll back the claimed database.
The existing database MUST stay readable and writable,
also for a caller that has it open. The refusal MUST name the database and the two ways on: drop it
first, or add a resource to it.

Of several callers that create one name at the same time, in one process or in several, exactly one
MUST succeed. The others MUST be refused, and nothing of the database that was created may change. The
creator MUST own the database from its creation until it is filled or a failed creation has been
removed, so no other process can use it before either completes. Rollback MUST preserve the original
failure, attach cleanup failures (including errors), and restore an interrupt after cleanup.

When a creation fails after it has begun, for example because its input is not well-formed or the disk
is full, the call MUST remove what it made and nothing else, and the name MUST be free again. A
resource that another caller put into the database meanwhile MUST stay, and with it the database. When
that resource has a name the call is about to use, the creation MUST fail and MUST NOT write into it; a
caller who may not write that resource gets the refusal that
[REST-210](REST-api.md#rest-210--resource-creation-and-query-import-boundaries) asks for. The
failure of the creation MUST be raised, with a failure of the removal attached to it. Store exception
translation MUST retain attached cleanup failures as well as the original reason, including when a
wrapper has no cause. When the outcome of the creation's commit is unknown, the call MUST report an
ordinary failure if it has removed what it wrote, and the unknown outcome if the removal failed: then
the name is not free, and the document may be durable
([TXN-705](TXN-transactions-durability.md#txn-705--unknown-durability-outcome-and-no-fsync-retry)
clause 5). A resource this call failed to create MUST NOT be reported as belonging to
another caller or require write authorization. Its unfinished files belong to this call for rollback;
a resource present before creation (or before a parallel loader announces its names) does not.

The command-line tools `JsonShredder`, `JacksonJsonShredder`, `XmlShredder` and `WikipediaImport` MUST
refuse an existing target database in the same way, before they open the input file, and give the
database up when the import is complete. A `WikipediaImport` owns the database it has created: when its
constructor or its import fails, the database MUST be gone.

### JAPI-312 — A refused move changes nothing

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [XmlNodeTrxImpl.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/node/xml/XmlNodeTrxImpl.java):`moveSubtreeToRightSibling`, `moveSubtreeToLeftSibling`, `checkAncestors`; [JsonNodeTrxImpl.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/node/json/JsonNodeTrxImpl.java):`moveSubtreeToRightSibling`, `moveSubtreeToLeftSibling`, `checkMoveAncestors`
- **Verified by:** [RefusedMoveTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/node/RefusedMoveTest.java)
- **Evidence class:** code+test (CI verification pending)
- **Gap/note:** Partial only until the tests have passed in a default CI lane. The exception types differ between the reasons and are not promised here.

`moveSubtreeToFirstChild`, `moveSubtreeToLeftSibling` and `moveSubtreeToRightSibling` MUST throw when the node to move does not exist, is the current node, is an ancestor of the current node, or cannot stand at the place asked for. The document root has no siblings, so a move beside it is refused in XML and JSON alike. A refused move MUST leave the document, its indexes and its path summary as they were, MUST leave the cursor on the node it was on, and MUST leave the transaction able to edit and to commit.

### JAPI-313 — A move keeps the indexes in step

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [JsonNodeTrxImpl.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/node/json/JsonNodeTrxImpl.java):`notifySubtreeIndexChange`
- **Verified by:** [JsonMoveIndexTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/node/json/JsonMoveIndexTest.java); [JsonMoveNumericCoverageTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/node/json/JsonMoveNumericCoverageTest.java) (numeric CAS index); [ImportIndexPropertyTest.java](../bundles/sirix-core/src/test/java/io/sirix/diff/importing/ImportIndexPropertyTest.java)
- **Evidence class:** code+test (CI verification pending)
- **Gap/note:** Partial only until the tests have passed in a default CI lane.

After `moveSubtreeToFirstChild`, `moveSubtreeToLeftSibling` or `moveSubtreeToRightSibling` in a JSON resource, the
NAME, PATH and CAS index MUST hold exactly the entries they would hold if they were built from the document as it is
now: each node of the moved subtree under its new path, and none under the path it had. This includes a value that is
or becomes a child of the document root, which has no path of its own. A numeric CAS index MUST count a moved value that
is not a number, `null` included, as it counts an inserted one: it no longer claims that its paths hold only numbers.

### JAPI-314 — An XML replacement is one change

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [InternalXmlNodeTrx.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/node/xml/InternalXmlNodeTrx.java):`replaceCurrentNode`; [XmlNodeTrxImpl.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/node/xml/XmlNodeTrxImpl.java):`replaceCurrentNode`, `replaceNode`; [XmlDBNode.java](../bundles/sirix-query/src/main/java/io/sirix/query/node/XmlDBNode.java):`replaceWith`
- **Verified by:** [XmlReplacementTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/node/xml/XmlReplacementTest.java); [XmlTopLevelHistoryPropertyTest.java](../bundles/sirix-core/src/test/java/io/sirix/property/XmlTopLevelHistoryPropertyTest.java); [XmlDBNodeReplacementTest.java](../bundles/sirix-query/src/test/java/io/sirix/query/node/XmlDBNodeReplacementTest.java)
- **Evidence class:** code+test (CI verification pending)
- **Gap/note:** Partial only until the tests have passed in a default CI lane.

Both forms of `replaceNode` and all forms of `XmlDBNode.replaceWith` MUST exchange the node under the cursor, with its subtree, for the new nodes, and change nothing else.

1. **Result.** The new nodes MUST stand where the replaced node stood, in the order of the content, whatever kinds the replaced node, its neighbours and the content have. No part of the replaced node stays, a text included. Where the exchange puts a text next to a text, the two MUST become one text. While pending updates of a query are applied, that waits for their common normalization.
2. **Cursor.** The cursor ends, and `replaceWith` returns, the first new node. If the content starts with a text that became one with the left neighbour, that neighbour is the first new node. Content without a node removes the target; the cursor then stands where a removal leaves it ([JAPI-317](#japi-317--the-cursor-after-an-xml-removal)).
3. **Refusal.** A replacement that cannot be stored is refused with an `IllegalStateException`: an element for a node beside the root element, a text for the first node of a document, an attribute or a namespace for a node of any other kind and the other way round. The document node cannot be replaced (`SirixUsageException`). `replaceNode(XmlNodeReadOnlyTrx)` accepts an element, text, comment, processing instruction, attribute or namespace source; a document source is refused with `UnsupportedOperationException` before any change. When the kind of the new node is known, which it is for `replaceNode(XmlNodeReadOnlyTrx)` and for `replaceWith` with a node or a node kind, the refusal MUST come before anything changes: the document and the cursor stay as they were and the transaction can go on.
4. **Failure.** The removal and the insertion MUST be in one publication scope ([TXN-308](TXN-transactions-durability.md#txn-308--atomic-operation-guard)): no automatic and no explicit commit publishes a state between them. If the content fails after the removal, for whatever reason, the transaction MUST be rollback-only. A failed replacement is therefore in no revision.
5. **Neighbours.** The nodes beside the replaced one MUST keep their node keys, except that a text on its right joins a text that now stands before it.

**Choices.** (a) The node is removed first and the content inserted then. The other order needs no rollback after a failure, but it puts new nodes beside the old one: a new text joins the old text, the document has two root elements in between, and the old node has to be found again afterwards. Reading the whole content into memory before the removal would avoid both and leave a transaction usable after content that breaks off. Its price is memory that grows with the content, for every replacement, and a second pass over it; the price of the choice made is that a caller loses the other uncommitted changes of the transaction when the content of a reader or a parser breaks off. (b) Content without a node removes the target, as `replace node … with ()` does in XQuery. Refusing it would need a rollback, since only the end of the content shows it.

### JAPI-315 — The content of an XML import stands at the asked place

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [AbstractShredder.java](../bundles/sirix-core/src/main/java/io/sirix/service/xml/shredder/AbstractShredder.java):`nextPosition`; [XmlNodeTrxImpl.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/node/xml/XmlNodeTrxImpl.java):`insertSubtree`, `storeImportedCounts`; [XmlDBNode.java](../bundles/sirix-query/src/main/java/io/sirix/query/node/XmlDBNode.java):`append`, `prepend`
- **Verified by:** [SubtreeImportPositionCountTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/node/SubtreeImportPositionCountTest.java); [XmlDBNodeContentPlaceTest.java](../bundles/sirix-query/src/test/java/io/sirix/query/node/XmlDBNodeContentPlaceTest.java)
- **Evidence class:** code+test (CI verification pending)
- **Gap/note:** Partial only until the tests have passed in a default CI lane.

`insertSubtreeAs…`, `XmlShredder` and the calls of `XmlDBNode` that take a node or a parser MUST put every node of the content at the place the call names, together and in the order of the content, whatever the kind of the first node is. When the content contains an element, `insertSubtreeAs…` leaves the cursor on its first element. A call of `XmlDBNode` returns the first node of the content. With a text next to another text, the two become one text, and that text is the first node.

**Publication.** Only when a text follows the insertion point does the content insertion open
an atomic publication scope. It keeps that text separate until all items are placed, then joins
adjacent boundary texts before releasing the scope. Count-based and timed commits cannot publish
partial content in that scope. A failure restores the boundary.
With and without a following text, a failure after mutation leaves the writer rollback-only and a
refusal that changes nothing leaves it usable
([TXN-315](TXN-transactions-durability.md#txn-315--a-load-that-fails-commits-no-part)).
Without a following text this scope does not change the automatic commit cadence:
loads into empty resources, before elements, and at the end can publish intermediate revisions.
Query update lists that defer normalization retain their enclosing scope and deferred normalization.

Storage-only epochs can still spill record pages without publishing a revision during the scope.
They bound the live intent log from the off-heap budget on `FILE_CHANNEL` and `MEMORY_MAPPED`,
except in `KEEP_OPEN_ASYNC_COMMIT`, which uses revision epochs instead. `KEEP_OPEN_ASYNC_FLUSH`
uses its own storage-epoch threshold on those backends. On other backends, and for
`KEEP_OPEN_ASYNC_COMMIT` while publication is held back, no storage-epoch bound applies: the
transaction can retain memory proportional to the content until it completes.

### JAPI-316 — A text that joins its neighbour leaves the indexes

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [XmlNodeTrxImpl.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/node/xml/XmlNodeTrxImpl.java):`mergeAdjacentTexts`
- **Verified by:** [XmlJoinedTextIndexTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/node/xml/XmlJoinedTextIndexTest.java); [XmlMovedTextIndexTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/node/xml/XmlMovedTextIndexTest.java); [XmlTopLevelHistoryPropertyTest.java](../bundles/sirix-core/src/test/java/io/sirix/property/XmlTopLevelHistoryPropertyTest.java)
- **Evidence class:** code+test (CI verification pending)
- **Gap/note:** Partial only until the tests have passed in a default CI lane.

Where a removal, a move or a replacement takes a node from between two texts, the left text takes the value of both and the right text ends. The value of the right text MUST then leave every value index and the path statistics, as if that text had been removed, and the left text MUST be in them with the joined value only. A moved text MUST be in the value indexes at its new place only, with the value it has there, also when it joins a text at that place. An index MUST NOT name a node that the document does not have, and not one under a path at which the document does not have it.

### JAPI-317 — The cursor after an XML removal

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [XmlNodeTrxImpl.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/node/xml/XmlNodeTrxImpl.java):`remove`
- **Verified by:** [XmlRemoveCursorTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/node/xml/XmlRemoveCursorTest.java)
- **Evidence class:** code+test (CI verification pending)
- **Gap/note:** Partial only until the test has passed in a default CI lane.

`remove` of a structural node MUST leave the cursor on the former right sibling. Without one, or when it was a text merged into the left sibling, the cursor MUST be on the former left sibling, and without that one on the former parent. The same holds when the transaction changed the name or the value of the node before it removed it. A cursor on another node lets the next insert or replacement edit the wrong place.

### JAPI-318 — A load keeps the content of an XML document

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [XmlShredder.java](../bundles/sirix-core/src/main/java/io/sirix/service/xml/shredder/XmlShredder.java):`insertNewContent`, `dropWhitespaceOnlyText`; [AbstractShredder.java](../bundles/sirix-core/src/main/java/io/sirix/service/xml/shredder/AbstractShredder.java); [WhitespaceOnlyTextFilter.java](../bundles/sirix-core/src/main/java/io/sirix/service/xml/shredder/WhitespaceOnlyTextFilter.java); [XmlDocumentParser.java](../bundles/sirix-query/src/main/java/io/sirix/query/node/XmlDocumentParser.java); [XmlStoreOptions.java](../bundles/sirix-query/src/main/java/io/sirix/query/node/XmlStoreOptions.java); [ReplaceResourceFrom.java](../bundles/sirix-query/src/main/java/io/sirix/query/function/xml/io/ReplaceResourceFrom.java); [Import.java](../bundles/sirix-query/src/main/java/io/sirix/query/function/xml/io/Import.java)
- **Verified by:** [XmlLoadContentTest.java](../bundles/sirix-core/src/test/java/io/sirix/service/xml/content/XmlLoadContentTest.java); [XmlWhitespaceOnlyTextOptionTest.java](../bundles/sirix-core/src/test/java/io/sirix/service/xml/content/XmlWhitespaceOnlyTextOptionTest.java); [XmlContentPropertyTest.java](../bundles/sirix-core/src/test/java/io/sirix/service/xml/content/XmlContentPropertyTest.java); [XmlQueryContentTest.java](../bundles/sirix-query/src/test/java/io/sirix/query/function/xml/io/XmlQueryContentTest.java); [XmlQueryContentPropertyTest.java](../bundles/sirix-query/src/test/java/io/sirix/query/function/xml/io/XmlQueryContentPropertyTest.java); [XmlContentRestTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/crud/xml/XmlContentRestTest.kt); [XmlContentCommandTest.kt](../bundles/sirix-kotlin-cli/src/test/kotlin/io/sirix/cli/commands/XmlContentCommandTest.kt); [XmlContentToolTest.java](../bundles/sirix-mcp/src/test/java/io/sirix/mcp/XmlContentToolTest.java); [XmlLoadAllocationBudgetTest.java](../bundles/sirix-core/src/test/java/io/sirix/budget/XmlLoadAllocationBudgetTest.java) for the work
- **Evidence class:** code+test (CI verification pending)
- **Gap/note:** Decided by the maintainer on 2026-12-31: a load keeps white space between elements by default, and the option to leave it out stays. [XML_FIDELITY.md](../docs/XML_FIDELITY.md#the-default) names the alternatives and their price, and what is [still open](../docs/XML_FIDELITY.md#still-open). Until 2026-12-30 a load cut the ends of every text ([write-up](../docs/postmortems/2026-12-30-xml-load-changed-the-text.md)).

What a load stores is the content of the document by the [XML Information Set](https://www.w3.org/TR/xml-infoset/), after the parser has done what [XML 1.0](https://www.w3.org/TR/xml/) demands of it. This holds for every way in: `insertSubtreeAsFirstChild`, `insertSubtreeAsLeftSibling`, `insertSubtreeAsRightSibling` and `replaceNode(XMLEventReader)`, `XmlShredder`, `FMSEImport`, `xn:load`, `xn:replace-resource-from`, `xn:import`, REST, the MCP server, the shell and the command-line client.

1. **Text.** Every run of character data between two items of markup that are stored MUST be stored as one text with every character, white space at its ends included. How the parser divides the run, a CDATA section, a character reference and a replaced entity reference among its parts, MUST NOT matter. An empty run is no text.
2. **Text of white space only.** Such a run inside the root element, indentation included, MUST be kept as any other text. This holds in an element whose content a document type definition declares to be elements only, too, and with `xml:space` or without it: XML 1.0 (2.10) demands of a processor that it passes on every character that is not markup. Only the option below leaves such a run out.
3. **Comments and processing instructions.** Each MUST be stored where it stands, before the root element, inside it and after it, a comment with every character and an empty one too.
4. **Outside the root element of a whole document** (a reader that reported `START_DOCUMENT`), white space is markup by XML 1.0 (`Misc`) and MUST NOT be stored. White space at a document-node insertion target MUST NOT be stored either. A fragment reader that reported no `START_DOCUMENT` MUST keep white space before its first element or in a text-only fragment when inserted inside an element, unless `dropWhitespaceOnlyText` was requested.
5. **Changes XML 1.0 demands** are no loss: CR LF and CR become LF (2.11), a literal tab or line break in an attribute value becomes a space (3.3.3). One written as a character reference MUST be kept.
6. **Not stored,** because the data model has no place for them: the XML declaration, the document type declaration (JAPI-320 says what of it is applied), the division of a text into CDATA sections and references, the order of the attributes of an element, and the difference between `<p></p>` and `<p/>`.
7. **An entity reference** that the loader does not replace MUST make the load fail. It MUST NOT vanish. JAPI-320 says which are replaced.
8. **Encoding.** Bytes, a file for one, MUST be decoded as the document says (XML 1.0, 4.3.3). A string is already decoded: its characters are the document, an encoding it declares MUST NOT change them, and a byte order mark at its start is skipped. A character XML 1.0 does not allow, half of a surrogate pair among them, MUST make the load fail. It MUST NOT be replaced by another.

**How much is read.** From a reader that starts at the start of a document the load MUST read to its end. A document that is not well-formed after its root element therefore fails and stores nothing. From a reader that starts elsewhere the load takes the items before the next element, that element, and stops behind its end tag, so a caller can load one element out of a longer stream.

**Position.** The items of one load MUST be stored in document order: as the first children of the current node, directly before it, or directly after it. [JAPI-315](#japi-315--the-content-of-an-xml-import-stands-at-the-asked-place) says more about the place and resulting cursor position, and [JAPI-304](#japi-304--an-xml-document-has-at-most-one-root-element) when an element is refused there. Nothing can be loaded beside the document node.

**The option.** `XmlShredder.dropWhitespaceOnlyText(XMLEventReader)` MUST return a reader that leaves out every run that consists only of white space (space, tab, CR, LF), and nothing else: every other text keeps its ends. A run below an element with `xml:space="preserve"` MUST be kept until an inner `xml:space="default"` (XML 1.0, 2.10). The run decides, not the parts in which the parser reports it. The other ways in offer the same choice under the name `dropWhitespaceOnlyText`, and its absence MUST mean that the text is kept.

**Work.** A load gathers the parts of a run once, as before, and MUST NOT look at the characters of a text in the default case. A document without white space at the ends of its texts MUST store the same bytes and allocate no more than before this requirement.

### JAPI-319 — Writing out an XML document keeps its content

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [XmlSerializer.java](../bundles/sirix-core/src/main/java/io/sirix/service/xml/serialize/XmlSerializer.java); [SAXSerializer.java](../bundles/sirix-core/src/main/java/io/sirix/service/xml/serialize/SAXSerializer.java); [StAXSerializer.java](../bundles/sirix-core/src/main/java/io/sirix/service/xml/serialize/StAXSerializer.java); [XmlNodePrinter.java](../bundles/sirix-query/src/main/java/io/sirix/query/XmlNodePrinter.java); [SirixStringSerializer.java](../bundles/sirix-query/src/main/java/io/sirix/query/SirixStringSerializer.java)
- **Verified by:** [XmlWriteContentTest.java](../bundles/sirix-core/src/test/java/io/sirix/service/xml/content/XmlWriteContentTest.java); [XmlContentPropertyTest.java](../bundles/sirix-core/src/test/java/io/sirix/service/xml/content/XmlContentPropertyTest.java); [XmlQueryContentTest.java](../bundles/sirix-query/src/test/java/io/sirix/query/function/xml/io/XmlQueryContentTest.java); [XmlQueryContentPropertyTest.java](../bundles/sirix-query/src/test/java/io/sirix/query/function/xml/io/XmlQueryContentPropertyTest.java); [XmlContentRestTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/crud/xml/XmlContentRestTest.kt); [XmlContentCommandTest.kt](../bundles/sirix-kotlin-cli/src/test/kotlin/io/sirix/cli/commands/XmlContentCommandTest.kt); [XmlContentToolTest.java](../bundles/sirix-mcp/src/test/java/io/sirix/mcp/XmlContentToolTest.java)
- **Evidence class:** code+test (CI verification pending)
- **Gap/note:** Partial only until the tests have passed in a default CI lane.

A document written out and parsed again MUST have the content that is stored, item by item, in the sense of [JAPI-318](#japi-318--a-load-keeps-the-content-of-an-xml-document). This holds for `XmlSerializer`, `SAXSerializer`, `StAXSerializer` and a query result written as text.

1. A document node MUST be written with all of its children, comments and processing instructions outside the root element included.
2. A character that a parser would change MUST be written as a reference: CR in a text; tab, LF and CR in an attribute value.
3. A comment and a processing instruction MUST be written with exactly their characters. `SAXSerializer` MUST report a comment to a content handler that is also a `LexicalHandler`, and MUST NOT report it as character data to any handler.

**Pretty printing** adds line breaks and indentation, so it is not exact. It MUST add them only inside an element that has no text among its children, and at the top level. Inside an element that has one, and everywhere below it, everything MUST be written as it is stored: a sentence that runs through inline elements keeps its spaces and gets no others, and a document stored with its indentation is not indented twice.

### JAPI-320 — One interpretation of a document type definition

- **Level:** MUST
- **Status:** enforced
- **Since:** 1.0
- **Code:** [XmlDocumentReaders.java](../bundles/sirix-core/src/main/java/io/sirix/service/xml/shredder/XmlDocumentReaders.java); [PrologReader.java](../bundles/sirix-core/src/main/java/io/sirix/service/xml/shredder/PrologReader.java); [DocumentTypeDeclarations.java](../bundles/sirix-core/src/main/java/io/sirix/service/xml/shredder/DocumentTypeDeclarations.java); [DeclaredContentReader.java](../bundles/sirix-core/src/main/java/io/sirix/service/xml/shredder/DeclaredContentReader.java); [XmlDocumentParser.java](../bundles/sirix-query/src/main/java/io/sirix/query/node/XmlDocumentParser.java); [XmlNodeFactory.java](../bundles/sirix-query/src/main/java/io/sirix/query/node/XmlNodeFactory.java)
- **Verified by:** [XmlDocumentTypeTest.java](../bundles/sirix-core/src/test/java/io/sirix/service/xml/content/XmlDocumentTypeTest.java) (each rule, each bound at its exact value, every refusal through the library, with a file and a server that must not be asked); [XmlDocumentReadersTest.java](../bundles/sirix-core/src/test/java/io/sirix/service/xml/content/XmlDocumentReadersTest.java) (the answers of a reader, and what a source is asked for); [PrologReaderTest.java](../bundles/sirix-core/src/test/java/io/sirix/service/xml/shredder/PrologReaderTest.java) (against a plain model); [XmlDocumentTypePropertyTest.java](../bundles/sirix-core/src/test/java/io/sirix/service/xml/content/XmlDocumentTypePropertyTest.java) (random declarations against an independent parser); [XmlDocumentTypeQueryTest.java](../bundles/sirix-query/src/test/java/io/sirix/query/function/xml/io/XmlDocumentTypeQueryTest.java) (every function and store); [XmlContentRestTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/crud/xml/XmlContentRestTest.kt); [ContentImportAuthorizationTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/crud/ContentImportAuthorizationTest.kt); [XmlContentToolTest.java](../bundles/sirix-mcp/src/test/java/io/sirix/mcp/XmlContentToolTest.java); [XmlContentCommandTest.kt](../bundles/sirix-kotlin-cli/src/test/kotlin/io/sirix/cli/commands/XmlContentCommandTest.kt); [XmlReaderAllocationBudgetTest.java](../bundles/sirix-core/src/test/java/io/sirix/budget/XmlReaderAllocationBudgetTest.java) (a document without a declaration)
- **Evidence class:** code+test
- **Gap/note:** Until this requirement `xn:load`, the shell and the store functions read a document with a parser that applied the internal subset and opened every external entity it named; the library, `xn:import`, REST and the command line read it with one that left out declared attribute defaults without a message; REST queries and the MCP server refused every document type declaration.

A document type definition (DTD) decides part of a document's content: the text behind an entity reference, attributes the document does not write, and how an attribute value is normalized. The same text MUST have the same outcome by every way in that [JAPI-318](#japi-318--a-load-keeps-the-content-of-an-xml-document) names, and by `bit:load`, `bit:parse` and a store function that is given a parser: the same stored content, or a refusal. The outcome is the one [XML 1.0, 5.1](https://www.w3.org/TR/xml/#proc-types) demands of a processor that does not validate and reads no external entity.

**The internal subset is applied.** The load MUST read all of its declarations, those a parameter entity of the internal subset holds included, and MUST

1. replace a reference to an internal general entity, in content and in an attribute value, by its replacement text, markup included (4.4). The first declaration of a name is the one that counts (4.2);
2. add an attribute that is declared with a default or a fixed value and that the start tag does not write (3.3.2), with its declared value, normalized. The first declaration of an attribute counts (3.3). Its prefix is bound by the declarations in scope at the element;
3. normalize the value of an attribute by its declared type (3.3.3): white space becomes spaces, and for every type but `CDATA` spaces at the ends are left out and runs of them become one.

`xml:id` is an attribute like any other: it is normalized as an ID only if it is declared as one, and its uniqueness is not checked. `xml:space` that the internal subset supplies has its meaning for `dropWhitespaceOnlyText`. The document is not validated, and the declared content of an element changes nothing: white space between elements is kept, as [JAPI-318](#japi-318--a-load-keeps-the-content-of-an-xml-document) says.

**Nothing outside the document is read.** No load opens a file, a connection or any other resource that a document names. This holds for the external subset, for external parameter entities and for external general entities, whatever the scheme of their identifier and whatever the program or the JVM configured.

**What is not supported is refused by name.** The load MUST fail, store nothing and name the construct in its message when the document has

1. an external subset, unless the document declares `standalone="yes"` or the caller chose the option below. By that declaration (2.9) no declaration outside the document changes its content, so the load ignores the subset and is still exact. A reference to an entity that only the subset could declare fails;
2. a reference to an external parameter entity, unless the caller chose the option below; a reference to an external general entity; or one to an entity of either kind that is not declared. A declaration nobody refers to does no harm;
3. an attribute of the declared type `ENTITY`, `ENTITIES` or `NOTATION`, written or supplied. Its value is a name whose meaning, an unparsed entity or a notation, stands only in the declarations, and those are not stored;
4. a namespace declaration that only the DTD supplies (`<!ATTLIST p xmlns CDATA #FIXED "u">`), unless the same binding is in scope at the element without it, or one whose declared type changes the name it binds to. The refusal stands in for the many wrong names that would be stored otherwise;
5. a supplied attribute whose prefix is not bound, or that has the expanded name of another attribute of the element ([Namespaces in XML 1.0, 6.3](https://www.w3.org/TR/xml-names/#uniqAttrs)).

The refusal of an external subset or of an external parameter entity MUST name the option.

**The option.** Definitions that are missing change the content, and nobody would notice, so the refusal is the default. A caller who knows the document can choose to load it *without the external definitions*: `ignoreExternalDefinitions` in the library (`XmlLoadOptions`), in the options object of `xn:load`, `xn:replace-resource-from` and `xn:import`, in the options of the stores, as a query parameter over REST and in the MCP tool that creates a resource, and `--ignore-external-definitions` on the command line and in the shell. Its values are true and false, its default is false, any other value MUST be refused with the name of the option, and the choice is not stored. With it the document MUST be read as if its external subset and each external parameter entity were empty:

1. nothing outside the document is read, as without the option;
2. the internal subset is applied, the declarations behind a reference to an external parameter entity included;
3. a reference to a general or a parameter entity that the document itself does not declare MUST make the load fail with the name of the entity, in a text, in an attribute value and in a declared default. It MUST NOT vanish, although XML 1.0 (4.1) allows that to a processor that does not validate;
4. an external general entity is content and no definition. A reference to it stays refused;
5. every other refusal and every bound holds as without the option, and a document that names no external definition has the same outcome with it and without it.

XML 1.0 (5.1) tells a processor to stop applying declarations at the first parameter entity it does not read, because that one could have declared the same names before. The caller has said that these definitions do not matter, which is what `standalone="yes"` says for a document, so rule 2 applies them.

**Expansion is bounded.** One document MUST NOT make the load do work without bound. The load MUST refuse an entity that contains a reference to itself, directly or not (4.1), and a document that needs more than 64,000 entity replacements, or more than 1,000,000 characters of replacement text in all, or as many in its references to parameter entities; an entity that holds markup and in it more than 1,000 white-space characters and 16 for each other one, because no parser counts those; a document that declares more than 1,000 attributes for one element type, or more than 200 with a default value; or whose supplied attributes count more than 1,000,000 and 500 for each element read, where an attribute counts the characters of its name and its value and 16. These numbers are the same for every way in, and JVM properties do not move them.

**Not stored** are the declarations themselves: the name of the document type, its identifiers, the declared types of attributes (that an attribute is an ID, for one), notations, unparsed entities, comments and processing instructions inside the declaration. An attribute that was supplied is stored like one that was written.

**Work.** The option costs a document that names no external definition nothing. The load looks at the characters before the root element once to see whether there is a declaration. A document without one MUST be read as if this requirement did not exist: no further pass, no work and no allocation for each element, attribute or text. The load keeps no more of a document than the characters before its root element, whatever kind of source gives them: memory MUST follow the number of those characters, and MUST NOT be reserved for the longest there could be. A source that a caller has read ahead from is read from where it stands.

### JAPI-321 — The statistics of an XML path are about the values it has

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [XmlNodeTrxImpl.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/node/xml/XmlNodeTrxImpl.java):`transferValueStatistics`
- **Verified by:** [XmlPathStatisticsTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/node/xml/XmlPathStatisticsTest.java); [XmlTopLevelHistoryPropertyTest.java](../bundles/sirix-core/src/test/java/io/sirix/property/XmlTopLevelHistoryPropertyTest.java)
- **Evidence class:** code+test (CI verification pending)
- **Gap/note:** Partial only until the tests have passed in a default CI lane. No query reads the statistics of an XML path yet.

On a resource with path statistics, the count of a path class MUST be the number of values the revision has there: the texts below an element of that path, and the attributes of that path. Comments and processing instructions are in no statistics, so an edit of one MUST NOT change them. A node that gets another path class by a move or a rename takes the values below it along. A smallest or largest value that is not marked as uncertain MUST be one of the values of the path. A removal MAY mark them and MAY leave the estimate of distinct values too high. A resource without path statistics does no work for this.

## Replacement rationale (informative)

[XQuery Update Facility 1.0 §2.4.3](https://www.w3.org/TR/xquery-update-10/#id-replace)
distinguishes replacing a node from changing its value while preserving identity.
[JSONiq update expressions](https://www.jsoniq.org/docs/JSONiqExtensionToXQuery/html-single/index.html)
copy replacement content for replace-in-object. JAPI-301 applies that distinction to Sirix
JSON type changes; it is a Sirix node-key/diff contract, not a claim that XDM defines JSON node keys.

## Deferred release implementation

- Confirm or change the [proposed tiers](JAPI-stable-api-manifest.md#proposed-tiers-japi-109) under the decided three-tier boundary, then freeze 1.0 (JAPI-120).
- Revision-N success receipt of a commit; the unknown-outcome exception and the resolved-outcome API exist (JAPI-106, TXN-705).
- Dispatcher registration/removal/resume signatures and timeout/queue configuration keys/ranges; view ownership, replay, exception/no-retry policy and 5-second/10,000 defaults are decided.
- Pin externally exposed query-library signatures and complete the expert support/deprecation window. Low-level page/storage/index/cursor internals are decided internal; no JPMS export lockdown is planned for 1.0.

## Traceability

| Requirement | Existing or planned verification | Status |
|---|---|---|
| JAPI-101 | [CommittedManifestTest.java](../tools/api-manifest/src/test/java/io/sirix/apimanifest/CommittedManifestTest.java) (the inventory only). **Planned:** JavaApiCompatibilityConformance: compile a consumer covering every core category against the frozen jar, run against candidate jar. | partial |
| JAPI-102 | [JsonDatabaseLifecycleTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/node/json/JsonDatabaseLifecycleTest.java); [DatabaseConfigurationTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/conf/DatabaseConfigurationTest.java) **Planned:** JavaEntryPointConformance: create/open/reopen both types, wrong type, missing database/resource and valid configuration round trip. | partial |
| JAPI-103 | [DatabaseOwnershipTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/DatabaseOwnershipTest.java); [JsonDatabaseLifecycleTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/node/json/JsonDatabaseLifecycleTest.java) **Planned:** JavaOwnershipConformance: two handles/two sessions, close in either order, use-after-close, dirty close, failed cleanup/retry and callbacks. | partial |
| JAPI-104 | [JsonConcurrentAccessTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/node/json/JsonConcurrentAccessTest.java); [AutoCommitRevisionReadStressTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/node/AutoCommitRevisionReadStressTest.java); [SessionCloseDuringReadTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/node/SessionCloseDuringReadTest.java) **Planned:** TransactionThreadingConformance: independent snapshots concurrent with writer, timer races with writer-visible index serving under runLocked. | partial |
| JAPI-105 | [JsonNodeTrxMoveTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/node/json/JsonNodeTrxMoveTest.java); [CursorPageGuardTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/node/CursorPageGuardTest.java); [CursorMoveModelPropertyTest.java](../bundles/sirix-core/src/test/java/io/sirix/property/CursorMoveModelPropertyTest.java) **Planned:** CursorMovementConformance: JSON/XML absent/deleted/negative keys from root and non-root, retained historical keys, assert position unchanged. | partial |
| JAPI-106 | [SparseRevisionHistoryTest.java](../bundles/sirix-core/src/test/java/io/sirix/io/SparseRevisionHistoryTest.java); [StoreFeaturesTest.java](../bundles/sirix-core/src/test/java/io/sirix/page/StoreFeaturesTest.java); [CommitSafetyTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/node/CommitSafetyTest.java); [UnknownCommitOutcomeConformanceTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/node/UnknownCommitOutcomeConformanceTest.java) (CommitOutcomeUnknownException for uncertain I/O, preserved cause, fenced writer state and the resolved result after reopen) **Planned:** the normal revision-N receipt after each cleanup fault; ensure legacy durable-failure classification is absent. | partial |
| JAPI-107 | [MultipleCommitTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/node/xml/MultipleCommitTest.java); [XmlRevertTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/node/xml/XmlRevertTest.java); [NodeStorageEngineWriterTruncateToRevisionIntegrationTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/page/NodeStorageEngineWriterTruncateToRevisionIntegrationTest.java) **Planned:** JavaTransactionStateConformance: compare writer/session/read-only revision numbers before/after all control operations. | partial |
| JAPI-108 | [TransactionImplTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/TransactionImplTest.java); [TransactionFailureConformanceTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/TransactionFailureConformanceTest.java); [PostDurableCleanupFailureTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/node/PostDurableCleanupFailureTest.java); [TransactionCompensationPropertyTest.java](../bundles/sirix-core/src/test/java/io/sirix/property/TransactionCompensationPropertyTest.java) **Planned:** MultiResourceBoundaryConformance: invoke beginTransaction and assert explicit unsupported failure with unchanged resource heads. | partial |
| JAPI-109 | [TiersTest.java](../tools/api-manifest/src/test/java/io/sirix/apimanifest/TiersTest.java); [ManifestTest.java](../tools/api-manifest/src/test/java/io/sirix/apimanifest/ManifestTest.java) **Planned:** JavaApiTierConformance: assert storage/index/controller/cache/record access stays internal even on stable session/transaction types, and expert callbacks are visibly labelled in the code. | partial |
| JAPI-110 | [CompatibilityGateTest.java](../tools/api-manifest/src/test/java/io/sirix/apimanifest/CompatibilityGateTest.java); [CompatibilityGatePropertyTest.java](../tools/api-manifest/src/test/java/io/sirix/apimanifest/CompatibilityGatePropertyTest.java) **Planned:** JavaApiSignatureGateConformance: an external client links and executes against the candidate. | partial |
| JAPI-111 | [JsonConditionalWriteConformanceTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/node/json/JsonConditionalWriteConformanceTest.java); [XmlConditionalWriteConformanceTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/node/xml/XmlConditionalWriteConformanceTest.java); [ConditionalWritePropertyTest.java](../bundles/sirix-core/src/test/java/io/sirix/property/ConditionalWritePropertyTest.java) **Planned:** JavaConditionalWriteConformance remainder, see the requirement. | partial |
| JAPI-112 | See [JAPI-112 verification](#japi-112--descendant-count-option-and-honest-refusal). | partial |
| JAPI-113 | See [JAPI-113 verification](#japi-113--hash-kind-api-domain). | [See requirement](#japi-113--hash-kind-api-domain) |
| JAPI-114 | See [JAPI-114 verification](#japi-114--one-jvm-option). | partial |
| JAPI-115 | See [JAPI-115 verification](#japi-115--a-missing-jvm-option-is-named-by-the-first-call). | partial |
| JAPI-116 | See [JAPI-116 verification](#japi-116--the-console-belongs-to-the-program). | partial |
| JAPI-117 | See [JAPI-117 verification](#japi-117--one-dependency-is-enough-to-compile). | partial |
| JAPI-118 | See [JAPI-118 verification](#japi-118--a-new-version-in-one-call). | partial |
| JAPI-119 | See [JAPI-119 verification](#japi-119--the-inventory-is-generated-from-the-compiled-classes). | partial |
| JAPI-120 | See [JAPI-120 verification](#japi-120--freezing-a-release-and-comparing-later-ones-with-it). | partial |
| JAPI-121 | See [JAPI-121 verification](#japi-121--a-cursor-holds-the-page-of-its-record). | partial |
| JAPI-201 | See [requirement mapping](#japi-201--hook-api-guarantees). | partial |
| JAPI-301 | [BasicJsonDiffTest.java](../bundles/sirix-core/src/test/java/io/sirix/service/json/BasicJsonDiffTest.java); [JsonDiffSerializerStaleTupleRegressionTest.java](../bundles/sirix-core/src/test/java/io/sirix/diff/JsonDiffSerializerStaleTupleRegressionTest.java); [CommitSafetyTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/node/CommitSafetyTest.java):`autoCommitDoesNotSplitJsonReplaceObjectRecordValue` **Planned:** JsonReplaceIdentityConformance: every scalar same-kind pair and every different JSON-kind pair, object field and array item, fused/overflow, rollback/reopen, assert node keys, REPLACEDOLD/REPLACEDNEW and exact patch result. | partial |
| JAPI-302 | [JsonIdentityCopyIntegrationTest.java](../bundles/sirix-core/src/test/java/io/sirix/service/json/shredder/JsonIdentityCopyIntegrationTest.java) **Planned:** JsonReplacementCopyConformance: replace with a source object/array, compare keys and values, mutate source independently and verify replacement snapshot. | partial |
| JAPI-303 | [XmlSubtreeCopyTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/node/xml/XmlSubtreeCopyTest.java); [XmlSubtreeCopyPropertyTest.java](../bundles/sirix-core/src/test/java/io/sirix/property/XmlSubtreeCopyPropertyTest.java); [XmlSubtreeCopyFidelityTest.java](../bundles/sirix-core/src/test/java/io/sirix/service/xml/shredder/XmlSubtreeCopyFidelityTest.java); [XmlNodeReplacementCopyTest.java](../bundles/sirix-query/src/test/java/io/sirix/query/node/XmlNodeReplacementCopyTest.java) | partial |
| JAPI-304 | See [JAPI-304 verification](#japi-304--an-xml-document-has-at-most-one-root-element). | partial |
| JAPI-305 | See [JAPI-305 verification](#japi-305--stored-deweyids-follow-the-document). | partial |
| JAPI-306 | See [JAPI-306 verification](#japi-306--a-flat-json-diff-applied-to-the-first-revision-yields-the-second). | partial |
| JAPI-307 | See [JAPI-307 verification](#japi-307--equal-json-numbers). | partial |
| JAPI-308 | See [JAPI-308 verification](#japi-308--a-new-version-keeps-the-identity-of-its-fields). | partial |
| JAPI-309 | See [JAPI-309 verification](#japi-309--an-import-keeps-the-identity-of-what-did-not-change). | partial |
| JAPI-310 | See [JAPI-310 verification](#japi-310--an-import-ends-and-holds-exactly-the-imported-document). | partial |
| JAPI-311 | [TakenDatabaseNameTest.java](../bundles/sirix-query/src/test/java/io/sirix/query/TakenDatabaseNameTest.java); [TakenShredderTargetTest.java](../bundles/sirix-core/src/test/java/io/sirix/service/TakenShredderTargetTest.java) | partial |
| JAPI-312 | See [JAPI-312 verification](#japi-312--a-refused-move-changes-nothing). | partial |
| JAPI-313 | See [JAPI-313 verification](#japi-313--a-move-keeps-the-indexes-in-step). | partial |
| JAPI-314 | See [JAPI-314 verification](#japi-314--an-xml-replacement-is-one-change). | partial |
| JAPI-315 | See [JAPI-315 verification](#japi-315--the-content-of-an-xml-import-stands-at-the-asked-place). | partial |
| JAPI-316 | See [JAPI-316 verification](#japi-316--a-text-that-joins-its-neighbour-leaves-the-indexes). | partial |
| JAPI-317 | [XmlRemoveCursorTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/node/xml/XmlRemoveCursorTest.java) | partial |
| JAPI-318 | See [JAPI-318 verification](#japi-318--a-load-keeps-the-content-of-an-xml-document). | partial |
| JAPI-319 | See [JAPI-319 verification](#japi-319--writing-out-an-xml-document-keeps-its-content). | partial |
| JAPI-320 | See [JAPI-320 verification](#japi-320--one-interpretation-of-a-document-type-definition). | enforced |
| JAPI-321 | See [JAPI-321 verification](#japi-321--the-statistics-of-an-xml-path-are-about-the-values-it-has). | partial |
