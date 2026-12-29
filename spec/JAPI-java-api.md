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
- **Status:** designed
- **Since:** 1.0
- **Code:** [Databases.java](../bundles/sirix-core/src/main/java/io/sirix/access/Databases.java); [Database.java](../bundles/sirix-core/src/main/java/io/sirix/api/Database.java); [ResourceSession.java](../bundles/sirix-core/src/main/java/io/sirix/api/ResourceSession.java); [NodeTrx.java](../bundles/sirix-core/src/main/java/io/sirix/api/NodeTrx.java); [SirixQueryContext.java](../bundles/sirix-query/src/main/java/io/sirix/query/SirixQueryContext.java); [SirixCompileChain.java](../bundles/sirix-query/src/main/java/io/sirix/query/SirixCompileChain.java); [DiffFactory.java](../bundles/sirix-core/src/main/java/io/sirix/diff/DiffFactory.java)
- **Verified by:** No existing test mapped. **Planned:** JavaApiCompatibilityConformance: compile a consumer covering every core category against the frozen jar, run against candidate jar; binary/source API comparison and transitive exposed-type closure.
- **Evidence class:** code-only (implementation inspected); decided target has unverified implementation gaps
- **Gap/note:** Maintainer decision 17 November 2026 fixes the small stable core and three-tier boundary. JAPI-stable-api-manifest.md now marks each inventoried type/member stable, expert or internal and includes concrete query/diff entry points. Compiled/inherited/support-type closure remains release-artifact work; no runtime compatibility certification is claimed.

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
- **Verified by:** [FormatRepairBoundaryTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/FormatRepairBoundaryTest.java):`failedDerivedOpenReleasesOwnershipAndRepeatsRefusal`; [DatabaseOwnershipTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/DatabaseOwnershipTest.java); [JsonDatabaseLifecycleTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/node/json/JsonDatabaseLifecycleTest.java) **Planned:** JavaOwnershipConformance: two handles/two sessions, close in either order, use-after-close, dirty close, failed cleanup/retry and callbacks.
- **Evidence class:** code+test (source inspection)
- **Gap/note:** Failure-resistant teardown and hook guards now have source-mapped regressions in TXN-502 through TXN-504 and TXN-801 through TXN-804. Complete durability-outcome handling remains designed under TXN-705.

Closing a database handle MUST release that handle’s ownership without invalidating another live handle’s independent ownership. Resource sessions and transactions MUST follow TXN teardown and worker-fence requirements; after successful close, operations requiring live state MUST fail clearly. Try-with-resources MUST NOT imply commit of dirty data. A resource open that fails before returning a session MUST release ownership acquired by that attempt, preserve existing ownership, and repeat any outstanding compatibility checks on a retry.

Global database shutdown MUST remain explicit through `Databases.shutdown()` or manager close;
loading the library MUST NOT register automatic process-exit database teardown. Applications own
the ordering of final commits and database shutdown.

### JAPI-104 — Transaction threading boundary

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [NodeTrx.java](../bundles/sirix-core/src/main/java/io/sirix/api/NodeTrx.java):`runLocked`; [AbstractNodeTrxImpl.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/node/AbstractNodeTrxImpl.java):`runLocked`
- **Verified by:** [JsonConcurrentAccessTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/node/json/JsonConcurrentAccessTest.java); [AutoCommitRevisionReadStressTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/node/AutoCommitRevisionReadStressTest.java) **Planned:** TransactionThreadingConformance: independent snapshots concurrent with writer, timer races with writer-visible index serving under runLocked.
- **Evidence class:** code+test (source inspection)
- **Gap/note:** The source NodeTrx threading contract is explicit; exhaustive Java API thread-affinity annotations are not present.

Callers MUST confine mutable node-cursor operations to one thread unless an API explicitly coordinates them. Timed auto-commit coordination MUST use the transaction lock, including writer-visible reads that flush pending maintenance. Having an internal auto-commit lock MUST NOT be advertised as general concurrent cursor safety. Independent readers MAY execute on separate transactions. A database handle and a resource session MAY be shared by several threads, each using its own transactions; sharing them MUST NOT change what each transaction sees.

### JAPI-105 — Cursor movement failure

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [NodeCursor.java](../bundles/sirix-core/src/main/java/io/sirix/api/NodeCursor.java):`moveTo`; [AbstractNodeReadOnlyTrx.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/node/AbstractNodeReadOnlyTrx.java):`moveTo`; [AbstractNodeReadOnlyTrx.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/node/AbstractNodeReadOnlyTrx.java):`moveToItemList`; [AbstractNodeReadOnlyTrx.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/node/AbstractNodeReadOnlyTrx.java):`moveToLegacy`
- **Verified by:** [JsonNodeTrxMoveTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/node/json/JsonNodeTrxMoveTest.java) **Planned:** CursorMovementConformance: JSON/XML absent/deleted/negative keys from root and non-root, retained historical keys, assert position unchanged.
- **Evidence class:** code+test (source inspection)
- **Gap/note:** Source/test inspection only; the stable manifest is a review baseline, not a published compatibility certification.

moveTo(key) MUST return false for an absent node and preserve the prior cursor position; successful movement MUST select exactly that node key. Accessors MUST observe the selected revision’s node. Callers MUST check failed movement before mutation or serialization rather than accidentally using the document root.

### JAPI-106 — Errors preserve outcome distinctions

- **Level:** MUST
- **Status:** designed
- **Since:** 1.0
- **Code:** [SirixUsageException.java](../bundles/sirix-core/src/main/java/io/sirix/exception/SirixUsageException.java); [SirixIOException.java](../bundles/sirix-core/src/main/java/io/sirix/exception/SirixIOException.java); [SirixRevisionPrunedException.java](../bundles/sirix-core/src/main/java/io/sirix/exception/SirixRevisionPrunedException.java); [UnsupportedStoreFeatureException.java](../bundles/sirix-core/src/main/java/io/sirix/exception/UnsupportedStoreFeatureException.java); [AbstractNodeTrxImpl.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/node/AbstractNodeTrxImpl.java):`commitInternal`
- **Verified by:** [SparseRevisionHistoryTest.java](../bundles/sirix-core/src/test/java/io/sirix/io/SparseRevisionHistoryTest.java); [StoreFeaturesTest.java](../bundles/sirix-core/src/test/java/io/sirix/page/StoreFeaturesTest.java); [CommitSafetyTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/node/CommitSafetyTest.java) **Planned:** JavaCommitOutcomeConformance: verify ordinary failure with rollback/retry, normal revision-N receipt after each cleanup fault, CommitOutcomeUnknownException for uncertain I/O, preserved causes, closed/fenced writer state and explicit recovered result; ensure legacy durable-failure classification is absent.
- **Evidence class:** code+test (source inspection); decided target has unverified implementation gaps
- **Gap/note:** Current NodeTrx.commit returns the transaction object and lacks the unknown-outcome exception/receipt API. Known durable cleanup failures follow [TXN-307](TXN-transactions-durability.md#txn-307--known-durable-commit-survives-cleanup-failure); remaining uncertainty-handling gaps belong to [TXN-705](TXN-transactions-durability.md#txn-705--unknown-durability-outcome-and-no-fsync-retry). Exact result/exception fields and resolved-outcome query signatures must be specified before freezing the compiled manifest; the three outcomes and exception name are decided.

Java APIs MUST distinguish ordinary known pre-commit-point failures, successful committed revision N and unknown durability outcomes. Known post-durable cleanup failures MUST return N normally, log the failure, flag repair and close the writer under TXN-307; they MUST NOT throw a distinct durable-failure exception. Uncertain durability MUST throw CommitOutcomeUnknownException, preserve its I/O cause, stop resource writes without fsync retry, and expose the recovered N-present/N-absent result after reopen. Other APIs MUST distinguish invalid arguments, lifecycle errors, unsupported features, corrupt I/O and pruned revisions. Reentrant hook lifecycle calls MUST use IllegalStateException.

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
- **Status:** designed
- **Since:** 1.0
- **Code:** [NodeCursor.java](../bundles/sirix-core/src/main/java/io/sirix/api/NodeCursor.java); [StorageEngineReader.java](../bundles/sirix-core/src/main/java/io/sirix/api/StorageEngineReader.java); [StorageEngineWriter.java](../bundles/sirix-core/src/main/java/io/sirix/api/StorageEngineWriter.java); [IndexController.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/node/IndexController.java); [PreCommitHook.java](../bundles/sirix-core/src/main/java/io/sirix/api/PreCommitHook.java); [PostCommitHook.java](../bundles/sirix-core/src/main/java/io/sirix/api/PostCommitHook.java)
- **Verified by:** No existing test mapped. **Planned:** JavaApiTierConformance: verify exact member-tier coverage and inherited exclusions; assert storage/index/controller/cache/record access stays internal even on stable session/transaction types, and expert callbacks are visibly labelled.
- **Evidence class:** code-only (implementation inspected); decided target has unverified implementation gaps
- **Gap/note:** Three-tier policy is decided. This manifest makes concrete draft declaration classifications; code annotations/Javadoc labels and exact expert deprecation/support windows are still to be completed. Existing index controllers are internal; no unsupported custom-index-hook signature is invented.

The manifest MUST clearly label the stable core, an expert extension tier with weaker compatibility guarantees, and internal APIs. Low-level page, storage, index and cursor internals MUST be explicitly internal and MAY change in any release. Expert extension points, such as custom index hooks when exposed, MUST be labelled outside the stable 1.x signature guarantee; the expert label MUST NOT waive specified behavioral invariants. Basic navigation on user-facing read/write transactions remains part of their explicit stable contract; it MUST NOT stabilize backing cursor implementations. Every inventoried declaration MUST carry a tier, and a stable type MUST NOT implicitly promote an internal member or transitive implementation type.

### JAPI-110 — Signature compatibility gate from 1.0

- **Level:** MUST
- **Status:** designed
- **Since:** 1.0
- **Code:** [build.gradle](../build.gradle); [build.gradle](../bundles/sirix-core/build.gradle); [gradle.yml](../.github/workflows/gradle.yml)
- **Verified by:** No existing test mapped. **Planned:** JavaApiSignatureGateConformance: fixture jars with removed/changed stable members, inherited breakage and exposed-type changes fail; compatible additions and expert/internal-only changes pass; external client links and executes against the candidate. Confirm the gate runs in default CI without module-export lockdown.
- **Evidence class:** code-only (implementation inspected); decided target has unverified implementation gaps
- **Gap/note:** The inspected Gradle files and workflow do not provide this stable-manifest signature gate. Tool selection/configuration and compiled baseline generation remain planned implementation work; no build, workflow or JPMS descriptor is changed here.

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
- **Code:** [XmlNodeTrxImpl.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/node/xml/XmlNodeTrxImpl.java):`copy`, `copyNode`, `copyRecord`, `copyElement`
- **Verified by:** [XmlSubtreeCopyTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/node/xml/XmlSubtreeCopyTest.java); [XmlSubtreeCopyPropertyTest.java](../bundles/sirix-core/src/test/java/io/sirix/property/XmlSubtreeCopyPropertyTest.java); [XmlSubtreeCopyFidelityTest.java](../bundles/sirix-core/src/test/java/io/sirix/service/xml/shredder/XmlSubtreeCopyFidelityTest.java); [XmlNodeReplacementCopyTest.java](../bundles/sirix-query/src/test/java/io/sirix/query/node/XmlNodeReplacementCopyTest.java)
- **Evidence class:** code+test (CI verification pending)
- **Gap/note:** Partial only until the tests have passed in a default CI lane. Until 2026-12-24 a copy refused for an attribute or namespace source kept its read transaction open ([write-up](../docs/postmortems/2026-12-24-xml-copy-refused-source-reader.md)). The JSON copy opens its reader the same way but has no refusal between opening and closing it. A document node as the source stands for the first node below it, so a comment or processing instruction before the root element is copied instead of the root element. That is unchanged and not claimed as a design.

`copySubtreeAsFirstChild`, `copySubtreeAsLeftSibling`, `copySubtreeAsRightSibling` and `replaceNode(XmlNodeReadOnlyTrx)` MUST insert a subtree that equals the source subtree node by node, for a source of any retained revision of the same or of another resource. Equal means, in document order: the node kind; the prefix, local name and namespace URI; the value of every text, comment, processing instruction and attribute, character for character, including leading, trailing and inner white space, a text that holds only white space, and an empty comment, attribute or processing instruction; and the namespace and attribute nodes of every element in their stored order. Node keys, DeweyIDs and hashes belong to the target and are not part of the comparison. The source MUST be unchanged, and so MUST the position of the caller's source cursor.

The copy holds the nodes of the subtree and no others: a namespace binding declared by an ancestor of the source root is not added to it. Only a copied root that is itself a text merges with a text beside it, as any inserted text does; the texts inside a copied element never merge with the target's. An element MUST be refused beside the document node or the root element, and the three `copySubtreeAs` calls MUST refuse a source that stands on an attribute or a namespace, which roots no subtree; a refused copy MUST insert nothing. A copy reads its source through a read transaction of its own on the source's resource session. Whether it copies, copies nothing or is refused, it MUST close that transaction before it returns or throws, so the source session's number of open node transactions and of open storage readers is the same after the call as before it.

A source that resolves to the document node of an empty document copies nothing: the call MUST insert no node and MUST NOT raise an error. `copySubtreeAsFirstChild`, `copySubtreeAsLeftSibling` and `copySubtreeAsRightSibling` then leave this transaction's cursor on the current node's existing first child, left sibling or right sibling, and on the current node itself when it has none, so the node key they report is not the key of a copy. That is unchanged behaviour and not claimed as a design.

A copy is no import. `insertSubtreeAsFirstChild`, `insertSubtreeAsLeftSibling`, `insertSubtreeAsRightSibling`, `replaceNode(XMLEventReader)` and `XmlShredder` read a document: they trim each run of character data, and drop a run that is then empty and an empty comment. This requirement does not change them, and a copy MUST NOT apply those rules.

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

### JAPI-309 — An import keeps the identity of what did not change

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [TreeMatcher.java](../bundles/sirix-core/src/main/java/io/sirix/diff/algorithm/fmse/TreeMatcher.java); [SimilarPairs.java](../bundles/sirix-core/src/main/java/io/sirix/diff/algorithm/fmse/SimilarPairs.java); [XmlNodeContent.java](../bundles/sirix-core/src/main/java/io/sirix/diff/algorithm/fmse/XmlNodeContent.java); [JsonNodeContent.java](../bundles/sirix-core/src/main/java/io/sirix/diff/algorithm/fmse/json/JsonNodeContent.java); [EditScript.java](../bundles/sirix-core/src/main/java/io/sirix/diff/algorithm/fmse/EditScript.java)
- **Verified by:** [ImportIdentityPropertyTest.java](../bundles/sirix-core/src/test/java/io/sirix/diff/importing/ImportIdentityPropertyTest.java); [ImportIdentityConformanceTest.java](../bundles/sirix-core/src/test/java/io/sirix/diff/importing/ImportIdentityConformanceTest.java); [ImportSingleEditPropertyTest.java](../bundles/sirix-core/src/test/java/io/sirix/diff/importing/ImportSingleEditPropertyTest.java); [SimilarPairsPropertyTest.java](../bundles/sirix-core/src/test/java/io/sirix/diff/algorithm/fmse/SimilarPairsPropertyTest.java); [WordHashesTest.java](../bundles/sirix-core/src/test/java/io/sirix/diff/algorithm/fmse/WordHashesTest.java); [TreeMatcherTest.java](../bundles/sirix-core/src/test/java/io/sirix/diff/algorithm/fmse/TreeMatcherTest.java); [TreeSnapshotTest.java](../bundles/sirix-core/src/test/java/io/sirix/diff/algorithm/fmse/TreeSnapshotTest.java); [JsonNodeContentTest.java](../bundles/sirix-core/src/test/java/io/sirix/diff/algorithm/fmse/json/JsonNodeContentTest.java); [ImportWorkBudgetTest.java](../bundles/sirix-core/src/test/java/io/sirix/budget/ImportWorkBudgetTest.java); [ImportAllocationBudgetTest.java](../bundles/sirix-core/src/test/java/io/sirix/budget/ImportAllocationBudgetTest.java)
- **Evidence class:** code+test (CI verification pending)
- **Gap/note:** Partial only until the tests have passed in a default CI lane. Until 2026-12-29 an XML import with one new entry in front of others gave each entry the node of its left neighbour ([write-up](../docs/postmortems/import-changes-identity.md)).

The identity of a node is its node key; the history of a node is what its key held in each revision. An import has only two documents to tell which node is which. A *subtree* is a node with its attributes and descendants. It is *significant* if its nodes and the letters of its values, XML attributes included, are at least 12 together. Two subtrees are *equal* if they differ at most in the order of the attributes and namespace declarations of an element.

1. The outermost element, object or array MUST be kept if its name, or in JSON its type, is the same in both documents, also if the stored document is a part of the new one. A significant subtree inside it that occurs exactly once in the stored and exactly once in the new document, and is no part of a larger such subtree with other partners, MUST keep the keys of all its nodes, wherever it is in the new document. If an id attribute is given, this holds for subtrees that are not under two different ids. In JSON it holds for a member of an object as far as rule 6 does not decide.
2. If an id attribute is given, the element with an id that occurs once in each document MUST be the same one. Nodes under different ids MUST NOT be matched. An id on one side only decides nothing.
3. Children of an element, object or array that is kept MUST be matched by content before position: equal ones, first those beside a kept one, then those that begin or end both lists, then others; after them those with the most words in common, those whose name alone changed, and only then as the only child of that name that is left on both sides, or by the place between two neighbours that are kept. An entry that was only renumbered is therefore still the same entry. The first 4,096 words of a node and its descendants, in document order, decide what it is similar to; once they are found, a further descendant MUST NOT be read for it.
4. The edit script MUST contain nothing for equal documents. If one subtree was inserted or removed, or one value changed and kept its type, every other node MUST keep its key, its parent and its order, also if entries beside it are equal to it or resemble it, and as far as rule 1 does not decide; the script then holds one operation for a changed value or a removed subtree. For one moved subtree among entries with different texts it holds one operation. Of the children that keep their parent, as few as possible move.
5. The values read, the memory and the allocated bytes MUST grow with the number of nodes and not with the product of the two documents: a value is read at most four times in each document for a list of entries, and in nested parts once more for each level above it that equality does not decide, and the import of such a list over an equal one allocates at most 1,024 bytes for each node of the two documents.
6. In JSON, a name decides about the members of an object that is kept: if both versions of the object have a member of that name and both values have the same JSON type (object, array, string, number, boolean or null), the member MUST be kept, whatever its value is, and also if an equal member exists in another object. If an object holds a name more than once, this applies to the first occurrence in each version.

What is not promised: which one of several equal small texts is which when their context changed too, and the identity of a text of which most words changed. A reader of the history MUST NOT take a kept key as proof that a person changed this very node.

### JAPI-310 — An import ends and holds exactly the imported document

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [EditScript.java](../bundles/sirix-core/src/main/java/io/sirix/diff/algorithm/fmse/EditScript.java):`apply`, `placeChildren`; [XmlEditScript.java](../bundles/sirix-core/src/main/java/io/sirix/diff/algorithm/fmse/XmlEditScript.java); [JsonEditScript.java](../bundles/sirix-core/src/main/java/io/sirix/diff/algorithm/fmse/json/JsonEditScript.java); [TreeSnapshot.java](../bundles/sirix-core/src/main/java/io/sirix/diff/algorithm/fmse/TreeSnapshot.java); [XmlNodeTrxImpl.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/node/xml/XmlNodeTrxImpl.java):`setName`; [FMSEImport.java](../bundles/sirix-core/src/main/java/io/sirix/diff/service/FMSEImport.java); [JsonFMSEImport.java](../bundles/sirix-core/src/main/java/io/sirix/diff/service/JsonFMSEImport.java)
- **Verified by:** [ImportExactnessPropertyTest.java](../bundles/sirix-core/src/test/java/io/sirix/diff/importing/ImportExactnessPropertyTest.java); [ImportConformanceTest.java](../bundles/sirix-core/src/test/java/io/sirix/diff/importing/ImportConformanceTest.java); [ImportCommitFailureTest.java](../bundles/sirix-query/src/test/java/io/sirix/query/function/xml/io/ImportCommitFailureTest.java) and [its counterpart for a session that stays open](../bundles/sirix-core/src/test/java/io/sirix/diff/importing/ImportCommitFailureTest.java) (XML); [XmlPrefixRenameTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/node/xml/XmlPrefixRenameTest.java)
- **Evidence class:** code+test (CI verification pending)
- **Gap/note:** Partial only until the tests have passed in a default CI lane. Until 2026-12-29 an XML import that matched by an id attribute never ended, and an XML import lost or misplaced comments, processing instructions, namespace declarations and prefixes, or failed ([write-up](../docs/postmortems/import-with-id-never-ends.md)). A failed commit of `xn:import` left its writer open ([write-up](../docs/postmortems/import-failure-keeps-writer-open.md)); for `jn:import` rule 5 is not verified here.

An import takes the head revision of a resource to a new document as one revision: `xn:import`, `jn:import`, `FMSEImport` and `JsonFMSEImport`, by whatever way the query functions are called (Java API, REST, shell, MCP). For any stored document, any new document and any id attribute, present or not, unique or not:

1. The import MUST end. Its work is bounded by the sizes of the two documents.
2. The new revision MUST hold exactly the new document as the import read it: the same nodes in the same order with the same kinds, names with their prefixes, namespace declarations, attributes and values, and nothing else. The new document is compared as the resource holds it that an import of the same source into an empty resource creates. The order of the attributes and of the namespace declarations of one element is not part of a document (XML 1.0, section 3.1) and may differ. The order of the members of a JSON object MUST be that of the new document.
3. Every older revision MUST stay as it was.
4. An import that fails MUST say so to its caller, MUST commit nothing, and MUST leave no temporary database behind.
5. An import that fails, in its commit too, MUST leave no write transaction open: the next writer of the resource, an import or any other, works without a restart and starts from the last committed revision. If the outcome of the commit is unknown, [TXN-705](TXN-transactions-durability.md#txn-705--unknown-durability-outcome-and-no-fsync-retry) decides about both rules: the new revision exists completely or not at all, and no write transaction stays open either.

`XmlNodeTrx.setName` MUST store the whole name it is given. A name that differs from the present one in its prefix alone is another name.

## Replacement rationale (informative)

[XQuery Update Facility 1.0 §2.4.3](https://www.w3.org/TR/xquery-update-10/#id-replace)
distinguishes replacing a node from changing its value while preserving identity.
[JSONiq update expressions](https://www.jsoniq.org/docs/JSONiqExtensionToXQuery/html-single/index.html)
copy replacement content for replace-in-object. JAPI-301 applies that distinction to Sirix
JSON type changes; it is a Sirix node-key/diff contract, not a claim that XDM defines JSON node keys.

## Deferred release implementation

- Complete the compiled signature artifact and transitive support-type entries under the decided three-tier boundary; see
  [candidate manifest](JAPI-stable-api-manifest.md).
- Revision-N success receipt, CommitOutcomeUnknownException fields and recovered-outcome API signatures; the exception name and three outcome behaviors are decided.
- Dispatcher registration/removal/resume signatures and timeout/queue configuration keys/ranges; view ownership, replay, exception/no-retry policy and 5-second/10,000 defaults are decided.
- Pin externally exposed query-library signatures and complete the expert support/deprecation window. Low-level page/storage/index/cursor internals are decided internal; no JPMS export lockdown is planned for 1.0.

## Traceability

| Requirement | Existing or planned verification | Status |
|---|---|---|
| JAPI-101 | No existing test mapped. **Planned:** JavaApiCompatibilityConformance: compile a consumer covering every core category against the frozen jar, run against candidate jar; binary/source API comparison and transitive exposed-type closure. | designed |
| JAPI-102 | [JsonDatabaseLifecycleTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/node/json/JsonDatabaseLifecycleTest.java); [DatabaseConfigurationTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/conf/DatabaseConfigurationTest.java) **Planned:** JavaEntryPointConformance: create/open/reopen both types, wrong type, missing database/resource and valid configuration round trip. | partial |
| JAPI-103 | [DatabaseOwnershipTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/DatabaseOwnershipTest.java); [JsonDatabaseLifecycleTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/node/json/JsonDatabaseLifecycleTest.java) **Planned:** JavaOwnershipConformance: two handles/two sessions, close in either order, use-after-close, dirty close, failed cleanup/retry and callbacks. | partial |
| JAPI-104 | [JsonConcurrentAccessTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/node/json/JsonConcurrentAccessTest.java); [AutoCommitRevisionReadStressTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/node/AutoCommitRevisionReadStressTest.java) **Planned:** TransactionThreadingConformance: independent snapshots concurrent with writer, timer races with writer-visible index serving under runLocked. | partial |
| JAPI-105 | [JsonNodeTrxMoveTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/node/json/JsonNodeTrxMoveTest.java) **Planned:** CursorMovementConformance: JSON/XML absent/deleted/negative keys from root and non-root, retained historical keys, assert position unchanged. | partial |
| JAPI-106 | [SparseRevisionHistoryTest.java](../bundles/sirix-core/src/test/java/io/sirix/io/SparseRevisionHistoryTest.java); [StoreFeaturesTest.java](../bundles/sirix-core/src/test/java/io/sirix/page/StoreFeaturesTest.java); [CommitSafetyTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/node/CommitSafetyTest.java) **Planned:** JavaCommitOutcomeConformance: verify ordinary failure with rollback/retry, normal revision-N receipt after each cleanup fault, CommitOutcomeUnknownException for uncertain I/O, preserved causes, closed/fenced writer state and explicit recovered result; ensure legacy durable-failure classification is absent. | designed |
| JAPI-107 | [MultipleCommitTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/node/xml/MultipleCommitTest.java); [XmlRevertTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/node/xml/XmlRevertTest.java); [NodeStorageEngineWriterTruncateToRevisionIntegrationTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/page/NodeStorageEngineWriterTruncateToRevisionIntegrationTest.java) **Planned:** JavaTransactionStateConformance: compare writer/session/read-only revision numbers before/after all control operations. | partial |
| JAPI-108 | [TransactionImplTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/TransactionImplTest.java); [TransactionFailureConformanceTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/TransactionFailureConformanceTest.java); [PostDurableCleanupFailureTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/node/PostDurableCleanupFailureTest.java); [TransactionCompensationPropertyTest.java](../bundles/sirix-core/src/test/java/io/sirix/property/TransactionCompensationPropertyTest.java) **Planned:** MultiResourceBoundaryConformance: invoke beginTransaction and assert explicit unsupported failure with unchanged resource heads. | partial |
| JAPI-109 | No existing test mapped. **Planned:** JavaApiTierConformance: verify exact member-tier coverage and inherited exclusions; assert storage/index/controller/cache/record access stays internal even on stable session/transaction types, and expert callbacks are visibly labelled. | designed |
| JAPI-110 | No existing test mapped. **Planned:** JavaApiSignatureGateConformance: fixture jars with removed/changed stable members, inherited breakage and exposed-type changes fail; compatible additions and expert/internal-only changes pass; external client links and executes against the candidate. Confirm the gate runs in default CI without module-export lockdown. | designed |
| JAPI-111 | [JsonConditionalWriteConformanceTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/node/json/JsonConditionalWriteConformanceTest.java); [XmlConditionalWriteConformanceTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/node/xml/XmlConditionalWriteConformanceTest.java); [ConditionalWritePropertyTest.java](../bundles/sirix-core/src/test/java/io/sirix/property/ConditionalWritePropertyTest.java) **Planned:** JavaConditionalWriteConformance remainder, see the requirement. | partial |
| JAPI-112 | See [JAPI-112 verification](#japi-112--descendant-count-option-and-honest-refusal). | partial |
| JAPI-113 | See [JAPI-113 verification](#japi-113--hash-kind-api-domain). | [See requirement](#japi-113--hash-kind-api-domain) |
| JAPI-201 | See [requirement mapping](#japi-201--hook-api-guarantees). | partial |
| JAPI-301 | [BasicJsonDiffTest.java](../bundles/sirix-core/src/test/java/io/sirix/service/json/BasicJsonDiffTest.java); [JsonDiffSerializerStaleTupleRegressionTest.java](../bundles/sirix-core/src/test/java/io/sirix/diff/JsonDiffSerializerStaleTupleRegressionTest.java); [CommitSafetyTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/node/CommitSafetyTest.java):`autoCommitDoesNotSplitJsonReplaceObjectRecordValue` **Planned:** JsonReplaceIdentityConformance: every scalar same-kind pair and every different JSON-kind pair, object field and array item, fused/overflow, rollback/reopen, assert node keys, REPLACEDOLD/REPLACEDNEW and exact patch result. | partial |
| JAPI-302 | [JsonIdentityCopyIntegrationTest.java](../bundles/sirix-core/src/test/java/io/sirix/service/json/shredder/JsonIdentityCopyIntegrationTest.java) **Planned:** JsonReplacementCopyConformance: replace with a source object/array, compare keys and values, mutate source independently and verify replacement snapshot. | partial |
| JAPI-303 | [XmlSubtreeCopyTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/node/xml/XmlSubtreeCopyTest.java); [XmlSubtreeCopyPropertyTest.java](../bundles/sirix-core/src/test/java/io/sirix/property/XmlSubtreeCopyPropertyTest.java); [XmlSubtreeCopyFidelityTest.java](../bundles/sirix-core/src/test/java/io/sirix/service/xml/shredder/XmlSubtreeCopyFidelityTest.java); [XmlNodeReplacementCopyTest.java](../bundles/sirix-query/src/test/java/io/sirix/query/node/XmlNodeReplacementCopyTest.java) | partial |
| JAPI-306 | See [JAPI-306 verification](#japi-306--a-flat-json-diff-applied-to-the-first-revision-yields-the-second). | partial |
| JAPI-307 | See [JAPI-307 verification](#japi-307--equal-json-numbers). | partial |
| JAPI-309 | See [JAPI-309 verification](#japi-309--an-import-keeps-the-identity-of-what-did-not-change). | partial |
| JAPI-310 | See [JAPI-310 verification](#japi-310--an-import-ends-and-holds-exactly-the-imported-document). | partial |
