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
- **Gap/note:** Maintainer decision 17 November 2026 fixes the small stable core and three-tier boundary. The [manifest](JAPI-stable-api-manifest.md) is generated from the compiled classes (JAPI-115), so inherited members and exposed types are in it. Members and exposed types that no one has classified are listed there as open questions. No external client is compiled or run against it, and no runtime compatibility certification is claimed.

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
- **Status:** partial
- **Since:** 1.0
- **Code:** [NodeCursor.java](../bundles/sirix-core/src/main/java/io/sirix/api/NodeCursor.java); [StorageEngineReader.java](../bundles/sirix-core/src/main/java/io/sirix/api/StorageEngineReader.java); [StorageEngineWriter.java](../bundles/sirix-core/src/main/java/io/sirix/api/StorageEngineWriter.java); [IndexController.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/node/IndexController.java); [PreCommitHook.java](../bundles/sirix-core/src/main/java/io/sirix/api/PreCommitHook.java); [PostCommitHook.java](../bundles/sirix-core/src/main/java/io/sirix/api/PostCommitHook.java)
- **Verified by:** [TiersTest.java](../tools/api-manifest/src/test/java/io/sirix/apimanifest/TiersTest.java) (a member may be weaker than its type and never stronger; a line for something that does not exist is refused); [ManifestTest.java](../tools/api-manifest/src/test/java/io/sirix/apimanifest/ManifestTest.java) (a member without a line is `undecided`, an internal type passes its tier on). **Planned:** JavaApiTierConformance: assert storage/index/controller/cache/record access stays internal even on stable session/transaction types, and expert callbacks are visibly labelled in the code.
- **Evidence class:** code-only (implementation inspected); decided target has unverified implementation gaps
- **Gap/note:** Three-tier policy is decided. This manifest makes concrete draft declaration classifications; code annotations/Javadoc labels and exact expert deprecation/support windows are still to be completed. Existing index controllers are internal; no unsupported custom-index-hook signature is invented.

The manifest MUST clearly label the stable core, an expert extension tier with weaker compatibility guarantees, and internal APIs. Low-level page, storage, index and cursor internals MUST be explicitly internal and MAY change in any release. Expert extension points, such as custom index hooks when exposed, MUST be labelled outside the stable 1.x signature guarantee; the expert label MUST NOT waive specified behavioral invariants. Basic navigation on user-facing read/write transactions remains part of their explicit stable contract; it MUST NOT stabilize backing cursor implementations. Every inventoried declaration MUST carry a tier, and a stable type MUST NOT implicitly promote an internal member or transitive implementation type.

Until the 1.0 freeze a declaration that nobody has classified MUST be shown as `undecided`. That is an open question to the maintainer and not a fourth tier: it promises nothing, no tool may turn it into a tier, and the freeze MUST be refused while one is left (JAPI-116).

### JAPI-110 — Signature compatibility gate from 1.0

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [CompatibilityGate.java](../tools/api-manifest/src/main/java/io/sirix/apimanifest/CompatibilityGate.java); [build.gradle](../tools/api-manifest/build.gradle); [gradle.yml](../.github/workflows/gradle.yml)
- **Verified by:** [CompatibilityGateTest.java](../tools/api-manifest/src/test/java/io/sirix/apimanifest/CompatibilityGateTest.java) (fixture jars: removed, changed and inherited stable members and changed supertypes, generics and exceptions fail; compatible additions and expert or internal changes pass); [CompatibilityGatePropertyTest.java](../tools/api-manifest/src/test/java/io/sirix/apimanifest/CompatibilityGatePropertyTest.java) (random releases against a plain model). **Planned:** JavaApiSignatureGateConformance: an external client links and executes against the candidate.
- **Evidence class:** code+test (local execution; the CI job arrives with the same change)
- **Gap/note:** The rule and the tool are ready and run in default CI. They compare nothing until the 1.0 baseline exists, because there is no release to be compatible with (JAPI-116). japicmp does not report a changed value of a compile-time constant, a changed `permits` clause or a changed nullness annotation; the manifest diff (JAPI-115) shows them, and no check judges them.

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

### JAPI-115 — The inventory is generated from the compiled classes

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

### JAPI-116 — Freezing a release and comparing later ones with it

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

A JSON value replacement that changes its JSON type MUST replace the node: the old identity ends and the new value receives a new node key. Semantic diff MUST represent it as a REPLACEDOLD/REPLACEDNEW pair with the corresponding old/new keys. A same-type scalar value update MUST keep node identity and appear as an update (or no change for an equal value), not a replacement. Same-type here means JSON scalar kind, not the Java Number implementation class. Historical content and old node identities MUST remain readable at retained older revisions.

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

## Replacement rationale (informative)

[XQuery Update Facility 1.0 §2.4.3](https://www.w3.org/TR/xquery-update-10/#id-replace)
distinguishes replacing a node from changing its value while preserving identity.
[JSONiq update expressions](https://www.jsoniq.org/docs/JSONiqExtensionToXQuery/html-single/index.html)
copy replacement content for replace-in-object. JAPI-301 applies that distinction to Sirix
JSON type changes; it is a Sirix node-key/diff contract, not a claim that XDM defines JSON node keys.

## Deferred release implementation

- Give every undecided declaration and every exposed type of the [manifest](JAPI-stable-api-manifest.md) a tier under the decided three-tier boundary, then freeze 1.0 (JAPI-116).
- Revision-N success receipt, CommitOutcomeUnknownException fields and recovered-outcome API signatures; the exception name and three outcome behaviors are decided.
- Dispatcher registration/removal/resume signatures and timeout/queue configuration keys/ranges; view ownership, replay, exception/no-retry policy and 5-second/10,000 defaults are decided.
- Pin externally exposed query-library signatures and complete the expert support/deprecation window. Low-level page/storage/index/cursor internals are decided internal; no JPMS export lockdown is planned for 1.0.

## Traceability

| Requirement | Existing or planned verification | Status |
|---|---|---|
| JAPI-101 | [CommittedManifestTest.java](../tools/api-manifest/src/test/java/io/sirix/apimanifest/CommittedManifestTest.java) (the inventory only). **Planned:** JavaApiCompatibilityConformance: compile a consumer covering every core category against the frozen jar, run against candidate jar. | partial |
| JAPI-102 | [JsonDatabaseLifecycleTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/node/json/JsonDatabaseLifecycleTest.java); [DatabaseConfigurationTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/conf/DatabaseConfigurationTest.java) **Planned:** JavaEntryPointConformance: create/open/reopen both types, wrong type, missing database/resource and valid configuration round trip. | partial |
| JAPI-103 | [DatabaseOwnershipTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/DatabaseOwnershipTest.java); [JsonDatabaseLifecycleTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/node/json/JsonDatabaseLifecycleTest.java) **Planned:** JavaOwnershipConformance: two handles/two sessions, close in either order, use-after-close, dirty close, failed cleanup/retry and callbacks. | partial |
| JAPI-104 | [JsonConcurrentAccessTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/node/json/JsonConcurrentAccessTest.java); [AutoCommitRevisionReadStressTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/node/AutoCommitRevisionReadStressTest.java) **Planned:** TransactionThreadingConformance: independent snapshots concurrent with writer, timer races with writer-visible index serving under runLocked. | partial |
| JAPI-105 | [JsonNodeTrxMoveTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/node/json/JsonNodeTrxMoveTest.java) **Planned:** CursorMovementConformance: JSON/XML absent/deleted/negative keys from root and non-root, retained historical keys, assert position unchanged. | partial |
| JAPI-106 | [SparseRevisionHistoryTest.java](../bundles/sirix-core/src/test/java/io/sirix/io/SparseRevisionHistoryTest.java); [StoreFeaturesTest.java](../bundles/sirix-core/src/test/java/io/sirix/page/StoreFeaturesTest.java); [CommitSafetyTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/node/CommitSafetyTest.java) **Planned:** JavaCommitOutcomeConformance: verify ordinary failure with rollback/retry, normal revision-N receipt after each cleanup fault, CommitOutcomeUnknownException for uncertain I/O, preserved causes, closed/fenced writer state and explicit recovered result; ensure legacy durable-failure classification is absent. | designed |
| JAPI-107 | [MultipleCommitTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/node/xml/MultipleCommitTest.java); [XmlRevertTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/node/xml/XmlRevertTest.java); [NodeStorageEngineWriterTruncateToRevisionIntegrationTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/page/NodeStorageEngineWriterTruncateToRevisionIntegrationTest.java) **Planned:** JavaTransactionStateConformance: compare writer/session/read-only revision numbers before/after all control operations. | partial |
| JAPI-108 | [TransactionImplTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/TransactionImplTest.java); [TransactionFailureConformanceTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/TransactionFailureConformanceTest.java); [PostDurableCleanupFailureTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/node/PostDurableCleanupFailureTest.java); [TransactionCompensationPropertyTest.java](../bundles/sirix-core/src/test/java/io/sirix/property/TransactionCompensationPropertyTest.java) **Planned:** MultiResourceBoundaryConformance: invoke beginTransaction and assert explicit unsupported failure with unchanged resource heads. | partial |
| JAPI-109 | [TiersTest.java](../tools/api-manifest/src/test/java/io/sirix/apimanifest/TiersTest.java); [ManifestTest.java](../tools/api-manifest/src/test/java/io/sirix/apimanifest/ManifestTest.java) **Planned:** JavaApiTierConformance: assert storage/index/controller/cache/record access stays internal even on stable session/transaction types, and expert callbacks are visibly labelled in the code. | partial |
| JAPI-110 | [CompatibilityGateTest.java](../tools/api-manifest/src/test/java/io/sirix/apimanifest/CompatibilityGateTest.java); [CompatibilityGatePropertyTest.java](../tools/api-manifest/src/test/java/io/sirix/apimanifest/CompatibilityGatePropertyTest.java) **Planned:** JavaApiSignatureGateConformance: an external client links and executes against the candidate. | partial |
| JAPI-111 | [JsonConditionalWriteConformanceTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/node/json/JsonConditionalWriteConformanceTest.java); [XmlConditionalWriteConformanceTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/node/xml/XmlConditionalWriteConformanceTest.java); [ConditionalWritePropertyTest.java](../bundles/sirix-core/src/test/java/io/sirix/property/ConditionalWritePropertyTest.java) **Planned:** JavaConditionalWriteConformance remainder, see the requirement. | partial |
| JAPI-112 | See [JAPI-112 verification](#japi-112--descendant-count-option-and-honest-refusal). | partial |
| JAPI-113 | See [JAPI-113 verification](#japi-113--hash-kind-api-domain). | [See requirement](#japi-113--hash-kind-api-domain) |
| JAPI-115 | See [JAPI-115 verification](#japi-115--the-inventory-is-generated-from-the-compiled-classes). | partial |
| JAPI-116 | See [JAPI-116 verification](#japi-116--freezing-a-release-and-comparing-later-ones-with-it). | partial |
| JAPI-201 | See [requirement mapping](#japi-201--hook-api-guarantees). | partial |
| JAPI-301 | [BasicJsonDiffTest.java](../bundles/sirix-core/src/test/java/io/sirix/service/json/BasicJsonDiffTest.java); [JsonDiffSerializerStaleTupleRegressionTest.java](../bundles/sirix-core/src/test/java/io/sirix/diff/JsonDiffSerializerStaleTupleRegressionTest.java); [CommitSafetyTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/node/CommitSafetyTest.java):`autoCommitDoesNotSplitJsonReplaceObjectRecordValue` **Planned:** JsonReplaceIdentityConformance: every scalar same-kind pair and every different JSON-kind pair, object field and array item, fused/overflow, rollback/reopen, assert node keys, REPLACEDOLD/REPLACEDNEW and exact patch result. | partial |
| JAPI-302 | [JsonIdentityCopyIntegrationTest.java](../bundles/sirix-core/src/test/java/io/sirix/service/json/shredder/JsonIdentityCopyIntegrationTest.java) **Planned:** JsonReplacementCopyConformance: replace with a source object/array, compare keys and values, mutate source independently and verify replacement snapshot. | partial |
| JAPI-303 | [XmlSubtreeCopyTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/node/xml/XmlSubtreeCopyTest.java); [XmlSubtreeCopyPropertyTest.java](../bundles/sirix-core/src/test/java/io/sirix/property/XmlSubtreeCopyPropertyTest.java); [XmlSubtreeCopyFidelityTest.java](../bundles/sirix-core/src/test/java/io/sirix/service/xml/shredder/XmlSubtreeCopyFidelityTest.java); [XmlNodeReplacementCopyTest.java](../bundles/sirix-query/src/test/java/io/sirix/query/node/XmlNodeReplacementCopyTest.java) | partial |
