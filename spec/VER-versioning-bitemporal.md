# VER — Revisions and versioning core

Spec target: **1.0.0**. Chapter status: **Draft for adoption before the approximately
9 December 2026 freeze**. Code baseline: `13f65148b117b9c8e1858a7f1510d2f65501bad9` (17 November 2026).
[Conventions](CONV-conventions.md) define requirement status, evidence and conformance.
Existing test links are evidence inventories, not assertions that tests passed in this task.

## Scope

P0 revision numbering, timestamps, point-in-time reads, tombstones, versioning equivalence and revert, and what a vector index finds in each revision. Complete valid-time query semantics remain P1; VER-401 fixes their boundary with transaction time.

## Requirements

### VER-101 — Resource-local revision timeline

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [UberPage.java](../bundles/sirix-core/src/main/java/io/sirix/page/UberPage.java):`getRevisionNumber`; [AbstractNodeTrxImpl.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/node/AbstractNodeTrxImpl.java):`commitInternal`; [AbstractNodeTrxImpl.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/node/AbstractNodeTrxImpl.java):`rollback`
- **Verified by:** [MultipleCommitTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/node/xml/MultipleCommitTest.java); [JsonMultiRevisionTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/node/json/JsonMultiRevisionTest.java); [NodeStorageEngineWriterTruncateToRevisionIntegrationTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/page/NodeStorageEngineWriterTruncateToRevisionIntegrationTest.java) **Planned:** RevisionTimelineConformance: model commit/empty commit/rollback/revert/truncate with every versioning strategy.
- **Evidence class:** code+test (source inspection)
- **Gap/note:** Source and mapped assertions inspected; no fresh runtime conformance claim.

Revision identity MUST be resource-local and numeric, beginning at bootstrap 0. Successful commit MUST append head+1, including empty commits and commits after revert. Rollback MUST NOT append a revision. Explicit truncate may remove the suffix and later append resumes from the retained head; it is not ordinary version creation. Because a reused number denotes a different revision, a conditional-write token is scoped by the resource incarnation id of TXN-311 rather than by the revision number alone.

### VER-102 — Revision isolation and identity

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [VersioningType.java](../bundles/sirix-core/src/main/java/io/sirix/settings/VersioningType.java); [JsonNodeTrxImpl.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/node/json/JsonNodeTrxImpl.java):`updateObjectRecordValue`
- **Verified by:** [JsonModelBasedOracleTest.java](../bundles/sirix-core/src/test/java/io/sirix/property/JsonModelBasedOracleTest.java); [JsonIdentityHistoryTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/node/json/JsonIdentityHistoryTest.java); [JsonRoundTripPropertyTest.java](../bundles/sirix-core/src/test/java/io/sirix/property/JsonRoundTripPropertyTest.java) **Planned:** HistoricalIdentityConformance: same-type changes, type changes, removal, revert and cold reopen; compare serialized values and per-node history independently.
- **Evidence class:** code+test (source inspection)
- **Gap/note:** Source and mapped assertions inspected; no fresh runtime conformance claim.

A retained revision MUST identify immutable logical content independent of the versioning strategy, page-cache temperature or reopen. A node that survives a same-type value change MUST retain its node key across revisions. Node replacement semantics follow JAPI-301; a replacement MUST NOT falsely continue the replaced node’s identity history.

### VER-103 — Revision bounds and pruned targets

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [AbstractResourceSession.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/node/AbstractResourceSession.java):`assertRevisionExists`; [RevisionFileData.java](../bundles/sirix-core/src/main/java/io/sirix/io/RevisionFileData.java):`requireReadable`; [AbstractNodeTrxImpl.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/node/AbstractNodeTrxImpl.java):`revertTo`
- **Verified by:** [SparseRevisionHistoryTest.java](../bundles/sirix-core/src/test/java/io/sirix/io/SparseRevisionHistoryTest.java):`readersAndTransactionsPreserveSparseTimeline`; [BoundedRevisionLookupTest.java](../bundles/sirix-core/src/test/java/io/sirix/io/BoundedRevisionLookupTest.java)
- **Evidence class:** code+test (source inspection)
- **Gap/note:** Source and mapped assertions inspected; no fresh runtime conformance claim.

Negative or future revision requests MUST fail rather than clamp to a different revision. An explicit retained revision MUST open exactly that revision. A pruned revision MUST raise `SirixRevisionPrunedException` carrying its revision and timestamp; readers, revert, truncate and path-summary access MUST NOT substitute a nearby retained revision.

### VER-104 — Node keys are allocated once

- **Level:** MUST
- **Status:** proposed
- **Since:** 1.0
- **Code:** [StorageEngineWriterFactory.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/page/StorageEngineWriterFactory.java):`createStorageEngineWriter`; [RevisionRootPage.java](../bundles/sirix-core/src/main/java/io/sirix/page/RevisionRootPage.java):`incrementAndGetMaxNodeKeyInDocumentIndex`, `reserveKeyRangeInDocumentIndex`; [AbstractNodeTrxImpl.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/node/AbstractNodeTrxImpl.java):`revertTo`; [JsonNodeTrxImpl.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/node/json/JsonNodeTrxImpl.java):`copyNodeWithKey`, `requireUnusedNodeKey`
- **Verified by:** [CopyNodeWithUsedKeyTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/node/json/CopyNodeWithUsedKeyTest.java) (a call that names the key: at and above the frontier, after a rollback and a revert, with a commit and a flush that is due); [NodeKeyAfterRevertConformanceTest.java](../bundles/sirix-core/src/test/java/io/sirix/revert/NodeKeyAfterRevertConformanceTest.java) (JSON and XML, every versioning strategy, revert then commit, revert and insert in one commit, several reverts before one commit, cold reopen, a multi-page bulk insert in the commit of a revert, structural diff across the revert); [NodeKeyAfterRevertPropertyTest.java](../bundles/sirix-core/src/test/java/io/sirix/revert/NodeKeyAfterRevertPropertyTest.java) (seeded histories of insert, remove, update, commit, revert and rollback against a model); [NodeKeyAfterTruncateAndRevertTest.java](../bundles/sirix-core/src/test/java/io/sirix/revert/NodeKeyAfterTruncateAndRevertTest.java) (truncate followed by a revert and an insertion, every versioning strategy) **Planned:** the property for XML; a frontier assertion in the history copy of FMT-402.
- **Evidence class:** code+test (local execution; not yet passed in a default CI lane)
- **Gap/note:** The behaviour exists at this baseline and the mapped tests pass locally; they fail when the writer takes its frontier from the reverted-to revision. The requirement itself awaits the maintainer's decision. No reader verifies the monotonic frontier when it opens a revision. What a node's history and the temporal axes report across a revert is [VER-207](#ver-207--node-history-across-reverts) and [VER-208](#ver-208--temporal-axes-across-reverts).

Within one resource incarnation (FMT-209), a node key MUST be allocated at most once among committed revisions: a key that denotes a node in a committed revision MUST NOT denote a different node in any other committed revision. The node-key frontier recorded in the revision root of revision n MUST be greater than or equal to the frontier recorded in revision n-1, for every commit, including a commit that publishes a revert. A writer that stages a revert (TXN-403) MUST allocate from the frontier of the last committed revision and MUST NOT allocate from the frontier of the revision it reverts to; a commit that publishes a revert and nothing else MUST publish that frontier unchanged. A revert MUST republish every node of its target under the key the node has there: a node the revert brings back is the same node, and a node inserted after the revert is a new node with a new key. Keys allocated by a transaction that does not commit - a rollback, a revert that discards pending changes, a crash before the commit is durable - were never visible and MAY be allocated again. Truncate (TXN-404) removes the revisions above its target, resumes allocation from the retained head and draws a new incarnation id; a key that only removed revisions used MAY denote another node in the new incarnation. A history copy (FMT-402) MUST publish, for every revision, the frontier of the source revision.

A call that names the key for a node it makes (`JsonNodeTrx.copyNodeWithKey`) MUST refuse a key that is not above the frontier of the last committed revision, whatever became of the node with it. If a commit is due that would run before the call, the keys it publishes count as used, and the refusal comes before it. The refusal changes nothing and leaves the transaction usable. A removed node comes back with its key by a revert alone.

This requirement covers the node keys of the document tree. Path node keys, name keys and the identifiers an index keeps for itself - index numbers, declaration ids, and the allocation counters of the DeweyID and vector pages - are scoped to one revision: a revert republishes the values of its target, and a later revision MAY give the same value to a different path, name or declaration. Such a value MUST NOT be used as an identity across revisions, and an interface that exposes one MUST say that it is scoped to the revision.

### VER-201 — Timestamp precision and persistence

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [RevisionRootPage.java](../bundles/sirix-core/src/main/java/io/sirix/page/RevisionRootPage.java):`setCommitTimestamp`; [PageKind.java](../bundles/sirix-core/src/main/java/io/sirix/page/PageKind.java); [NodeStorageEngineWriter.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/page/NodeStorageEngineWriter.java):`assignCommitMetadata`; [IOStorage.java](../bundles/sirix-core/src/main/java/io/sirix/io/IOStorage.java):`decodeRevisionRecord`; [AbstractNodeReadOnlyTrx.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/node/AbstractNodeReadOnlyTrx.java):`getRevisionTimestamp`; [AbstractResourceSession.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/node/AbstractResourceSession.java):`getHistoryTimestampsMicros`; [RevisionIndex.java](../bundles/sirix-core/src/main/java/io/sirix/io/RevisionIndex.java):`findRevision`
- **Verified by:** [CommitTimestampPrecisionConformanceTest.java](../bundles/sirix-core/src/test/java/io/sirix/io/CommitTimestampPrecisionConformanceTest.java): commits inside one millisecond, a tie and a backwards clock step, open-by-time at an exact microsecond, a user-supplied sub-millisecond instant round-tripped across cold reopen, sub-microsecond truncation toward the past, an out-of-range instant rejected without consuming a revision, and disabled custom timestamps; [CommitTimestampsTest.java](../bundles/sirix-core/src/test/java/io/sirix/utils/CommitTimestampsTest.java) (conversion unit, truncation direction and range contract); [PathSummaryReaderTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/path/summary/PathSummaryReaderTest.java) (exact historical/current path-summary timestamps for JSON/XML and all supported backends); [CommitTimestampProbeAllocationBudgetTest.java](../bundles/sirix-core/src/test/java/io/sirix/budget/CommitTimestampProbeAllocationBudgetTest.java) (the probe conversion allocates nothing); [RevisionIndexIntegrationTest.java](../bundles/sirix-core/src/test/java/io/sirix/io/RevisionIndexIntegrationTest.java) [CommitTimestampOutputTest.java](../bundles/sirix-core/src/test/java/io/sirix/io/CommitTimestampOutputTest.java) executes all JSON serializers and XML metadata outputs; the owning [REST](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/CommitTimestampOutputTest.kt), [MCP](../bundles/sirix-mcp/src/test/java/io/sirix/mcp/CommitTimestampOutputTest.java), and [query](../bundles/sirix-query/src/test/java/io/sirix/query/function/sdb/trx/CommitTimestampOutputTest.java) tests execute public timestamp outputs for whole-second, millisecond and microsecond fixtures. **Planned:** tail-log recovery at microsecond precision.
- **Evidence class:** code+test (source inspection)
- **Gap/note:** Maintainer decisions of 17 and 21 November 2026 supersede the draft millisecond/equality contract and fix the stored unit at epoch microseconds. The unit, its truncation direction and its range check are implemented by `CommitTimestamps`, which every write and read site of the timestamp word now uses; the unchanged 64-bit field spans roughly ±292,000 years in microseconds, so the range check rejects only instants far outside any revision timeline. `getHistoryTimestampsMicros` replaces the millisecond accessor name outright, so no caller can reinterpret the unit silently. Because 1.0 has exactly one format, FMT-401 refuses unsupported format versions and no millisecond-store conversion path exists; [FMT-402](FMT-disk-format.md#fmt-402--history-preserving-export-and-import) owns historical-import coverage and remaining gaps. Status stays `partial` rather than `enforced` until a passing default-lane result is attributed to it (CONV-102).

The stored commit timestamp MUST be a signed count of microseconds since the epoch in the existing 64-bit timestamp field; the 1.0 format defines no other commit-timestamp unit, and the engine MUST NOT read or write a millisecond-based store. Converting a supplied `Instant` to that value MUST truncate toward the past to a whole microsecond, and an instant whose microsecond value does not fit a signed 64-bit field MUST be rejected with an explicit error rather than wrapped or saturated. Commit timestamps MUST preserve the strictly increasing values required by TXN-310, including successive commits separated by only one microsecond. Persistence, revision-directory recovery, index lookup and public timestamp round trips MUST preserve every stored microsecond and MUST NOT collapse those values to milliseconds: an `Instant` read back through the public API MUST equal the stored microsecond value exactly, and any timestamp the API exposes as a 64-bit number MUST use the same microsecond unit. Public ISO timestamp text MUST retain ISO_INSTANT formatting: whole seconds omit fractions, millisecond-aligned values use three fractional digits, and other microsecond values use six fractional digits (for example `2021-03-04T05:06:07Z`, `2021-03-04T05:06:07.123Z`, and `2021-03-04T05:06:07.123456Z`). Disabled custom timestamp use MUST fail explicitly; a custom-timestamp facility MUST NOT bypass the strict commit-timestamp invariant.

### VER-202 — Point-in-time floor

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [AbstractResourceSession.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/node/AbstractResourceSession.java):`getRevisionNumber`; [RevisionIndex.java](../bundles/sirix-core/src/main/java/io/sirix/io/RevisionIndex.java):`findRevision`
- **Verified by:** [CommitTimestampPrecisionConformanceTest.java](../bundles/sirix-core/src/test/java/io/sirix/io/CommitTimestampPrecisionConformanceTest.java):`openByTimeSelectsTheRevisionOfAnExactMicrosecond`; [RevisionIndexTest.java](../bundles/sirix-core/src/test/java/io/sirix/io/RevisionIndexTest.java); [RevisionIndexIntegrationTest.java](../bundles/sirix-core/src/test/java/io/sirix/io/RevisionIndexIntegrationTest.java); [SparseRevisionHistoryTest.java](../bundles/sirix-core/src/test/java/io/sirix/io/SparseRevisionHistoryTest.java) **Planned:** UniqueTimestampFloorConformance: exact and between-commit instants at microsecond separation, before-first/after-last, appended tail, cold rebuild and pruned timeline positions.
- **Evidence class:** code+test (source inspection)
- **Gap/note:** Both lookup overloads now convert the probe instant with `CommitTimestamps.toEpochMicros` and compare against stored microseconds, and the mapped conformance test asserts selection at an exact microsecond and one microsecond either side of it. The pruned-selection and cold-rebuild positions keep their existing sparse-history evidence.

getRevisionNumber(t) MUST select the unique revision with the greatest commit timestamp not after t, with before-first requests returning bootstrap 0 and after-last requests returning the head. The comparison MUST be performed at the microsecond resolution of VER-201, with the requested instant truncated toward the past, so an instant naming a stored commit microsecond exactly selects that revision and a sub-microsecond remainder never selects a later one. Strictly increasing timestamps under TXN-310 eliminate ties. A timestamp whose selected revision is pruned MUST still resolve to that revision number; opening its content MUST fail as pruned rather than move backwards.

### VER-203 — Ceiling-bounded point-in-time lookup

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [AbstractResourceSession.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/node/AbstractResourceSession.java):`getRevisionNumber`
- **Verified by:** [BoundedRevisionLookupTest.java](../bundles/sirix-core/src/test/java/io/sirix/io/BoundedRevisionLookupTest.java):`boundedLookupSeparatesMicrosecondNeighboursBeforeAndAfterReopen`; [SparseRevisionHistoryTest.java](../bundles/sirix-core/src/test/java/io/sirix/io/SparseRevisionHistoryTest.java); [CommitTimestampPrecisionConformanceTest.java](../bundles/sirix-core/src/test/java/io/sirix/io/CommitTimestampPrecisionConformanceTest.java):`openByTimeSelectsTheRevisionOfAnExactMicrosecond`
- **Evidence class:** code+test (source inspection)
- **Gap/note:** The ceiling search now reads `RevisionIndex.getTimestampMicros` and compares the probe in the same unit. Its mapped test commits two revisions per millisecond, one microsecond apart, and asserts that the bounded and unbounded overloads agree on each of them; a millisecond store could answer either.

The ceiling overload MUST reject an invalid numeric ceiling and MUST never return a revision above it. Within the ceiling it MUST select the highest revision whose timestamp is not after t, returning 0 when none qualify. A pruned ceiling remains a timeline position; content readability is checked separately. Both timestamp overloads MUST preserve VER-201 precision and MUST compare at the same microsecond resolution, so the two overloads agree on every instant at or below the ceiling.

### VER-204 — Unique timestamp resolution

- **Level:** MUST
- **Status:** designed
- **Since:** 1.0
- **Code:** [RevisionIndex.java](../bundles/sirix-core/src/main/java/io/sirix/io/RevisionIndex.java):`findRevision`; [AbstractResourceSession.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/node/AbstractResourceSession.java):`binarySearchLegacy`; [AbstractResourceSession.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/node/AbstractResourceSession.java):`getRevisionNumber`; [RevisionInfo.java](../bundles/sirix-core/src/main/java/io/sirix/api/RevisionInfo.java):`getRevisionTimestamp`
- **Verified by:** [RevisionIndexTest.java](../bundles/sirix-core/src/test/java/io/sirix/io/RevisionIndexTest.java) **Planned:** StrictTimestampLookupConformance: constant/regressing live clocks; imported equal/decreasing/increasing sequences and cascades; exact/between-timestamp floor lookup for adjusted times, separate original metadata queries, search threshold/tail/cold-rebuild and both overloads; independent strict-sequence oracle with the stated four-revision example.
- **Evidence class:** code+test (source inspection); decided target has unverified implementation gaps
- **Gap/note:** Maintainer decision 010 closes the historical-import interaction. Live commits now generate strictly increasing effective timestamps in the microsecond unit of VER-201, which is what makes the one-microsecond adjustment representable, so a supplied tie or regression is adjusted rather than rejected and no equal-timestamp lookup remains for a small-index binarySearch to resolve arbitrarily. Historical-import evidence and remaining gaps are owned by [FMT-402](FMT-disk-format.md#fmt-402--history-preserving-export-and-import).

Each resource timeline, including imported history, MUST have strictly increasing effective commit timestamps under TXN-310. Equal or backwards effective timestamps MUST NOT occur. Open-by-timestamp MUST resolve to exactly one revision under VER-202 or VER-203, independent of index size, search strategy, appended-tail state or cold reconstruction. Import MUST preserve already-increasing source timestamps and adjust only ties/regressions to the preceding effective timestamp plus 1 microsecond; each adjusted original MUST remain queryable as revision metadata. Original metadata timestamps MUST NOT participate in revision selection or reintroduce lookup ties. For example, source timestamps [1000, 1000, 999, 1005] microseconds MUST import as [1000, 1001, 1002, 1005], retaining the original 1000 and 999 on the adjusted revisions. A pruned selected revision MUST fail explicitly rather than choose another revision.

### VER-205 — History metadata

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [AbstractResourceSession.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/node/AbstractResourceSession.java):`getHistory`; [AbstractResourceSession.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/node/AbstractResourceSession.java):`getHistoryTimestampsMicros`
- **Verified by:** [SparseRevisionHistoryTest.java](../bundles/sirix-core/src/test/java/io/sirix/io/SparseRevisionHistoryTest.java); [RevertHandlerTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/RevertHandlerTest.kt):`restoresJsonAndXmlAndPreservesHistoryAfterColdReopen` **Planned:** HistoryMetadataConformance: range/limit/invalid bounds, author/message escaping, microsecond-separated timestamps and tombstones; adjusted imports expose original and effective timestamps separately after cold reopen and backup/restore; timestamp-only history matches effective full-history values.
- **Evidence class:** code+test (source inspection)
- **Gap/note:** RevisionInfo exposes one effective revision timestamp, author and message, and the timestamp-only accessor is now `getHistoryTimestampsMicros`, reporting the epoch microseconds of VER-201. Separate queryable original import timestamp metadata is absent; its exact field/wire/API representation is deferred implementation work.

History MUST be returned newest-first over its requested revision range and preserve committed author, message and effective commit timestamp. For an imported revision whose timestamp was adjusted under FMT-402, history/metadata querying MUST also expose the original source timestamp distinctly from the effective timestamp. Original metadata MUST survive persistence, backup/restore and cold reopen. Timestamp-only history MUST use effective timestamps, expose them as epoch microseconds in the unit of VER-201 through an accessor whose name states that unit (`getHistoryTimestampsMicros`), and preserve the timeline positions of pruned revisions. The previous millisecond accessor name MUST NOT remain, so every caller fails to compile rather than silently reinterpreting the unit. Full metadata/content access to a pruned revision MUST fail explicitly instead of manufacturing a revision root.

### VER-209 — Commit metadata belongs to its own revision

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [NodeStorageEngineWriter.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/page/NodeStorageEngineWriter.java):`assignCommitMetadata`; [RevisionRootPage.java](../bundles/sirix-core/src/main/java/io/sirix/page/RevisionRootPage.java)
- **Verified by:** [CommitMetadataConformanceTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/CommitMetadataConformanceTest.java) (JSON and XML, every versioning type, cold reopen, automatic commits, revert, truncate, a failed attempt, bytes per commit); [CommitMetadataPropertyTest.java](../bundles/sirix-core/src/test/java/io/sirix/property/CommitMetadataPropertyTest.java) (random commits, reverts, truncates, users and reopens against a list as the model); [CommitMessageFunctionTest.java](../bundles/sirix-query/src/test/java/io/sirix/query/function/sdb/trx/CommitMessageFunctionTest.java); [ToolHandlersIntegrationTest.java](../bundles/sirix-mcp/src/test/java/io/sirix/mcp/ToolHandlersIntegrationTest.java); [RevertHandlerTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/RevertHandlerTest.kt)
- **Evidence class:** code+test (local execution)
- **Gap/note:** The clause on automatic commits states what the engine did before: it labels them `autoCommit`. Stores written before this requirement keep the copied messages they hold; no reader can tell a copied message from a repeated one.

The commit message, the author and the commit timestamp of a revision MUST describe the commit that
published it, and MUST NOT be taken from the revision its content started from. That holds for a
revision on top of the head, for one that publishes a revert, and for the first one after a truncate.

- A commit without a message MUST have none: every interface reports it as absent, or in the form
  that interface uses for an absent message. An empty message is a message and stays distinct from
  none in the Java API.
- The author MUST be the user of the session that committed.
- An automatic commit MUST carry the message `autoCommit`, and a later explicit commit of the same
  transaction MUST NOT inherit it.
- A commit attempt that failed before publication MUST NOT leave its message to the retry.
- A revision without a message MUST NOT store another revision's message: the bytes of that message
  MUST NOT occur in what such a commit writes. The number of bytes it writes MUST NOT depend on the
  length of its predecessor's message, except for the numbers of places in the file, which a page
  stores in as many bytes as the number needs (FMT-228): fewer than 64 bytes.

The last-revert revision of FMT-209 is state of the resource and not metadata of one commit, so later
revisions carry it forward. A revision committed before this requirement was implemented keeps the
message it stored, because no commit overwrites data.

### VER-206 — Last-modified revision stamping

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [NodeDelegate.java](../bundles/sirix-core/src/main/java/io/sirix/node/delegates/NodeDelegate.java):`setLastModifiedRevision`; [NodeKind.java](../bundles/sirix-core/src/main/java/io/sirix/node/NodeKind.java); [JsonNodeFactoryImpl.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/node/json/JsonNodeFactoryImpl.java); [JsonNodeTrxImpl.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/node/json/JsonNodeTrxImpl.java):`adaptForInsert`; [JsonNodeTrxImpl.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/node/json/JsonNodeTrxImpl.java):`adaptForRemove`; [JsonNodeTrxImpl.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/node/json/JsonNodeTrxImpl.java):`adaptForMove`; [XmlNodeTrxImpl.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/node/xml/XmlNodeTrxImpl.java)
- **Verified by:** [NodeRevisionTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/node/NodeRevisionTest.java), [NodeRevisionPropertyTest.java](../bundles/sirix-core/src/test/java/io/sirix/service/json/serialize/NodeRevisionPropertyTest.java), [JsonIdentityImportTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/node/json/JsonIdentityImportTest.java).
- **Evidence class:** code+test (CI verification pending)
- **Gap/note:** Conditional verdicts with both hash modes and the subtree scan remain under TXN-311.

In JSON and XML, the first semantic mutation of a surviving ordinary node record in a writing revision N MUST copy its last-modified revision into its previous revision and set its last-modified revision to N.
Further mutations in N MUST leave that pair alone, even if they undo an earlier edit.
A newly allocated record MUST start at (N, -1), including revision 1 and records edited before their first commit.
Synthetic document node key 0 is excluded: its base getters return zero and it has no modification chain. Its compact bytes and slotted zero placeholders MUST remain unchanged; ordinary root elements and objects are included. RevisionRootPage retains resource snapshot information.
A predecessor other than -1 MUST be strictly earlier than the last modification.
The same pair MUST be readable after commit and cold reopen, independently of `storeNodeHistory`.

Value changes, renames, changes of parent, left/right sibling or first/last child, and changes in direct child membership or order MUST stamp the affected records.
This includes the moved node, its old and new parents and relinked neighbours, even for an interior edit with child counts off.
Inserting or removing an XML attribute or namespace MUST stamp its owner.
Changing a retained attribute or namespace MUST stamp that record.
A replacement retaining the key continues its chain.
Deletion leaves no live record and a fresh replacement key starts a separate chain.
Reads, empty commits and derived bookkeeping alone (hashes, path keys, child and descendant counts) MUST NOT stamp a node.
A rollback discards its changes along with the records.
Revert preserves the restored snapshot's pairs (TXN-311 separately checks the revert boundary).

Ordinary inserts, subtree copies, bulk loads and intermediate import commits follow the same rules.
Identity replay MUST preserve source pairs in destination revision numbers.
For a copied suffix, live records already present start at destination revision 1 and earlier predecessors become -1. Document-node replay preserves the existing zero semantics.
Stamping MUST use the writable record directly, without a per-record allocation or history lookup.

For a page-bound record, updating either revision field without changing its encoded width
MUST reuse its existing page-heap space. [LeafRevisionRepresentationTest](../bundles/sirix-core/src/test/java/io/sirix/node/LeafRevisionRepresentationTest.java) checks this work
budget for boolean, null and namespace records with and without Dewey IDs, alongside exact
values through widening, shrinking and materialization.

### VER-207 — Node history across reverts

- **Level:** MUST
- **Status:** proposed
- **Since:** 1.0
- **Code:** [RecordRevisionsLookup.java](../bundles/sirix-core/src/main/java/io/sirix/axis/temporal/RecordRevisionsLookup.java):`revisionsFor`; [RevertLineage.java](../bundles/sirix-core/src/main/java/io/sirix/axis/temporal/RevertLineage.java):`complete`; [AbstractResourceSession.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/node/AbstractResourceSession.java):`getRecordChangeRevisions`, `scanRecordHistory`, `scanValueRuns`; [PreparedLongReader.java](../bundles/sirix-core/src/main/java/io/sirix/page/pax/PreparedLongReader.java):`bindPage`; [RevisionReferencesNode.java](../bundles/sirix-core/src/main/java/io/sirix/node/RevisionReferencesNode.java):`addRevision`; [InternalResourceSession.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/node/InternalResourceSession.java):`storesNodeHistory`; [XmlResourceSessionImpl.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/node/xml/XmlResourceSessionImpl.java):`storesNodeHistory`; [ItemHistory.java](../bundles/sirix-query/src/main/java/io/sirix/query/function/sdb/trx/ItemHistory.java); [RecordStampHistory.java](../bundles/sirix-query/src/main/java/io/sirix/query/function/sdb/trx/RecordStampHistory.java):`olderThan`
- **Verified by:** [NodeHistoryAfterRevertTest.java](../bundles/sirix-core/src/test/java/io/sirix/revert/NodeHistoryAfterRevertTest.java) (the smallest case); [NodeHistoryAcrossRevertsConformanceTest.java](../bundles/sirix-core/src/test/java/io/sirix/revert/NodeHistoryAcrossRevertsConformanceTest.java) (JSON, every versioning strategy: one and several reverts, a revert that takes a node away and one that brings it back, a revert and an edit in one commit, a revert to a revision before the node, two writes of one node in one commit, cold reopen, the three session readers and the prepared long reader; XML: no stored list, scans visit every revision that holds the node); [NodeHistoryAcrossRevertsPropertyTest.java](../bundles/sirix-core/src/test/java/io/sirix/revert/NodeHistoryAcrossRevertsPropertyTest.java) (jqwik: random insert, update, delete, revert and commit against a brute-force walk over all revisions, with reopen and history copy); [NodeHistoryReadWorkBudgetTest.java](../bundles/sirix-core/src/test/java/io/sirix/budget/NodeHistoryReadWorkBudgetTest.java) (the cost rule, page reads) and [NodeHistoryReadAllocationBudgetTest.java](../bundles/sirix-core/src/test/java/io/sirix/budget/NodeHistoryReadAllocationBudgetTest.java) (the cost rule, allocation, in `:sirix-core:zeroAllocationBudgetTest`); [HistoryAfterRevertQueryTest.java](../bundles/sirix-query/src/test/java/io/sirix/query/function/jn/temporal/HistoryAfterRevertQueryTest.java) (`sdb:item-history`, `jn:first-existing` and `jn:last-existing`, with and without a stored list); [RevertReplayModelPropertyTest.java](../bundles/sirix-core/src/test/java/io/sirix/revert/RevertReplayModelPropertyTest.java) (jqwik: JSON and XML histories with subtree removals, reverts, rollbacks and truncations against a model that replays every commit, windows 1, 3 and 8); [ItemHistoryAcrossRevertsPropertyTest.java](../bundles/sirix-query/src/test/java/io/sirix/query/function/sdb/trx/ItemHistoryAcrossRevertsPropertyTest.java) and [RevertLineageTest.java](../bundles/sirix-core/src/test/java/io/sirix/axis/temporal/RevertLineageTest.java) (a read of one key holds two readers over ten reverts, and reads no revert of a resource without a stored list); [RecordStampHistoryTest.java](../bundles/sirix-query/src/test/java/io/sirix/query/function/sdb/trx/RecordStampHistoryTest.java) (`sdb:item-history` without a stored list, JSON and XML, and what it opens)
- **Evidence class:** code+test (local execution; not yet passed in a default CI lane)
- **Gap/note:** XML stores no node history at this baseline: `XmlNodeTrxImpl` never writes the record-to-revisions index, whatever `storeNodeHistory` says, so an XML resource is read as one without a stored list. Recording it is a writer change without a format change and is open. Without a stored list `sdb:item-history` names a revision by the last-modified stamp of the record, which a change of a neighbour or a child also sets, and it returns the newest state in the revision it reads at; both are as before this requirement. A history copy that starts after source revision 1 (TXN-406) numbers the stamps of older states as its first revision, so `sdb:item-history` on such a copy without a stored list can omit revisions, with and without a revert. The requirement awaits the maintainer's decision.

The *history* of node key k at revision n is the ascending list, without repeats, of the revisions m with 1 <= m <= n in which k *changed*. k changed in m when one of the following holds:

- k exists in m and does not exist in m-1: it was created, or a revert published in m brought it back;
- k exists in m-1 and does not exist in m: it was removed, or a revert published in m took it away;
- k exists in both and its own name or value in m comes from another write than the one it shows in m-1: a write committed in m, or a revert published in m that republished an older write.

A change of a child, a sibling or an ancestor is not a change of k. A revert that leaves k as m-1 has it is not a change of k, and neither is a revert between two revisions that both lack k. Revision 0 holds no node. A revision appears once however often its commit wrote k. A key allocated and removed inside one commit exists in no revision; its history is empty or names that one revision.

Every interface that reports the history of a node or reads through it MUST use this list for the revision it reads at, also after one or several reverts: `ResourceSession.getRecordChangeRevisions`, `scanRecordHistory` and `scanValueRuns` (the newest revision), `RecordRevisionsLookup.revisionsFor` (the reader's revision), the histories a `PreparedLongReader` binds, `sdb:item-history` and `jn:last-existing`. The list MUST be the same after a cold reopen, with every versioning strategy, and in a history copy in the revision numbers of the copy (TXN-406).

The record-to-revisions entry stored in revision n is not this list once a revert was published at or before n. A revert republishes the entries of its target, so the stored entry names the writes on the line of commits that n descends from and omits the revisions between a revert's target and the revert, and the revert itself. A reader MUST complete it from the last-revert revision of the revision roots (FMT-209) and MUST NOT report the stored entry as the history in that case. No stored byte changes for this.

Cost. When the revision root of n carries no last-revert revision, a history read MUST do the work of one record-to-revisions lookup: no further page read and no object allocated beyond that lookup's own, and it MAY return the array of the stored record itself. Otherwise the read MAY cost, for each revert at or before n that the node is older than, one revision root, one record-to-revisions lookup and two document-record lookups. A node is not older than a revert when its stored entry begins in the commit of that revert or later: the first entry is the revision that created it, so no older revision held it. A read MUST end there, so the history of a node created after the last revert at or before n costs one lookup, as without a revert, and needs no older revision. A history read MUST close every reader it opened before it returns, and the read of one key MUST NOT hold more than two of them at a time, however many reverts there are; a reader that binds many keys of one revision MAY share those readers among the keys and MUST close them when it has bound them.

A resource that stores no node history - `storeNodeHistory` off, or a writer that records none - has no stored list: `getRecordChangeRevisions` returns the empty array, `revisionsFor` returns no list, and `scanRecordHistory` and `scanValueRuns` MUST visit every revision in which the node exists. `sdb:item-history` then follows the record itself, whose last-modified and previous revision (VER-206) name the commits that wrote it: it MUST return k in the newest revision at or before the one it reads at that holds k, which stands for the change that led to the state it shows, and in every revision before that change that holds k and in which k was created, its record was written, or a revert replaced its record by another one or brought it back. A revert that leaves the record as the revision before it has it is not listed. Without a revert it MUST open the revisions it returns and no other, apart from newer ones without k.

First revision. The first entry of a stored record-to-revisions entry is the first revision that holds k, also after a revert, because k is created once (VER-104). A reader that needs only this revision (`jn:first-existing`, the start of an all-time axis) MUST do the work of one record-to-revisions lookup, with and without a revert.

Last revision. `jn:last-existing` MUST answer from the revision it reads at when that revision holds k, without reading the history of k: neither the number of reverts nor a pruned older revision matters to such an answer. Only when that revision lacks k does it read the history, whose last entry is the revision that took k away.

Pruned revisions. A history read that needs a pruned revision to complete a list (VER-303) MUST fail with `SirixRevisionPrunedException` and MUST NOT report an incomplete list. A `PreparedLongReader` MUST read such a node exactly, revision by revision, instead. It MUST keep the prepared history of every other node it binds whose history needs no pruned revision, whatever the order of the keys, and it MUST ask for a pruned revision once for the keys it binds together, not once for each of them.

### VER-208 — Temporal axes across reverts

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [RecordRevisionsLookup.java](../bundles/sirix-core/src/main/java/io/sirix/axis/temporal/RecordRevisionsLookup.java):`firstRevisionOf`; [RevertRevisions.java](../bundles/sirix-core/src/main/java/io/sirix/axis/temporal/RevertRevisions.java):`nextAfter`; [AllTimeAxis.java](../bundles/sirix-core/src/main/java/io/sirix/axis/temporal/AllTimeAxis.java); [FutureAxis.java](../bundles/sirix-core/src/main/java/io/sirix/axis/temporal/FutureAxis.java); [PastAxis.java](../bundles/sirix-core/src/main/java/io/sirix/axis/temporal/PastAxis.java); [PrefetchedAllTimeAxis.java](../bundles/sirix-core/src/main/java/io/sirix/axis/temporal/PrefetchedAllTimeAxis.java); [PrefetchedFutureAxis.java](../bundles/sirix-core/src/main/java/io/sirix/axis/temporal/PrefetchedFutureAxis.java); [PrefetchedPastAxis.java](../bundles/sirix-core/src/main/java/io/sirix/axis/temporal/PrefetchedPastAxis.java)
- **Verified by:** [NodeHistoryAfterRevertTest.java](../bundles/sirix-core/src/test/java/io/sirix/revert/NodeHistoryAfterRevertTest.java) (the smallest case); [TemporalAxesAcrossRevertsConformanceTest.java](../bundles/sirix-core/src/test/java/io/sirix/revert/TemporalAxesAcrossRevertsConformanceTest.java) (JSON and XML, every versioning strategy, the six ranged axes and the four single-revision axes: a node taken away and brought back, several gaps, a node created by the commit of a revert, a revision bound below the head, cold reopen; the revisions an axis opens without a revert); [NodeHistoryAcrossRevertsPropertyTest.java](../bundles/sirix-core/src/test/java/io/sirix/revert/NodeHistoryAcrossRevertsPropertyTest.java) (every axis against a brute-force walk); [NodeHistoryReadWorkBudgetTest.java](../bundles/sirix-core/src/test/java/io/sirix/budget/NodeHistoryReadWorkBudgetTest.java) (the cost rule); [HistoryAfterRevertQueryTest.java](../bundles/sirix-query/src/test/java/io/sirix/query/function/jn/temporal/HistoryAfterRevertQueryTest.java) (`jn:all-times`, `jn:future`, `jn:past`); [RevertReplayModelPropertyTest.java](../bundles/sirix-core/src/test/java/io/sirix/revert/RevertReplayModelPropertyTest.java) (every axis against the model); [RevertRevisionsTest.java](../bundles/sirix-core/src/test/java/io/sirix/axis/temporal/RevertRevisionsTest.java) (each revert root is read once per walk, also when the bound grows while the walk runs)
- **Evidence class:** code+test (local execution; not yet passed in a default CI lane)
- **Gap/note:** Decided by the maintainer on 2026-12-24: all-time, past and future queries include every revision in which the record exists, also after a revert. This replaces the rule of 2026-11-16, under which [TEMPORAL_FUNCTIONS_SPEC.md](../docs/TEMPORAL_FUNCTIONS_SPEC.md) said that `jn:past`, `jn:future` and `jn:all-times` stop at the first revision without the node and `TemporalNavigationTest` pinned that on a history with a revert; both now state this requirement. A past axis that enters a gap opens every revision of the gap, because a removal may end the node's presence at any revision; a stored history (VER-207) could name the next revision to open and is not used for that.

A temporal axis over node k MUST yield exactly the revisions of its range in which k exists, in the order of its direction. The ranges are: all-time, 1 to the bound; future, the revisions after the start revision up to the bound, with or without the start; past, the revisions before the start revision down to 1, with or without the start; next, previous, first and last, the single revision after the start, before the start, revision 1 and the newest revision. The bound is the newest revision, or the revision the caller names.

A *gap* is a run of revisions without k between two revisions with k. Within one resource incarnation a key is allocated once (VER-104), so only a revert opens or closes a gap: k can come back only in a revision that published a revert, and a past axis can find k below a revision without it only when the revision above the gap published a revert. A gap MUST NOT end an axis. This holds for JSON and XML and for the prefetching axes.

Cost. In a resource whose store features announce no last-revert entry (FMT-205, FMT-209), a ranged axis MUST open the revisions it opened before this requirement and read no further page: a future or all-time axis ends at the first revision without k after one with k. Otherwise, at such a revision, a future or all-time axis continues at the next revision that published a revert. It MAY read one revision root for each revert up to its bound to find them, and MUST NOT read them again for a later gap of the same walk. A past axis ends at a revision without k whose node-key frontier lies below k, which the root of that revision tells: k was not allocated yet, so no older revision can hold it (VER-104). Without a revert that is the first revision without k. An axis MUST close every read transaction it opened and did not yield, at the latest when it reports its end or when a failure ends the walk, also a failure while it looks for the next revert or the frontier (QRY-804); the caller closes the yielded ones.

### VER-301 — Versioning-strategy equivalence

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [VersioningType.java](../bundles/sirix-core/src/main/java/io/sirix/settings/VersioningType.java):`combineRecordPages`; [VersioningType.java](../bundles/sirix-core/src/main/java/io/sirix/settings/VersioningType.java):`combineRecordPagesForModification`; [JsonNodeTrxImpl.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/node/json/JsonNodeTrxImpl.java):`setObjectKeyName`; [KeyValueLeafPage.java](../bundles/sirix-core/src/main/java/io/sirix/page/KeyValueLeafPage.java):`copySlotFromPage`; [KeyValueLeafPage.java](../bundles/sirix-core/src/main/java/io/sirix/page/KeyValueLeafPage.java):`compressStringValues`; [KeyValueLeafPage.java](../bundles/sirix-core/src/main/java/io/sirix/page/KeyValueLeafPage.java):`setRecord`; [JsonDiffSerializer.java](../bundles/sirix-core/src/main/java/io/sirix/diff/JsonDiffSerializer.java):`positionOf`; [JsonDiffSerializer.java](../bundles/sirix-core/src/main/java/io/sirix/diff/JsonDiffSerializer.java):`resolveArrayPositions`
- **Verified by:** [VersioningTest.java](../bundles/sirix-core/src/test/java/io/sirix/settings/VersioningTest.java); [ProjectionSideReferenceVersioningMatrixTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/projection/ProjectionSideReferenceVersioningMatrixTest.java); [JsonDiffOverflowVersioningTest.java](../bundles/sirix-core/src/test/java/io/sirix/diff/JsonDiffOverflowVersioningTest.java); [VersioningTypeFsstMetadataCopyTest.java](../bundles/sirix-core/src/test/java/io/sirix/settings/VersioningTypeFsstMetadataCopyTest.java); [FusedMemberRenameTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/node/json/FusedMemberRenameTest.java) and [FusedArrayRenameQueryTest.java](../bundles/sirix-query/src/test/java/io/sirix/query/scan/FusedArrayRenameQueryTest.java) cover retained member renames, including successive edits in one transaction; `recordsThatOutgrowTheirPageTogetherAreKept` and `stringsThatFitOnlyWhileCompressedAreKept` in [RestoreWindowConformanceTest.java](../bundles/sirix-core/src/test/java/io/sirix/settings/RestoreWindowConformanceTest.java) cover records that leave a combined page, and [SlotCopyRefusalTest.java](../bundles/sirix-core/src/test/java/io/sirix/page/SlotCopyRefusalTest.java) a record that is missing; [StringCompressionKeepsRecordsTest.java](../bundles/sirix-core/src/test/java/io/sirix/page/StringCompressionKeepsRecordsTest.java) covers pages whose strings are compressed when they are written, and `aMissingElementLeavesThePositionsBehindItOpen` and `aMissingElementBetweenTwoArraysLeavesThePositionsAboveItOpen` in [JsonDiffSerializerArrayPositionTest.java](../bundles/sirix-core/src/test/java/io/sirix/diff/JsonDiffSerializerArrayPositionTest.java) a resource that lacks a record, as a sibling and as an ancestor, whose cost `elementsBehindAMissingOneCostOneWalkTogether` and `elementsBehindAMissingOneCostOneWalkTogetherWithIngestHints` in [JsonDiffArrayPositionWorkBudgetTest.java](../bundles/sirix-core/src/test/java/io/sirix/budget/JsonDiffArrayPositionWorkBudgetTest.java) bound without and with the ordinals an ingesting commit hands over. **Planned:** VersioningDifferentialConformance: independent tree model, identical seeded stream under all four strategies and both persistent backends; compare every revision after reopen, not only current head.
- **Evidence class:** code+test (source inspection and local rename regression runs)
- **Gap/note:** The rename regressions exercise all four strategies. General seeded differential conformance remains planned.

FULL, INCREMENTAL, DIFFERENTIAL and SLIDING_SNAPSHOT MUST produce the same logical retained revisions for the same operation stream and settings. Fragment reconstruction MUST include overflow values, deletions, side references, dictionaries and compression metadata; a page boundary or fragment-window transition MUST NOT change content.

Combining the fragments of a record page can leave less room than each fragment had: strings are
decompressed, and records that each fitted no longer fit together. A record that then has to leave the
page MUST be stored outside it, and every page written from the combined one MUST name it there,
whether the commit or an earlier flush writes the page, and whether or not the transaction changed
that record. Writing a page MUST fail if a record it has to keep is in neither place.

Writing a page compresses its strings when the resource uses string compression. That MUST NOT change
what the page holds: every record keeps its value and its DeweyID. A string for whose compressed copy
the page has no room MUST stay in it uncompressed, and so MUST a string whose record is too long for a
page even then. A record that moves to a page with another symbol
table, or with none, as a rename does, MUST NOT take along bytes that only its former table can read.

A resource written before these rules were kept can lack records that their siblings or their
descendants still name. Its other nodes MUST stay readable and writable. The update log of such a
commit MUST leave the position of an array element open, as `[]`, when the elements before it cannot
be counted. It MUST leave it open in the same way on the level of an ancestor that the revision names
but does not hold, and on every level above that one. A position MUST NOT be taken from a level other
than the one it names.
An element appended to such an array carries the position that the child count of the array gives. That
count still includes the elements the revision does not hold.

A DIFFERENTIAL record page between full dumps MUST retain the same full base and publish a
cumulative delta. A sparse edit MUST NOT add a store feature requirement.
An edit of one scalar MUST NOT copy unrelated slots from the full base into
the delta. A full dump MUST be self-contained. Reopening any retained revision must reproduce
its values, including changes made earlier in the interval. See
[DifferentialPageHistoryTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/page/DifferentialPageHistoryTest.java).

Renaming a JSON object member preserves its node key, value and descendants in the new revision.
The operation stream may rename several records or edit a sibling before the rename in the same
transaction. Each retained revision must still expose its own member names and values (VER-102).

A read-only pin may follow an earlier retained revision's own document root and tree height
within its snapshot ceiling. [DocumentLongColumn](../bundles/sirix-core/src/main/java/io/sirix/page/pax/DocumentLongColumn.java)
may return detached slot/value pairs from the newest checksummed fragment only if a single
integer tag covers every occupied slot in order. Unsupported, incomplete or misaligned columns
require ordinary reconstruction. An omitted slot does not imply deletion. A failed read clears
all previous results. [DocumentLongColumnTest](../bundles/sirix-core/src/test/java/io/sirix/page/pax/DocumentLongColumnTest.java)
compares historical columns with ordinary snapshot reads in non-monotonic revision order.

A prepared integer reader MUST respect the pin's ceiling and the requested revision's visibility.
Exact mode MUST resolve an omitted slot through ordinary reconstruction: from the caller's pin
itself at the pinned revision, and from a snapshot released before the read returns for any
earlier revision. Missing nodes and
nonintegral values MUST invalidate the previous result. For explicitly bound permanent integer
members of one name and path, a caller guaranteeing value-only edits and complete change lists
may additionally reuse values at their last visible change. The reader MUST use the requested
snapshot when no usable history fits its primitive payload budget. A mixed fragment is eligible
only when the matching name slots align with the numeric group. See
[PreparedLongReaderTest](../bundles/sirix-core/src/test/java/io/sirix/page/pax/PreparedLongReaderTest.java).

The optional FileChannel window (`-Dsirix.filechannel.revisionRootWindow=true`) reads up to
2,304 preceding bytes by default and a 512-byte prefix at the root. The mode is resolved once per
storage and carried by each reader it creates, so a reader with the window off MUST NOT compute a
look-behind at all and MUST fetch nothing but the length header and the root body. Speculative
bytes MUST NOT select a page, weaken checksum verification, hide truncation or change the on-disk
format.

- **Verified by:** [RevisionRootWindowTest.java](../bundles/sirix-core/src/test/java/io/sirix/io/filechannel/RevisionRootWindowTest.java),
  which reads every retained root through `readRevisionRootPage` with the window on and compares it
  with the ordinary read, and measures what each mode fetches at the storage/reader boundary against
  the published revision offsets and the root's own length header.

FileChannel may opt into a single revision-directory pass with
`-Dsirix.filechannel.compactRevisionIndex=true`. Opening MUST retain validated root hashes
alongside the existing offsets. Missing hashes, including appended records, MUST use normal
record lookup. Truncation MUST discard the old checksum suffix. Pruned roots remain unreadable.
With the root window enabled, adjacent live offsets may extend the look-behind to 16 KiB; without
them it stays at the default. Speculative bytes MUST NOT change record selection, length checks or
checksum verification.

A prepared JSON scalar reader MUST use the requested snapshot for arbitrary node keys and
edits, including deletion and replacement. It MUST distinguish JSON null from absence, preserve
numeric types and text, reject unreadable snapshots even on reuse, and release owned readers
on close without closing the caller's pin. No change list or stable field assumption is required.

### VER-302 — Restore window is not retention

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [ResourceConfiguration.java](../bundles/sirix-core/src/main/java/io/sirix/access/ResourceConfiguration.java):`maxNumberOfRevisionsToRestore`; [VersioningType.java](../bundles/sirix-core/src/main/java/io/sirix/settings/VersioningType.java)
- **Verified by:** [VersioningTest.java](../bundles/sirix-core/src/test/java/io/sirix/settings/VersioningTest.java); [HOTMultiRevisionFragmentChainTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/hot/HOTMultiRevisionFragmentChainTest.java); [RestoreWindowConformanceTest.java](../bundles/sirix-core/src/test/java/io/sirix/settings/RestoreWindowConformanceTest.java); [RestoreWindowPropertyTest.java](../bundles/sirix-core/src/test/java/io/sirix/settings/RestoreWindowPropertyTest.java).
- **Evidence class:** code+test (CI verification pending)
- **Gap/note:** What a window of n promises for the stored form is [VER-307](#ver-307--what-a-restore-window-promises).

maxNumberOfRevisionsToRestore MUST be strictly positive and MUST control fragment reconstruction/checkpointing, not the count of historical revisions retained. Revisions older than the window MUST remain readable unless explicitly pruned or truncated. Default strategy/window MUST be SLIDING_SNAPSHOT/3 until CONF changes the persisted contract.

### VER-303 — Sparse retention timeline

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [IOStorage.java](../bundles/sirix-core/src/main/java/io/sirix/io/IOStorage.java):`decodeRevisionRecord`; [RevisionIndex.java](../bundles/sirix-core/src/main/java/io/sirix/io/RevisionIndex.java):`isPruned`; [RevisionFileData.java](../bundles/sirix-core/src/main/java/io/sirix/io/RevisionFileData.java):`requireReadable`
- **Verified by:** [SparseRevisionHistoryTest.java](../bundles/sirix-core/src/test/java/io/sirix/io/SparseRevisionHistoryTest.java); [RevisionRecordDurabilityFrontierTest.java](../bundles/sirix-core/src/test/java/io/sirix/io/RevisionRecordDurabilityFrontierTest.java)
- **Evidence class:** code+test (source inspection)
- **Gap/note:** This specifies representation and read behavior only. Automatic retention policy, physical reclamation and legal erasure semantics are not implemented or promised by tombstone support.

Retention tombstones MUST preserve revision numbers and timestamps without renumbering later commits. Timestamp lookup MUST include those timeline positions, while content access fails explicitly. A corrupt record MUST NOT be mistaken for intentional retention and repair MUST NOT resurrect pruned content.

### VER-304 — Revert versus truncate

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [AbstractNodeTrxImpl.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/node/AbstractNodeTrxImpl.java):`revertTo`; [AbstractNodeTrxImpl.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/node/AbstractNodeTrxImpl.java):`truncateTo`; [RevertHandler.kt](../bundles/sirix-rest-api/src/main/kotlin/io/sirix/rest/crud/RevertHandler.kt):`handle`
- **Verified by:** [XmlRevertTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/node/xml/XmlRevertTest.java); [RevertHandlerTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/RevertHandlerTest.kt); [NodeStorageEngineWriterTruncateToRevisionIntegrationTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/page/NodeStorageEngineWriterTruncateToRevisionIntegrationTest.java) **Planned:** RevertTruncateDifferentialConformance: identical JSON/XML fixtures, intervening history preserved by revert; protected reader prevents truncate without changing state; closing it permits truncate while older readers remain usable.
- **Evidence class:** code+test (source inspection)
- **Gap/note:** Source and mapped assertions inspected; no fresh runtime conformance claim.

Revert MUST stage retained historical state for a new commit and preserve intervening history; current-head revert MUST still append when committed. Truncate MUST remove later history only under TXN-404: open readers of removed revisions cause immediate rejection identifying those readers, no waiting and no changes. APIs MUST distinguish these operations and MUST NOT implement revert as truncate.

### VER-305 — Fragment chain rules

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [VersioningType.java](../bundles/sirix-core/src/main/java/io/sirix/settings/VersioningType.java)
- **Verified by:** [FragmentChainRulesTest.java](../bundles/sirix-core/src/test/java/io/sirix/settings/FragmentChainRulesTest.java) (count and order of every stored fragment list of record pages and HOT leaves for the four versioning types and restore windows 1, 2, 3, 8 and 32, and every revision against a FULL-versioned store: I3, I4, I5); [WholeFormatHistoryDifferentialTest.java](../bundles/sirix-query/src/test/java/io/sirix/query/WholeFormatHistoryDifferentialTest.java) (random histories with windows 1, 3 and 8 and every index kind)
- **Evidence class:** code+test (local execution)
- **Gap/note:** Written down for issue 1395: the stored size of a parent page (FMT-230) and the heap of a cached one depend on the length of these lists, and FMT-229 leaves their order to the writer. Not a new rule; it states what the four types do. Known and not changed here: under INCREMENTAL a full dump of a record page does not shorten the list, so entries behind it are stored although no read needs them. The page stores one checksum for each listed fragment (FMT-249), so the length of its checksum list follows the same rules.

The older fragments a stored child reference lists (FMT-228) MUST be fragments of the same page,
ordered from the newest to the oldest. No listed fragment MUST have a revision above the one
before it. With restore window *w* a reference MUST list at most *w* − 1 older fragments; under
FULL it MUST list none, under DIFFERENTIAL at most one. A read of a page at a revision MUST need
no fragment that the reference of that revision does not list, and the head together with the
listed fragments MUST rebuild the page as the same series of changes leaves it under FULL
(VER-301).

**Acceptance criteria.** For each versioning type and for restore windows 1, 2, 3, 8 and 32 run a
series of commits that inserts, changes and removes records on document pages and on the leaves of
a HOT index, with a revert and a reopen in it. Decode every stored parent of every revision and
check the count and the order of each list. Read every revision and compare it with the content a
FULL-versioned store of the same series holds.

### VER-306 — Owner liveness

- **Level:** MUST
- **Status:** open
- **Since:** after 1.0
- **Code:** [VersioningType.java](../bundles/sirix-core/src/main/java/io/sirix/settings/VersioningType.java)
- **Verified by:** No existing test mapped. **Planned:** OwnerLinkLifecyclePropertyTest (I8), with a fault at every write boundary of a commit.
- **Evidence class:** doc-only (open question; no behavior is chosen)
- **Gap/note:** Not decided and not implemented; the lifetime rule the owner-link form of FMT-231 would need.

If FMT-231 is adopted: an owner is a page reachable from the revision the writing transaction
started from, never a page the same transaction wrote. Truncation, revert and recovery leave
every link of every remaining revision resolvable. A tool that enumerates the references of a
store enumerates owner links.

### VER-307 — What a restore window promises

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [VersioningType.java](../bundles/sirix-core/src/main/java/io/sirix/settings/VersioningType.java):`olderFragmentKeys`; [VersioningType.java](../bundles/sirix-core/src/main/java/io/sirix/settings/VersioningType.java):`requireWithinRestoreWindow`; [NodeStorageEngineReader.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/page/NodeStorageEngineReader.java):`getRecordPageFragmentRegions`; [SerializationType.java](../bundles/sirix-core/src/main/java/io/sirix/page/SerializationType.java):`MAX_OLDER_FRAGMENTS`; [VersioningType.java](../bundles/sirix-core/src/main/java/io/sirix/settings/VersioningType.java):`getRevisionRoots`
- **Verified by:** [RestoreWindowConformanceTest.java](../bundles/sirix-core/src/test/java/io/sirix/settings/RestoreWindowConformanceTest.java); [RestoreWindowPropertyTest.java](../bundles/sirix-core/src/test/java/io/sirix/settings/RestoreWindowPropertyTest.java); [AsyncFlushOwnedFragmentChainTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/page/AsyncFlushOwnedFragmentChainTest.java)
- **Evidence class:** code+test (CI verification pending)
- **Gap/note:** The tests write through the core API. Creating a resource is the only way to set the window. The REST server and the MCP server open resources with the window they were created with, and have no test of their own for it.

A restore window of n bounds how many stored pages one page is restored from: the newest one and at
most n - 1 older fragments. Every n from 1 on is a valid window for every versioning type. The window
changes how pages are stored and how many of them a read needs. It MUST NOT change what a revision
holds: each revision reads the same for every n and every versioning type, in the session that wrote
it and after reopening. This includes revisions that an import commits by itself while it runs, and
pages that a transaction writes ahead of its commit.

A page reference stores the number of older fragments in one byte, so a page names at most 255 of
them. A window above 256 MUST store pages as a window of 256 does. It MUST NOT make a commit or a read
fail, and the memory a read needs MUST NOT grow with the value of the window. The memory needed to list
the revisions that a window spans MUST be bounded by the number of revisions that exist.

For n = 1 one stored page restores a page. Every changed page MUST then be stored in full and name no
older fragment, under every versioning type.

A record page that names more older fragments than its window admits cannot be trusted to be
complete. Under INCREMENTAL and SLIDING_SNAPSHOT, reading it and writing to it MUST fail with an error
that names the page and the window. The fragments MUST NOT be combined. The one exception is a page
whose newest fragment holds a record in every one of its 1,024 slots: that fragment alone is the page,
older ones are not needed, and it is read and written as usual.

### VER-401 — Transaction time and valid time are distinct

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [ValidTimeConfig.java](../bundles/sirix-core/src/main/java/io/sirix/access/ValidTimeConfig.java); [DerivedIndexMaintainer.java](../bundles/sirix-core/src/main/java/io/sirix/index/aggregate/DerivedIndexMaintainer.java); [AbstractResourceSession.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/node/AbstractResourceSession.java):`getRevisionNumber`
- **Verified by:** [DerivedRevisionMappingTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/aggregate/DerivedRevisionMappingTest.java); [ValidTimeIndexScanDifferentialTest.java](../bundles/sirix-query/src/test/java/io/sirix/query/function/jn/temporal/ValidTimeIndexScanDifferentialTest.java)
- **Evidence class:** code+test (source inspection)
- **Gap/note:** This is the P0 separation boundary. Full interval semantics and bitemporal query contracts belong to the later VER/IDX/QRY extension; no unreviewed interval convention is frozen here.

Transaction-time revision selection MUST use commit history. Enabling valid-time configuration MUST NOT redefine commit timestamps, revision numbering or transaction-time lookup. Valid-time indexing MUST preserve the selected source revision; source/derived revision IDs MUST be mapped explicitly.

A valid-time point lookup MAY omit virtual interval-tree levels only when the selected revision
proves that none of their fork nodes can have registrations. A missing proof, including an
unvalidated leaf or a gap crossing two leaves, MUST retain ordinary traversal. The optimization
MUST preserve exact matches, endpoint ties requiring verification, and the half-open result.
The proof is local to one lookup. A write transaction MUST see its own updates.
A decoding failure on a stable leaf MUST surface. If eviction invalidated the bytes, ignore
the probe and perform the ordinary traversal instead. Always release the probe's reader guard.

- **Verified by:** [HotOrderedStoreRangeTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/interval/HotOrderedStoreRangeTest.java).

An explicit JSON revision range MUST be one collection operation, so every collection answers it
alike: the standard collection borrows one resource session for the invocation and resolves both
timestamps against the same revision ceiling, and a decorator that guards mutations delegates the
range like every other read, keeping its access checks and never reaching past itself to the
database. Emit each selected revision once, in ascending order, with an independent reader. A
revision committed after its top-level object or array was removed holds no JSON document: it MUST
contribute no item, its reader MUST be released, and a range of only such revisions MUST succeed
with the empty sequence. A genuine JSON null, an empty container and an unchanged commit remain
documents. Fail with the existing query error only when no revision exists at the start instant,
and propagate access, pruning and I/O failures unchanged. On failure release readers opened by the
invocation without closing the borrowed session. Allocate by the selected range, never by the
absolute revision number. No session is cached across requests. An end instant before the start
instant MUST be rejected before any session is borrowed; equal instants remain a one-document range
on the collection, while the query function keeps its own strictly ascending bounds.

- **Verified by:** [OpenRevisionsTest.java](../bundles/sirix-query/src/test/java/io/sirix/query/function/jn/io/OpenRevisionsTest.java);
  `JsonSessionDBStoreAuthTest.guardedCollectionDelegatesRevisionRanges` for the REST decorator.

An explicitly prepared half-open lookup MAY reuse the interval bounds and member node keys of
an exact, ordered, disjoint JSON root array. Preparation MUST respect the caller's record limit.
The reader MUST belong to the same session, array, committed catalogue span and cache generation.
Both the interval and companion HOT roots MUST match, resolved through the one definition of the
paired-root mapping. Preparation MUST skip index IDs outside the paired-root capacity before
reading either root. A declined candidate MUST leave the next one the root array, so preparation
sees the same shape whichever definition it reaches first. Missing proof MUST decline the shortcut,
distinct from a proven gap. No stored value or transaction is retained. The caller reads the
matched node from the selected transaction. Ordinary queries and mutable reads remain unchanged.

- **Verified by:** [PreparedValidTimeLookupTest.java](../bundles/sirix-query/src/test/java/io/sirix/query/function/jn/temporal/PreparedValidTimeLookupTest.java).

A single sparse candidate run MUST avoid allocating chunk-sized merge and removal buffers.
Multiple runs, dense promotion and strict-start removal MUST retain identical sorted keys and
verification flags.

- **Verified by:** [ValidTimeSortedRunTest.java](../bundles/sirix-query/src/test/java/io/sirix/query/function/jn/temporal/ValidTimeSortedRunTest.java).

### VER-402 — XML valid-time records

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [XmlValidTimePaths.java](../bundles/sirix-core/src/main/java/io/sirix/access/XmlValidTimePaths.java); [XmlValidTimeBounds.java](../bundles/sirix-query/src/main/java/io/sirix/query/function/xml/temporal/XmlValidTimeBounds.java); [XmlValidTimeScan.java](../bundles/sirix-query/src/main/java/io/sirix/query/function/xml/temporal/XmlValidTimeScan.java); [ValidTimeSupport.java](../bundles/sirix-query/src/main/java/io/sirix/query/function/ValidTimeSupport.java)
- **Verified by:** [XmlValidTimeRecordTest.java](../bundles/sirix-query/src/test/java/io/sirix/query/function/xml/temporal/XmlValidTimeRecordTest.java); [XmlValidTimeOracleProperty.java](../bundles/sirix-query/src/test/java/io/sirix/query/function/xml/temporal/XmlValidTimeOracleProperty.java); [XmlAbsentValidTimeBoundAllocationBudgetTest.java](../bundles/sirix-query/src/test/java/io/sirix/query/budget/XmlAbsentValidTimeBoundAllocationBudgetTest.java)
- **Evidence class:** code+test (source inspection)
- **Gap/note:** Implemented by the exact scan. The index that has to agree with it is VER-403, which is not implemented. Bounds follow the JSON rules on purpose, including the permissive reading of malformed values.

The records of an XML resource MUST be the element children of its document element. The document
element itself, text, comments and processing instructions are not records.

A record's two bounds are found by the configured paths (CONF-112), relative to the record element: the
value of an attribute, or the string value of a direct child element. If several direct children
have the configured name, the first in document order MUST be the bound. Names MUST be compared by
namespace URI and local name, never by prefix.

The reading of a bound MUST equal the JSON reading. The rules below are part of this requirement:

| Bounds of the record | Validity |
|---|---|
| both present and parseable | from the first to the second instant |
| one missing or not parseable | unbounded on that side |
| both missing or not parseable | none; the record matches no point |
| start after end | matches no point |

A bound MUST be parsed by the same parser as a JSON bound, with no trimming of white space. Instants
keep their full precision in comparisons, whatever the index stores.

### VER-403 — XML valid-time index

- **Level:** MUST
- **Status:** proposed
- **Since:** 1.0
- **Code:** [JsonValidTimeIndexListener.java](../bundles/sirix-core/src/main/java/io/sirix/index/interval/json/JsonValidTimeIndexListener.java); [ValidTimeIntervalIndexFactory.java](../bundles/sirix-core/src/main/java/io/sirix/index/interval/ValidTimeIntervalIndexFactory.java); [XmlNodeTrxImpl.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/node/xml/XmlNodeTrxImpl.java):`notifyPrimitiveIndexChange`; [AbstractIndexController.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/node/AbstractIndexController.java):`validateSupportedIndexLifecycles`
- **Verified by:** No existing test mapped. **Planned:** XmlValidTimeIndexMaintenanceTest; XmlValidTimeIndexDifferentialProperty; XmlValidTimeIndexFormatTest; XmlValidTimeWorkBudgetTest.
- **Evidence class:** doc-only (unverified)
- **Gap/note:** Not implemented: creating the index on an XML resource is refused, and the temporal functions use the scan. The storage part was exercised by a probe on an XML resource, which is not a conformance test. An index over child-element bounds is deferred: it needs events two levels below the record, and merging of adjacent texts, for a layout that is not the default.

An XML resource whose two bounds are attributes MUST be able to carry the VALIDTIME index of JSON
resources, with the same index type, pages, keys, posting values and catalogue format. No format
version, feature bit or page-extension entry is involved.

The index MUST register every element that carries at least one parseable bound attribute, at any
depth, under the node key of its parent, so that a lookup under the document element excludes nested
elements. At every revision, an answer from the index MUST contain the same records as the scan of
VER-402. The index MUST stay correct through these changes, whatever other indexes exist: import,
subtree copy, attribute insert, value change, attribute rename, attribute removal, element rename,
record removal, move of a record or of an ancestor, replacement, rollback, revert and truncate. A
failure while the index is maintained MUST leave the transaction rollback-only.

When automatic index creation is supported, it MUST be in the revision that stores the document.
For child-element bounds nothing is created automatically, and that is not an error.

Creating the index on a resource whose bounds are child elements MUST fail before any change, and
the error MUST name the layout. Temporal functions then use the scan.

The behaviour, work budgets and allocation bounds of JSON resources MUST NOT change. An XML resource
without a VALIDTIME index MUST NOT do more work per node than before.

### VER-501 — A vector index finds every vector that is not deleted

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [HnswGraph.java](../bundles/sirix-core/src/main/java/io/sirix/index/vector/hnsw/HnswGraph.java):`delete`, `attach`; [JsonVectorIndexImpl.java](../bundles/sirix-core/src/main/java/io/sirix/index/vector/json/JsonVectorIndexImpl.java):`deleteVector`
- **Verified by:** [HnswGraphDeletionPropertyTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/vector/hnsw/HnswGraphDeletionPropertyTest.java); [VectorIndexHistoryPropertyTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/vector/VectorIndexHistoryPropertyTest.java); [VectorIndexDeletionTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/vector/VectorIndexDeletionTest.java); [VectorIndexStoredGraphTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/vector/VectorIndexStoredGraphTest.java)
- **Evidence class:** code+test
- **Gap/note:** The vectors of an index written before this requirement by a development version are not relinked; such an index has to be built again. A document node that is removed does not remove its vector: the application deletes it.

A search looks at the vectors of the selected revision. If `efSearch` is at least the number of
vectors that are not deleted there, the answer MUST be exact: the `k` nearest of them, or all if there
are fewer, nearest first. A deleted vector MUST NOT be in any answer. This MUST hold after every
sequence of insertions, deletions, commits, rollbacks and reverts, whatever was deleted before: the
first vector, the entry point, a whole cluster, or all. An older revision MUST keep its answers.
Deleting a deleted vector MUST change nothing.

The rule that carries this, for each layer of the graph:

- Every vector but the oldest has a *mutual* link with an older one: each of the two lists the other.
  Older means a smaller node key; keys grow with each insertion. So the mutual links hold all vectors
  of the layer together.
- A deleted vector is no part of the graph. It lists nobody, and nobody is reached through it. The
  entry point is a vector that is not deleted, on the highest layer that has one.
- No list names a vector twice or its owner.
- No list is longer than its bound, `M` links and `2 M` on layer 0. `M` MUST be at least 2, because a
  shorter list cannot hold the vectors together; a smaller one is refused with an
  `IllegalArgumentException`.

The rule needs nothing that is not stored already; the persisted form is unchanged.

### VER-502 — A revision without the vector index finds nothing

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [NodeStorageEngineReader.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/page/NodeStorageEngineReader.java):`getPageReference`; [PageBackedVectorStore.java](../bundles/sirix-core/src/main/java/io/sirix/index/vector/PageBackedVectorStore.java):`loadMetadata`
- **Verified by:** [VectorIndexDeletionTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/vector/VectorIndexDeletionTest.java):`aRevisionWithoutTheIndexFindsNothing`, `anIndexThatWasNotCreatedRefusesChanges`
- **Evidence class:** code+test
- **Gap/note:** None.

A search in a revision that does not have the index yet MUST answer with an empty result, whether the
revision has no vector index at all or has others, and whether it is asked through a committed
revision or through the write transaction. Inserting into or deleting from an index that was not created
MUST fail with an `IllegalStateException` that names it.

### VER-503 — Recall of the vector index

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [HnswGraph.java](../bundles/sirix-core/src/main/java/io/sirix/index/vector/hnsw/HnswGraph.java)
- **Verified by:** [VectorIndexRecallAfterChangesTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/vector/VectorIndexRecallAfterChangesTest.java); [HnswGraphLinkChoicePropertyTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/vector/hnsw/HnswGraphLinkChoicePropertyTest.java)
- **Evidence class:** code+test (fixed seeds, compared with a search of all vectors)
- **Gap/note:** Measured beyond the promise, for 5,000 vectors with `efSearch` 50, 100 and 200: 0.83, 0.95 and 0.99 for evenly spread vectors of 128 dimensions; 0.99, 1.00 and 1.00 for 32 dimensions; 1.00 for clusters.

*Recall* is the share of the ten nearest vectors that a search for ten returns, on average over the
queries. With the default parameters (`M` 16, `efConstruction` 200, `efSearch` 50) it MUST be at least
0.95 for an index of up to 1,000 vectors, and with `efSearch` 100 for one of up to 2,000. The vectors have
2 to 128 dimensions and are spread evenly or in clusters that are inserted in mixed order; the distance is
`L2`, `COSINE`, or, from 8 dimensions on, `INNER_PRODUCT`. This MUST hold

- after inserting,
- after deleting 10, 50 and 90 percent,
- after deleting everything and inserting again,
- after replacing every vector,
- when the changes are spread over many commits, and in each of the older revisions,
- with `efSearch` 100, when each vector is in the index five times.

Deletions MUST NOT wear an index out: for 1,500 vectors of 32 dimensions, spread evenly or in clusters, the
recall after deleting 90 percent MUST be at most 0.005 below that of a new index of the vectors left.

The recall rests on the choice of the links. A new vector MUST be linked, on each of its layers, with as
many of the `efConstruction` nearest that the search for its place finds as its list holds. They are
taken in this order: first, from the nearest on, each that is not nearer to one taken before than to the
new vector; then the others, from the nearest on. Only if none of these can link back, one that can
is linked too, in place of one of them if the list is full.

The search is approximate, and these cases are outside the promise. More and higher-dimensional random
vectors lower the recall. A group of vectors that is as large as `efSearch`, such as copies of one
vector or a cluster inserted in one go, and lies far from the others can be missed as a whole, because
the search fills up with another such group. `INNER_PRODUCT` below 8 dimensions prefers the same few long
vectors for most queries. A larger `efSearch` raises the recall in all of them, up to the exact answer
of VER-501.

### VER-504 — Work of the vector index does not grow with the vectors deleted before

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [HnswGraph.java](../bundles/sirix-core/src/main/java/io/sirix/index/vector/hnsw/HnswGraph.java):`searchLayer`, `delete`; [PageBackedVectorStore.java](../bundles/sirix-core/src/main/java/io/sirix/index/vector/PageBackedVectorStore.java); [ReadOnlyPageBackedVectorStore.java](../bundles/sirix-core/src/main/java/io/sirix/index/vector/ReadOnlyPageBackedVectorStore.java)
- **Verified by:** [VectorIndexWorkBudgetTest.java](../bundles/sirix-core/src/test/java/io/sirix/budget/VectorIndexWorkBudgetTest.java)
- **Evidence class:** code+test (counted reads and changes)
- **Gap/note:** A deletion repairs the links around the vector, so it costs more than setting its flag did.

Let `L` be the number of vectors on a layer that are not deleted and `B` the bound of the lists there.

- A search MUST read at most `L` lists on a layer and at most `B` vectors for each of them. An insertion
  MUST do no more to find the place of the new vector. So the vectors deleted before cannot make either
  slower than `L * B` per layer; links left over to a deleted vector are read, not followed, and are
  the first to go when a list is full.
- A search MUST walk through every layer above the lowest one, the highest first, and MUST start on each
  layer from the nearest vector it found on the one above. So where every tenth vector of a row is on the
  second layer, a search for one of them follows about ten links on the lowest layer, however long the row
  is.
- A search MUST stop on a layer as soon as the nearest vector whose list it has not read is farther than
  each of the `ef` nearest it has found. So with `ef` 1 the list of the answer is the last one it reads
  when it is asked for a stored vector.
- A deletion MUST NOT search. It MUST touch only the lists of the deleted vector and of those it was
  linked with, unless one of them finds no older vector there that has room; then it walks through older
  vectors to the nearest that has. With the default parameters, deleting all of 1,000 vectors MUST on
  average read at most 100 vectors to compare and change at most 100 lists for each.
- A listed vector MUST NOT give way to another that is as far. So on a layer that holds more than `B`
  copies of one vector and nothing else, an insertion of a further copy changes at most two lists: its
  own and the one that links back. A search among copies MUST read at most `ef` lists on the lowest
  layer.
- The stores MUST ask the storage engine once for a vector whose properties are read in a row.

## Deferred work

- VER-201/204: remaining timestamp evidence and implementation gaps are recorded under each requirement above; historical import follows FMT-402.
- VER-303: automatic retention scheduling and physical reclamation remain deferred designs. Explicit truncate has the fail-fast reader protection of TXN-404.
- VER-206: see TXN-311 for the outstanding conditional checks.
- VER-207: XML records no node history; recording it in `XmlNodeTrxImpl` needs no format change. `sdb:item-history` without a stored list returns the newest state in the revision it reads at, not in the revision that wrote it, as it did before VER-207.
- VER-208: a past axis inside a gap could take the next revision to open from a stored history.
- Storage amplification is strategy-dependent. No unmeasured constant-factor or globally minimal storage promise is introduced; CONV-301 preserves existing work budgets.

## Traceability

| Requirement | Existing or planned verification | Status |
|---|---|---|
| VER-101 | [MultipleCommitTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/node/xml/MultipleCommitTest.java); [JsonMultiRevisionTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/node/json/JsonMultiRevisionTest.java); [NodeStorageEngineWriterTruncateToRevisionIntegrationTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/page/NodeStorageEngineWriterTruncateToRevisionIntegrationTest.java) **Planned:** RevisionTimelineConformance: model commit/empty commit/rollback/revert/truncate with every versioning strategy. | partial |
| VER-102 | [JsonModelBasedOracleTest.java](../bundles/sirix-core/src/test/java/io/sirix/property/JsonModelBasedOracleTest.java); [JsonIdentityHistoryTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/node/json/JsonIdentityHistoryTest.java); [JsonRoundTripPropertyTest.java](../bundles/sirix-core/src/test/java/io/sirix/property/JsonRoundTripPropertyTest.java) **Planned:** HistoricalIdentityConformance: same-type changes, type changes, removal, revert and cold reopen; compare serialized values and per-node history independently. | partial |
| VER-103 | [SparseRevisionHistoryTest.java](../bundles/sirix-core/src/test/java/io/sirix/io/SparseRevisionHistoryTest.java):`readersAndTransactionsPreserveSparseTimeline`; [BoundedRevisionLookupTest.java](../bundles/sirix-core/src/test/java/io/sirix/io/BoundedRevisionLookupTest.java) | partial |
| VER-104 | [NodeKeyAfterRevertConformanceTest.java](../bundles/sirix-core/src/test/java/io/sirix/revert/NodeKeyAfterRevertConformanceTest.java); [NodeKeyAfterRevertPropertyTest.java](../bundles/sirix-core/src/test/java/io/sirix/revert/NodeKeyAfterRevertPropertyTest.java); [NodeKeyAfterTruncateAndRevertTest.java](../bundles/sirix-core/src/test/java/io/sirix/revert/NodeKeyAfterTruncateAndRevertTest.java) | proposed |
| VER-201 | [CommitTimestampPrecisionConformanceTest.java](../bundles/sirix-core/src/test/java/io/sirix/io/CommitTimestampPrecisionConformanceTest.java); [CommitTimestampsTest.java](../bundles/sirix-core/src/test/java/io/sirix/utils/CommitTimestampsTest.java); [PathSummaryReaderTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/path/summary/PathSummaryReaderTest.java) (exact historical/current path-summary timestamps for JSON/XML and all supported backends); [CommitTimestampProbeAllocationBudgetTest.java](../bundles/sirix-core/src/test/java/io/sirix/budget/CommitTimestampProbeAllocationBudgetTest.java); [RevisionIndexIntegrationTest.java](../bundles/sirix-core/src/test/java/io/sirix/io/RevisionIndexIntegrationTest.java) [CommitTimestampOutputTest.java](../bundles/sirix-core/src/test/java/io/sirix/io/CommitTimestampOutputTest.java) executes all JSON serializers and XML metadata outputs; the owning [REST](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/CommitTimestampOutputTest.kt), [MCP](../bundles/sirix-mcp/src/test/java/io/sirix/mcp/CommitTimestampOutputTest.java), and [query](../bundles/sirix-query/src/test/java/io/sirix/query/function/sdb/trx/CommitTimestampOutputTest.java) tests execute public timestamp outputs for whole-second, millisecond and microsecond fixtures. **Planned:** tail-log recovery at microsecond precision. | partial |
| VER-202 | See [VER-202 verification and gaps](#ver-202--point-in-time-floor) above. | partial |
| VER-203 | See [VER-203 verification and gaps](#ver-203--ceiling-bounded-point-in-time-lookup) above. | partial |
| VER-204 | [RevisionIndexTest.java](../bundles/sirix-core/src/test/java/io/sirix/io/RevisionIndexTest.java) **Planned:** StrictTimestampLookupConformance: constant/regressing live clocks; imported equal/decreasing/increasing sequences and cascades; exact/between-timestamp floor lookup for adjusted times, separate original metadata queries, search threshold/tail/cold-rebuild and both overloads; independent strict-sequence oracle with the stated four-revision example. | designed |
| VER-205 | [SparseRevisionHistoryTest.java](../bundles/sirix-core/src/test/java/io/sirix/io/SparseRevisionHistoryTest.java); [RevertHandlerTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/RevertHandlerTest.kt):`restoresJsonAndXmlAndPreservesHistoryAfterColdReopen` **Planned:** HistoryMetadataConformance: range/limit/invalid bounds, author/message escaping, microsecond-separated timestamps and tombstones; adjusted imports expose original and effective timestamps separately after cold reopen and backup/restore; timestamp-only history matches effective full-history values. | partial |
| VER-207 | See [VER-207 verification](#ver-207--node-history-across-reverts). | proposed |
| VER-208 | See [VER-208 verification](#ver-208--temporal-axes-across-reverts). | partial |
| VER-209 | See [VER-209 verification](#ver-209--commit-metadata-belongs-to-its-own-revision). | partial |
| VER-206 | See [VER-206 verification](#ver-206--last-modified-revision-stamping). | partial |
| VER-301 | See [VER-301 verification and gaps](#ver-301--versioning-strategy-equivalence) above. | partial |
| VER-302 | See [VER-302 verification](#ver-302--restore-window-is-not-retention) above. | partial |
| VER-303 | [SparseRevisionHistoryTest.java](../bundles/sirix-core/src/test/java/io/sirix/io/SparseRevisionHistoryTest.java); [RevisionRecordDurabilityFrontierTest.java](../bundles/sirix-core/src/test/java/io/sirix/io/RevisionRecordDurabilityFrontierTest.java) | partial |
| VER-304 | [XmlRevertTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/node/xml/XmlRevertTest.java); [RevertHandlerTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/RevertHandlerTest.kt); [NodeStorageEngineWriterTruncateToRevisionIntegrationTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/page/NodeStorageEngineWriterTruncateToRevisionIntegrationTest.java) **Planned:** RevertTruncateDifferentialConformance: identical JSON/XML fixtures, intervening history preserved by revert; protected reader prevents truncate without changing state; closing it permits truncate while older readers remain usable. | partial |
| VER-305 | [FragmentChainRulesTest.java](../bundles/sirix-core/src/test/java/io/sirix/settings/FragmentChainRulesTest.java) | partial |
| VER-306 | **Planned:** OwnerLinkLifecyclePropertyTest. | open |
| VER-307 | See [VER-307 verification and gaps](#ver-307--what-a-restore-window-promises) above. | partial |
| VER-401 | [DerivedRevisionMappingTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/aggregate/DerivedRevisionMappingTest.java); [ValidTimeIndexScanDifferentialTest.java](../bundles/sirix-query/src/test/java/io/sirix/query/function/jn/temporal/ValidTimeIndexScanDifferentialTest.java) | partial |
| VER-402 | See [VER-402 verification](#ver-402--xml-valid-time-records). | partial |
| VER-403 | See [VER-403 verification](#ver-403--xml-valid-time-index). | proposed |
| VER-501 | [HnswGraphDeletionPropertyTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/vector/hnsw/HnswGraphDeletionPropertyTest.java); [VectorIndexHistoryPropertyTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/vector/VectorIndexHistoryPropertyTest.java); [VectorIndexDeletionTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/vector/VectorIndexDeletionTest.java); [VectorIndexStoredGraphTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/vector/VectorIndexStoredGraphTest.java) | partial |
| VER-502 | [VectorIndexDeletionTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/vector/VectorIndexDeletionTest.java) | partial |
| VER-503 | [VectorIndexRecallAfterChangesTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/vector/VectorIndexRecallAfterChangesTest.java); [HnswGraphLinkChoicePropertyTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/vector/hnsw/HnswGraphLinkChoicePropertyTest.java) | partial |
| VER-504 | [VectorIndexWorkBudgetTest.java](../bundles/sirix-core/src/test/java/io/sirix/budget/VectorIndexWorkBudgetTest.java) | partial |
