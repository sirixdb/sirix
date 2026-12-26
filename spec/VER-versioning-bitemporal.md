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

### VER-201 — Timestamp precision and persistence

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [RevisionRootPage.java](../bundles/sirix-core/src/main/java/io/sirix/page/RevisionRootPage.java):`setCommitTimestamp`; [PageKind.java](../bundles/sirix-core/src/main/java/io/sirix/page/PageKind.java); [NodeStorageEngineWriter.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/page/NodeStorageEngineWriter.java):`setCommitMessageAndTimestampIfRequired`; [IOStorage.java](../bundles/sirix-core/src/main/java/io/sirix/io/IOStorage.java):`decodeRevisionRecord`; [AbstractNodeReadOnlyTrx.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/node/AbstractNodeReadOnlyTrx.java):`getRevisionTimestamp`; [AbstractResourceSession.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/node/AbstractResourceSession.java):`getHistoryTimestampsMicros`; [RevisionIndex.java](../bundles/sirix-core/src/main/java/io/sirix/io/RevisionIndex.java):`findRevision`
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
- VER-303: automatic retention scheduling and physical reclamation remain deferred designs. Explicit truncate now has the decided fail-fast reader protection in TXN-404.
- VER-206: see TXN-311 for the outstanding conditional checks.
- Storage amplification is strategy-dependent. No unmeasured constant-factor or globally minimal storage promise is introduced; CONV-301 preserves existing work budgets.

## Traceability

| Requirement | Existing or planned verification | Status |
|---|---|---|
| VER-101 | [MultipleCommitTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/node/xml/MultipleCommitTest.java); [JsonMultiRevisionTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/node/json/JsonMultiRevisionTest.java); [NodeStorageEngineWriterTruncateToRevisionIntegrationTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/page/NodeStorageEngineWriterTruncateToRevisionIntegrationTest.java) **Planned:** RevisionTimelineConformance: model commit/empty commit/rollback/revert/truncate with every versioning strategy. | partial |
| VER-102 | [JsonModelBasedOracleTest.java](../bundles/sirix-core/src/test/java/io/sirix/property/JsonModelBasedOracleTest.java); [JsonIdentityHistoryTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/node/json/JsonIdentityHistoryTest.java); [JsonRoundTripPropertyTest.java](../bundles/sirix-core/src/test/java/io/sirix/property/JsonRoundTripPropertyTest.java) **Planned:** HistoricalIdentityConformance: same-type changes, type changes, removal, revert and cold reopen; compare serialized values and per-node history independently. | partial |
| VER-103 | [SparseRevisionHistoryTest.java](../bundles/sirix-core/src/test/java/io/sirix/io/SparseRevisionHistoryTest.java):`readersAndTransactionsPreserveSparseTimeline`; [BoundedRevisionLookupTest.java](../bundles/sirix-core/src/test/java/io/sirix/io/BoundedRevisionLookupTest.java) | partial |
| VER-201 | [CommitTimestampPrecisionConformanceTest.java](../bundles/sirix-core/src/test/java/io/sirix/io/CommitTimestampPrecisionConformanceTest.java); [CommitTimestampsTest.java](../bundles/sirix-core/src/test/java/io/sirix/utils/CommitTimestampsTest.java); [PathSummaryReaderTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/path/summary/PathSummaryReaderTest.java) (exact historical/current path-summary timestamps for JSON/XML and all supported backends); [CommitTimestampProbeAllocationBudgetTest.java](../bundles/sirix-core/src/test/java/io/sirix/budget/CommitTimestampProbeAllocationBudgetTest.java); [RevisionIndexIntegrationTest.java](../bundles/sirix-core/src/test/java/io/sirix/io/RevisionIndexIntegrationTest.java) [CommitTimestampOutputTest.java](../bundles/sirix-core/src/test/java/io/sirix/io/CommitTimestampOutputTest.java) executes all JSON serializers and XML metadata outputs; the owning [REST](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/CommitTimestampOutputTest.kt), [MCP](../bundles/sirix-mcp/src/test/java/io/sirix/mcp/CommitTimestampOutputTest.java), and [query](../bundles/sirix-query/src/test/java/io/sirix/query/function/sdb/trx/CommitTimestampOutputTest.java) tests execute public timestamp outputs for whole-second, millisecond and microsecond fixtures. **Planned:** tail-log recovery at microsecond precision. | partial |
| VER-202 | See [VER-202 verification and gaps](#ver-202--point-in-time-floor) above. | partial |
| VER-203 | See [VER-203 verification and gaps](#ver-203--ceiling-bounded-point-in-time-lookup) above. | partial |
| VER-204 | [RevisionIndexTest.java](../bundles/sirix-core/src/test/java/io/sirix/io/RevisionIndexTest.java) **Planned:** StrictTimestampLookupConformance: constant/regressing live clocks; imported equal/decreasing/increasing sequences and cascades; exact/between-timestamp floor lookup for adjusted times, separate original metadata queries, search threshold/tail/cold-rebuild and both overloads; independent strict-sequence oracle with the stated four-revision example. | designed |
| VER-205 | [SparseRevisionHistoryTest.java](../bundles/sirix-core/src/test/java/io/sirix/io/SparseRevisionHistoryTest.java); [RevertHandlerTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/RevertHandlerTest.kt):`restoresJsonAndXmlAndPreservesHistoryAfterColdReopen` **Planned:** HistoryMetadataConformance: range/limit/invalid bounds, author/message escaping, microsecond-separated timestamps and tombstones; adjusted imports expose original and effective timestamps separately after cold reopen and backup/restore; timestamp-only history matches effective full-history values. | partial |
| VER-206 | See [VER-206 verification](#ver-206--last-modified-revision-stamping). | partial |
| VER-301 | See [VER-301 verification and gaps](#ver-301--versioning-strategy-equivalence) above. | partial |
| VER-302 | See [VER-302 verification](#ver-302--restore-window-is-not-retention) above. | partial |
| VER-303 | [SparseRevisionHistoryTest.java](../bundles/sirix-core/src/test/java/io/sirix/io/SparseRevisionHistoryTest.java); [RevisionRecordDurabilityFrontierTest.java](../bundles/sirix-core/src/test/java/io/sirix/io/RevisionRecordDurabilityFrontierTest.java) | partial |
| VER-304 | [XmlRevertTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/node/xml/XmlRevertTest.java); [RevertHandlerTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/RevertHandlerTest.kt); [NodeStorageEngineWriterTruncateToRevisionIntegrationTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/page/NodeStorageEngineWriterTruncateToRevisionIntegrationTest.java) **Planned:** RevertTruncateDifferentialConformance: identical JSON/XML fixtures, intervening history preserved by revert; protected reader prevents truncate without changing state; closing it permits truncate while older readers remain usable. | partial |
| VER-307 | See [VER-307 verification and gaps](#ver-307--what-a-restore-window-promises) above. | partial |
| VER-401 | [DerivedRevisionMappingTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/aggregate/DerivedRevisionMappingTest.java); [ValidTimeIndexScanDifferentialTest.java](../bundles/sirix-query/src/test/java/io/sirix/query/function/jn/temporal/ValidTimeIndexScanDifferentialTest.java) | partial |
| VER-501 | [HnswGraphDeletionPropertyTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/vector/hnsw/HnswGraphDeletionPropertyTest.java); [VectorIndexHistoryPropertyTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/vector/VectorIndexHistoryPropertyTest.java); [VectorIndexDeletionTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/vector/VectorIndexDeletionTest.java); [VectorIndexStoredGraphTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/vector/VectorIndexStoredGraphTest.java) | partial |
| VER-502 | [VectorIndexDeletionTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/vector/VectorIndexDeletionTest.java) | partial |
| VER-503 | [VectorIndexRecallAfterChangesTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/vector/VectorIndexRecallAfterChangesTest.java); [HnswGraphLinkChoicePropertyTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/vector/hnsw/HnswGraphLinkChoicePropertyTest.java) | partial |
| VER-504 | [VectorIndexWorkBudgetTest.java](../bundles/sirix-core/src/test/java/io/sirix/budget/VectorIndexWorkBudgetTest.java) | partial |
