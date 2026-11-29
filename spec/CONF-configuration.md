# CONF — Persisted configuration

Spec target: **1.0.0**. Chapter status: **Draft for adoption before the approximately
9 December 2026 freeze**. Code baseline: `13f65148b117b9c8e1858a7f1510d2f65501bad9` (17 November 2026).
[Conventions](CONV-conventions.md) define requirement status, evidence and conformance.
Existing test links are evidence inventories, not assertions that tests passed in this task.

## Scope

P0 database/resource settings, format identity, defaults, validation and accepted opt-in policies, including the `descendantCounts` creation choice (CONF-110) and the two supported hash kinds (CONF-111). General tuning knobs are outside this persisted-settings freeze slice.

## Requirements

### CONF-101 — Persisted settings own format identity

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [ResourceConfiguration.java](../bundles/sirix-core/src/main/java/io/sirix/access/ResourceConfiguration.java):`serialize`; [ResourceConfiguration.java](../bundles/sirix-core/src/main/java/io/sirix/access/ResourceConfiguration.java):`deserialize`; [DatabaseConfiguration.java](../bundles/sirix-core/src/main/java/io/sirix/access/DatabaseConfiguration.java):`deserializeOnce`
- **Verified by:** [ResourceConfigurationTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/ResourceConfigurationTest.java); [DatabaseConfigurationTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/conf/DatabaseConfigurationTest.java); [SuperblockResourceUuidTest.java](../bundles/sirix-core/src/test/java/io/sirix/io/SuperblockResourceUuidTest.java); [BackupRestoreTest.java](../bundles/sirix-core/src/test/java/io/sirix/backup/BackupRestoreTest.java)
- **Evidence class:** code+test (source inspection)
- **Gap/note:** Source/test inspection only; round-trip conformance must run for release.

Resource creation MUST persist the selected configuration in ressetting.obj, contents and directory entry durable before creation returns (TXN-616). Reopen MUST use those persisted format-affecting choices rather than current process defaults. Rewriting a configuration MUST preserve its known values, resource ID and UUID; copying a database MUST bind I/O to the actual directory opened, not the stored informational file path.

### CONF-102 — Resource settings schema

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [ResourceConfiguration.java](../bundles/sirix-core/src/main/java/io/sirix/access/ResourceConfiguration.java):`JSONNAMES`; [ResourceConfiguration.java](../bundles/sirix-core/src/main/java/io/sirix/access/ResourceConfiguration.java):`expectField`; [ResourceConfiguration.java](../bundles/sirix-core/src/main/java/io/sirix/access/ResourceConfiguration.java):`serialize`; [ResourceConfiguration.java](../bundles/sirix-core/src/main/java/io/sirix/access/ResourceConfiguration.java):`deserialize`
- **Verified by:** [ResourceSettingsExtensionsTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/ResourceSettingsExtensionsTest.java); [IncarnationIdConformanceTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/IncarnationIdConformanceTest.java)
- **Evidence class:** code+test (source inspection)
- **Gap/note:** extensions is an optional metadata escape hatch and is not retained by this reader. It cannot carry required decoding semantics; use FMT feature negotiation. Partial valid-time pairs currently become disabled; stricter valid-time schema policy is deferred with the broader P1 valid-time contract. The required `incarnationId` member is written and validated on read: absent, duplicated, non-string, wrong-length or non-lowercase-hex values are refused without rewriting the document (FMT-209).

The resource-settings writer MUST emit the names, nesting and types in the table below, including the historical spelling `numbersOfRevisiontoRestore`. Required fields MUST be read in the established prefix order; only tail fields with a documented read default may be omitted. Unknown fields MUST fail with their name except an object-valued `extensions` field, whose contents are skipped. Unknown nested revisioning/valid-time fields MUST fail. The `hashKind` value domain and refusal of unknown values follow CONF-111. The `incarnationId` member MUST be persisted as a 16-digit lowercase hexadecimal string, because JSON numbers cannot safely represent every unsigned 64-bit value; its generation and lifecycle follow FMT-209.

### CONF-103 — Database settings

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [DatabaseConfiguration.java](../bundles/sirix-core/src/main/java/io/sirix/access/DatabaseConfiguration.java):`serialize`; [DatabaseConfiguration.java](../bundles/sirix-core/src/main/java/io/sirix/access/DatabaseConfiguration.java):`deserializeOnce`
- **Verified by:** [DatabaseConfigurationTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/conf/DatabaseConfigurationTest.java); [BackupRestoreTest.java](../bundles/sirix-core/src/test/java/io/sirix/backup/BackupRestoreTest.java) **Planned:** DatabaseSettingsConformance: atomic replacement under concurrent readers, moved/copied directory with old source present, cache mutation isolation and invalid JSON.
- **Evidence class:** code+test (source inspection)
- **Gap/note:** Database parser uses positional/assert checks in some places; resource-settings strict unknown-field guarantees are not claimed for this separate parser.

dbsetting.obj MUST carry file (informational path), ID (maximum resource ID), databaseId (database identity when assigned), databaseType and maxSegmentAllocationSize. Serialization MUST write a temporary file, force its contents and atomically replace the settings file, and the replacement MUST be durable when serialization returns (TXN-616); reads MUST NOT be redirected to a stale serialized location after move/restore. Cache reuse MUST NOT share mutable configuration instances among callers.

### CONF-104 — Current creation defaults

- **Level:** MUST
- **Status:** designed
- **Since:** 1.0
- **Code:** [ResourceConfiguration.java](../bundles/sirix-core/src/main/java/io/sirix/access/ResourceConfiguration.java):`Builder`; [ResourceConfiguration.java](../bundles/sirix-core/src/main/java/io/sirix/access/ResourceConfiguration.java):`selectDefaultByteHandler`
- **Verified by:** [ResourceConfigurationTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/ResourceConfigurationTest.java); [ResourceSettingsExtensionsTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/ResourceSettingsExtensionsTest.java) **Planned:** ConfigurationDefaultsConformance: clean subprocess per process property, create/serialize/reopen with changed properties; compare all settings.
- **Evidence class:** code+test (source inspection); decided target has unverified implementation gaps
- **Gap/note:** ResourceConfiguration.DEFAULT_HASH_TYPE now resolves sirix.hashType with fallback NONE. Clean-process coverage of all creation defaults remains planned. Node history remains on, and page checksums/salts are independent.

For 1.0, resource creation MUST default node hashing to NONE, as targeted by the accepted full-spec design, and MUST default `descendantCounts` to true (CONF-110). Other creation defaults MUST follow the table below. Existing resources MUST retain their persisted values when process defaults change.

### CONF-105 — Input bounds

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [ResourceConfiguration.java](../bundles/sirix-core/src/main/java/io/sirix/access/ResourceConfiguration.java):`maxNumberOfRevisionsToRestore`; [ResourceConfiguration.java](../bundles/sirix-core/src/main/java/io/sirix/access/ResourceConfiguration.java):`deweyIdSiblingDistance`; [ResourceConfiguration.java](../bundles/sirix-core/src/main/java/io/sirix/access/ResourceConfiguration.java):`canonicalResourceName`
- **Verified by:** [ResourceConfigurationTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/ResourceConfigurationTest.java) **Planned:** ResourceConfigurationBoundaryConformance: every invalid bound, absolute/parent/multipart names, null selectors and unchanged existing resource on rejection.
- **Evidence class:** code+test (source inspection)
- **Gap/note:** Source/test inspection only; round-trip conformance must run for release.

A restore window of zero/negative and a DeweyID sibling distance that is nonpositive or odd MUST fail with IllegalArgumentException. Null enum/pipeline/serializer choices MUST be rejected. Resource names MUST be canonical single relative names and MUST NOT escape or alias their database resource directory.

### CONF-106 — Keep the three projection/body choices

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [ProjectionSlotLayout.java](../bundles/sirix-core/src/main/java/io/sirix/index/projection/ProjectionSlotLayout.java); [ProjectionIndexMetadata.java](../bundles/sirix-core/src/main/java/io/sirix/index/projection/ProjectionIndexMetadata.java):`slotLayout`; [SegmentDictionaryLane.java](../bundles/sirix-core/src/main/java/io/sirix/index/projection/SegmentDictionaryLane.java):`enabled`; [SegmentDictionaryLane.java](../bundles/sirix-core/src/main/java/io/sirix/index/projection/SegmentDictionaryLane.java); [ChunkedBodyConfig.java](../bundles/sirix-core/src/main/java/io/sirix/page/ChunkedBodyConfig.java):`enabled`
- **Verified by:** [ProjectionSlotLayoutTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/projection/ProjectionSlotLayoutTest.java); [SegmentDictionaryLaneTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/projection/SegmentDictionaryLaneTest.java); [SegmentDictionaryLaneEndToEndTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/projection/SegmentDictionaryLaneEndToEndTest.java) **Planned:** ProjectionDefaultConformance: clean process with unset properties, persisted layouts read independently of writer toggles, invalid segment/chunk combination rejected.
- **Evidence class:** code+test (source inspection)
- **Gap/note:** Captain call 7: keep all three as today. This preserves current support and defaults; it does not remove existing column-major reads/builds or promise missing incremental paths.

The existing row-group-major projection default MUST remain unchanged; COLUMN_MAJOR remains its existing opt-in layout and is not newly promised as first-class incremental maintenance by this decision. Segment dictionaries MUST remain opt-in via sirix.projection.segmentDict=false by default. Chunked record bodies MUST remain opt-in via sirix.chunkedBody.enable=false by default. Enabling segment dictionaries without chunked bodies MUST fail rather than emit unreadable pages.

### CONF-107 — Runtime tuning cannot hide persisted requirements

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [ChunkedBodyConfig.java](../bundles/sirix-core/src/main/java/io/sirix/page/ChunkedBodyConfig.java):`enabled`; [PageKind.java](../bundles/sirix-core/src/main/java/io/sirix/page/PageKind.java):`readVersionAndFlagsAllowing`; [StoreFeatures.java](../bundles/sirix-core/src/main/java/io/sirix/page/StoreFeatures.java):`requireReadable`
- **Verified by:** [ChunkedBodyWireFormatTest.java](../bundles/sirix-core/src/test/java/io/sirix/page/chunked/ChunkedBodyWireFormatTest.java); [StoreFeaturesTest.java](../bundles/sirix-core/src/test/java/io/sirix/page/StoreFeaturesTest.java) **Planned:** WriterToggleReadConformance: create under each supported opt-in, reopen with it disabled, compare logical historical content.
- **Evidence class:** code+test (source inspection)
- **Gap/note:** Source/test inspection only; round-trip conformance must run for release.

Writer-policy toggles such as chunked-body enablement MUST affect new writes only; readers MUST select decoders from persisted image metadata. Disabling a writer feature in the process MUST NOT make an existing supported image unreadable. Unsupported persisted features MUST follow FMT-204.

### CONF-108 — Backend selection does not silently fall back

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [StorageType.java](../bundles/sirix-core/src/main/java/io/sirix/io/StorageType.java):`getStorage`; [StorageType.java](../bundles/sirix-core/src/main/java/io/sirix/io/StorageType.java):`getInstance`
- **Verified by:** No existing test mapped. **Planned:** StorageProviderConformance: missing provider, wrong provider name, removed FILE, and correct built-in reopen with identical logical content.
- **Evidence class:** code-only (implementation inspected)
- **Gap/note:** External provider implementations are outside this repository baseline. Their enum names are present but are not evidence of a shipped 1.0 backend implementation.

StorageType.FILE MUST fail explicitly as removed. IO_URING and S3 MUST require their named external provider; if absent, opening MUST fail with an actionable SirixIOException rather than silently opening another backend. The built-in FMT/TXN persistence claims cover FILE_CHANNEL and MEMORY_MAPPED; provider-specific durability needs its own conformance evidence.

### CONF-109 — Required preconditions setting

- **Level:** MUST
- **Status:** proposed
- **Since:** 1.0
- **Code:** [ResourceConfiguration.java](../bundles/sirix-core/src/main/java/io/sirix/access/ResourceConfiguration.java):`JSONNAMES`; [ResourceConfiguration.java](../bundles/sirix-core/src/main/java/io/sirix/access/ResourceConfiguration.java):`serialize`; [ResourceConfiguration.java](../bundles/sirix-core/src/main/java/io/sirix/access/ResourceConfiguration.java):`deserialize`; [AbstractUpdateHandler.kt](../bundles/sirix-rest-api/src/main/kotlin/io/sirix/rest/crud/AbstractUpdateHandler.kt):`checkHashCode`
- **Verified by:** No existing test mapped. **Planned:** RequirePreconditionsSettingConformance: default-off creation omits the member and reproduces the existing settings bytes; enabled creation and a settings rewrite round-trip the value and preserve every other field, resource ID and UUID; a reopened resource keeps its persisted value when the process default differs; a non-boolean value is rejected naming the member; an enabled resource answers a mutating request without a precondition with 428 and an unconditional embedded Java write still succeeds.
- **Evidence class:** doc-only (unverified); decided target has unverified implementation gaps
- **Gap/note:** The member does not exist at this baseline. It is a policy knob rather than a format-affecting choice, so it is the one persisted setting a later configuration rewrite may legitimately change.

Resource settings MUST carry an optional boolean `requirePreconditions`, defaulting to false and omitted from the serialized settings when false, so a resource that never enables it keeps its existing settings bytes. Reopen MUST use the persisted value rather than a process default (CONF-101), and an explicit configuration rewrite MAY change it while preserving every other persisted value. When true, every interface that carries request-level preconditions MUST reject a mutating request that supplies none, before any effect, with the status that interface defines for a missing precondition (REST-204). The setting MUST NOT be interpreted as enforcing a precondition on the embedded Java API: an embedder already holds the writer and is the trust boundary, and internal maintenance writes such as index maintenance, revert and import carry no token. Unknown or non-boolean values MUST be rejected naming the member, under CONF-102.

### CONF-110 — Descendant-count setting

- **Level:** MUST
- **Status:** proposed
- **Since:** 1.0
- **Code:** [ResourceConfiguration.java](../bundles/sirix-core/src/main/java/io/sirix/access/ResourceConfiguration.java):`Builder`, `JSONNAMES`, `serialize`, `deserialize`; [OptionsFactory.java](../bundles/sirix-query/src/main/java/io/sirix/query/json/OptionsFactory.java); [BasicJsonDBStore.java](../bundles/sirix-query/src/main/java/io/sirix/query/json/BasicJsonDBStore.java):`Builder`; [BasicXmlDBStore.java](../bundles/sirix-query/src/main/java/io/sirix/query/node/BasicXmlDBStore.java); [XmlResourceOptions.java](../bundles/sirix-query/src/main/java/io/sirix/query/node/XmlResourceOptions.java); [CreateResource.kt](../bundles/sirix-kotlin-cli/src/main/kotlin/io/sirix/cli/commands/CreateResource.kt); [AbstractCreate.kt](../bundles/sirix-kotlin-cli/src/main/kotlin/io/sirix/cli/commands/AbstractCreate.kt)
- **Verified by:** Written ahead of the implementation and disabled until descendant-count step 2 of [CountSteps.java](../bundles/sirix-core/src/test/java/io/sirix/counts/CountSteps.java): [DescendantCountSettingConformanceTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/DescendantCountSettingConformanceTest.java); [StoreDescendantCountOptionsConformanceTest.java](../bundles/sirix-query/src/test/java/io/sirix/query/StoreDescendantCountOptionsConformanceTest.java); [RestDescendantCountsParameterConformanceTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/crud/RestDescendantCountsParameterConformanceTest.kt); [DescendantCountCliConformanceTest.kt](../bundles/sirix-kotlin-cli/src/test/kotlin/io/sirix/cli/commands/DescendantCountCliConformanceTest.kt). No enabled test is mapped yet. **Planned:** DescendantCountSettingConformance, a test of its own and not an extension of the existing settings tests. Default creation must persist `"descendantCounts":true` immediately after `incarnationId`. An explicit `false` must round-trip through serialize, cold reopen and a settings rewrite, and every other field, the resource ID and the UUID must stay unchanged. A ROLLING `hashKind` combined with `false` must be refused with an invalid-argument error naming both settings, with no resource directory created. Run the refusal through the Java builder, both store builders, the `jn:store` and `xn:store` options, REST creation and both CLI create commands. A ROLLING resource created without the option must persist true. A settings document whose member is absent, duplicated, a string `"true"` or a number must be refused, with the member named and the document unchanged; so must a document that combines ROLLING with `false`. Assert that no API, reopen, truncate, backup restore or configuration rewrite changes the persisted value. In a clean subprocess, set `sirix.hashType=ROLLING` and assert that the default stays true and that no system property changes `descendantCounts`.
- **Evidence class:** doc-only (unverified); decided target has unverified implementation gaps
- **Gap/note:** Decided by the captain on 2026-11-28 (Q3 A). The member does not exist at this baseline: counts are stored and maintained only when `hashKind` is not NONE, and `HashType.NONE` is the 1.0 default (CONF-104). With the new setting, counts and node hashes are stored and maintained independently, except that hashes require counts. No process-wide system property selects the value in 1.0: the captain rejected a JVM-wide default as the mechanism (option Q3 C), and none is added beside the per-resource choice.

Resource settings MUST carry a required boolean member `descendantCounts`. It is chosen at resource
creation, persisted with the other format-affecting choices (CONF-101), and it decides whether
container records store a descendant count (FMT-501) and whether writers maintain it (TXN-901 to
TXN-906). It MUST default to true. It MUST be true whenever `hashKind` is not NONE, because a
container's own hash covers its descendant count. A creation request that combines ROLLING
with `descendantCounts` false MUST be refused before anything is created, with the
interface's invalid-argument error naming both settings (IllegalArgumentException in Java, 400 on
REST). It MUST NOT be accepted by silently turning counts on. A settings document that carries
that combination MUST be refused on read.

The value MUST NOT change after creation. No configuration rewrite, reopen, process default,
truncate or backup restore may change it, and no API changes it. A resource that needs the other
value is created again and filled by export and import (FMT-402). Reopen MUST use the persisted
value (CONF-101). The writer MUST always emit the member, whether true or false. An absent,
duplicated or non-boolean member MUST be refused, naming the member, without rewriting the
document. There is no read default: a default would decode container records under the wrong
layout (FMT-501).

Every surface that creates resources MUST expose the setting under that name, with that default
and that refusal:

- the Java `ResourceConfiguration.Builder` (JAPI-112);
- the `BasicJsonDBStore` and `BasicXmlDBStore` builders, and the `jn:store` and `xn:store`
  options, where the value must be the boolean `descendantCounts` (anything else is refused as a
  non-boolean option);
- REST resource creation (REST-214);
- the Kotlin CLI commands that create resources (`create`, `create-resource`), through an option
  `--descendant-counts` that takes `true` or `false` and refuses any other value before creating
  anything.

### CONF-111 — Supported hash kinds

- **Level:** MUST
- **Status:** proposed
- **Since:** 1.0
- **Code:** [HashType.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/node/HashType.java); [ResourceConfiguration.java](../bundles/sirix-core/src/main/java/io/sirix/access/ResourceConfiguration.java):`Builder`, `serialize`, `deserialize`, `defaultHashType`; [OptionsFactory.java](../bundles/sirix-query/src/main/java/io/sirix/query/json/OptionsFactory.java); [BasicJsonDBStore.java](../bundles/sirix-query/src/main/java/io/sirix/query/json/BasicJsonDBStore.java):`Builder`; [BasicXmlDBStore.java](../bundles/sirix-query/src/main/java/io/sirix/query/node/BasicXmlDBStore.java):`Builder`; [XmlResourceOptions.java](../bundles/sirix-query/src/main/java/io/sirix/query/node/XmlResourceOptions.java); [CreateResource.kt](../bundles/sirix-kotlin-cli/src/main/kotlin/io/sirix/cli/commands/CreateResource.kt); [AbstractCreate.kt](../bundles/sirix-kotlin-cli/src/main/kotlin/io/sirix/cli/commands/AbstractCreate.kt)
- **Verified by:** Written ahead of the implementation and disabled until descendant-count step 1 of [CountSteps.java](../bundles/sirix-core/src/test/java/io/sirix/counts/CountSteps.java): [HashKindConfigurationConformanceTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/HashKindConfigurationConformanceTest.java); [StoreHashKindOptionsConformanceTest.java](../bundles/sirix-query/src/test/java/io/sirix/query/StoreHashKindOptionsConformanceTest.java); [RestHashKindParameterConformanceTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/crud/RestHashKindParameterConformanceTest.kt); [DescendantCountCliConformanceTest.kt](../bundles/sirix-kotlin-cli/src/test/kotlin/io/sirix/cli/commands/DescendantCountCliConformanceTest.kt). No enabled test is mapped yet. **Planned:** HashKindConfigurationConformance. For JSON and XML, create, serialize and reopen with NONE and ROLLING and assert the persisted choice, with NONE as the unset default. A settings document carrying POSTORDER or an unknown hash kind must be refused with the member and value named, leaving the settings and resource bytes unchanged. Creation with POSTORDER or an unknown kind must fail before creating or replacing any database, resource or upload file. Run the refusals through the Java parsing/builder path, both store builders, `jn:store` and `xn:store` options, REST creation and both CLI creation commands. In clean subprocesses, exercise `sirix.hashType` and the query stores' legacy `hashType` override with NONE, ROLLING, POSTORDER and an unknown value. Supported choices must retain their existing precedence; unsupported choices must fail before creation rather than fall back to a default. API and HTTP details belong to JAPI-113 and REST-216.
- **Evidence class:** doc-only (unverified); decided target has unverified implementation gaps
- **Gap/note:** Decided by the captain on 2026-11-28, before the format freeze. POSTORDER is removed from 1.0. The enum, parsers and hash maintenance still support it at this baseline; removal follows in a separate implementation PR. There is no compatibility requirement for pre-1.0 stores (FMT-401).

The persisted `hashKind` domain MUST be exactly NONE and ROLLING. Its creation default MUST be
NONE (CONF-104). ROLLING is the only enabled hash kind and requires counts (CONF-110).
A settings document carrying POSTORDER or any other unsupported value MUST be refused on read,
naming `hashKind` and the rejected value, without rewriting the document or changing the resource.
1.0 MUST NOT provide a reader, writer, option or compatibility path for POSTORDER.

Every creation surface that accepts a hash-kind value MUST enforce this domain before any side
effect. An unsupported choice MUST be refused with an invalid-argument error naming the choice
and the supported kinds, NONE and ROLLING. It MUST NOT be replaced by a default. This applies to:

- `ResourceConfiguration.Builder.hashKind` and `HashType.fromString` (JAPI-113);
- `BasicJsonDBStore.Builder` and `BasicXmlDBStore.Builder`;
- the `hashType` option of `jn:store` and `xn:store`;
- REST resource creation (REST-216);
- the Kotlin CLI commands `create` and `create-resource`;
- `sirix.hashType` and the query stores' legacy `hashType` process override.

### CONF-201 — Dispatcher queue and close defaults

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [DatabaseNotifications.java](../bundles/sirix-core/src/main/java/io/sirix/access/DatabaseNotifications.java):constructors, `setCloseTimeout`
- **Verified by:** [DatabaseNotificationLifecycleTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/DatabaseNotificationLifecycleTest.java):`notificationCapacityMustBePositive`, `capacityCoversMixedBacklogsAndAbandonment`, `unreturnedDeliveryRetainsReadersDropsQueueAndAllowsRetry`, `invalidTimeoutAdjustmentPreservesTheConfiguredTimeout`
- **Evidence class:** code+test (source inspection)
- **Gap/note:** Custom capacity, invalid non-positive capacity and bounded close have mapped regressions. Exhaustive property parsing/default and timeout-boundary coverage is not asserted.

Notification retention MUST default to 1,024 jobs per database, configurable before database open with `sirix.notifications.capacity`, a positive Java `int`. The callback close timeout MUST default to 5,000 milliseconds, configurable with `sirix.notifications.closeTimeoutMillis`; `DatabaseNotifications.setCloseTimeout(Duration)` also permits adjustment. A timeout MUST be positive and representable in nanoseconds. The system property is read as a Java `long` millisecond value; an absent or unparsable value uses the default. An unparsable capacity is rejected. Invalid ranges MUST reject dispatcher construction or timeout adjustment rather than permit unbounded waiting. Retention, overflow and close ownership follow [TXN-803–806](TXN-transactions-durability.md#txn-803--bounded-listener-shutdown).

## Persisted resource schema (CONF-102)

Prefix fields appear in this order. Names are exact, including legacy spelling.

| JSON member | Type / value domain |
|---|---|
| binaryEncoding | enum name, currently V0 |
| revisioning | object: revisioningClass (VersioningType name), numbersOfRevisiontoRestore (positive integer) |
| byteHandlerClasses | ordered array of handler-class keyed objects; ByteHandlerKind codec |
| storageKind | StorageType enum name |
| hashKind | NONE or ROLLING only; every other value is refused without rewriting (CONF-111) |
| hashFunction | writer emits XX3; reader also accepts legacy case-insensitive strings containing xx3 |
| compression | boolean (text compression) |
| pathSummary | boolean |
| resourceID | integer |
| deweyIDsStored | boolean |
| persistenter | RecordSerializer implementation class name |
| storeDiffs | boolean |
| customCommitTimestamps | boolean |
| storeNodeHistory | boolean |
| storeChildCount | boolean |

| Tail member | Type | Omitted-field read default |
|---|---|---|
| stringCompressionType | enum name | NONE |
| deweyIdSiblingDistance | even positive integer | 16 |
| verifyChecksumsOnRead | boolean | true |
| hashAlgorithm | enum name | XXH3 |
| validTimeConfig | object with string validFromPath and validToPath | absent/disabled |
| pathStatistics | boolean | false |
| repairBulkInsertHashes | boolean | false |
| resourceUuid | nonzero UUID string | required for 1.0; an absent or zero value is refused under FMT-102/401, with no read default |
| regionCompression | enum name | LZ77 |
| aggregateKernel | boolean | false |
| saltRecordPages | boolean | true |
| incarnationId | 16-digit lowercase hexadecimal string encoding an unsigned 64-bit id | required for 1.0; generated under FMT-209, with no absent-value default |
| descendantCounts | boolean; true whenever `hashKind` is not NONE | required for 1.0, always written; absent, duplicated or non-boolean is refused, with no read default (CONF-110) |
| requirePreconditions | boolean | false; omitted when false |
| extensions | object, arbitrary optional nested values | absent; skipped, not retained |

## Creation defaults (CONF-104, CONF-106)

| Setting | Current default |
|---|---|
| storage / versioning / restore window | FILE_CHANNEL / SLIDING_SNAPSHOT / 3 |
| binary version / record serializer | V0 / NodeSerializerImpl |
| node hashing | sirix.hashType fallback NONE; only NONE and ROLLING are accepted (CONF-111); hash function XX3 |
| descendant counts | true; must be true when node hashing is not NONE; no process property (CONF-110) |
| byte pipeline | sirix.compression, fallback none (empty pipeline); lz4 is selectable |
| text compression / string compression | false / NONE |
| region compression / read checksum algorithm | LZ77 / XXH3 |
| verifyChecksumsOnRead / saltRecordPages | true / true |
| path summary / path statistics | true / false |
| DeweyIDs / sibling distance | false / 16 |
| storeDiffs / storeNodeHistory / storeChildCount | true / true / true |
| custom commit timestamps / aggregate kernel / repair bulk hashes | false / false / false |
| resourceUuid | newly generated UUID at creation |
| segment dictionary / chunked body writer toggles | false / false |
| require preconditions | false |
| incarnation id | independent uniform 64-bit draw from a cryptographically secure RNG at creation (FMT-209) |

## Deferred work

Default-off hashing, complete valid-time pair validation, database settings parser strictness,
the `requirePreconditions` member of CONF-109, the `descendantCounts` member and its creation surfaces of CONF-110,
POSTORDER removal and supported-kind validation on every surface under CONF-111, and dispatcher
configuration keys/ranges remain implementation/verification work. Serializer and byte-handler internals remain outside the stable core under JAPI-109. Runtime tuning property enumeration beyond these format-affecting choices
is a later CONF extension, not an implicitly frozen API.

## Traceability

| Requirement | Existing or planned verification | Status |
|---|---|---|
| CONF-101 | [ResourceConfigurationTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/ResourceConfigurationTest.java); [DatabaseConfigurationTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/conf/DatabaseConfigurationTest.java); [SuperblockResourceUuidTest.java](../bundles/sirix-core/src/test/java/io/sirix/io/SuperblockResourceUuidTest.java); [BackupRestoreTest.java](../bundles/sirix-core/src/test/java/io/sirix/backup/BackupRestoreTest.java) | partial |
| CONF-102 | See [CONF-102 evidence and remaining gaps](#conf-102--resource-settings-schema). | partial |
| CONF-103 | [DatabaseConfigurationTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/conf/DatabaseConfigurationTest.java); [BackupRestoreTest.java](../bundles/sirix-core/src/test/java/io/sirix/backup/BackupRestoreTest.java) **Planned:** DatabaseSettingsConformance: atomic replacement under concurrent readers, moved/copied directory with old source present, cache mutation isolation and invalid JSON. | partial |
| CONF-104 | [ResourceConfigurationTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/ResourceConfigurationTest.java); [ResourceSettingsExtensionsTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/ResourceSettingsExtensionsTest.java) **Planned:** ConfigurationDefaultsConformance: clean subprocess per process property, create/serialize/reopen with changed properties; compare all settings. | designed |
| CONF-105 | [ResourceConfigurationTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/ResourceConfigurationTest.java) **Planned:** ResourceConfigurationBoundaryConformance: every invalid bound, absolute/parent/multipart names, null selectors and unchanged existing resource on rejection. | partial |
| CONF-106 | [ProjectionSlotLayoutTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/projection/ProjectionSlotLayoutTest.java); [SegmentDictionaryLaneTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/projection/SegmentDictionaryLaneTest.java); [SegmentDictionaryLaneEndToEndTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/projection/SegmentDictionaryLaneEndToEndTest.java) **Planned:** ProjectionDefaultConformance: clean process with unset properties, persisted layouts read independently of writer toggles, invalid segment/chunk combination rejected. | partial |
| CONF-107 | [ChunkedBodyWireFormatTest.java](../bundles/sirix-core/src/test/java/io/sirix/page/chunked/ChunkedBodyWireFormatTest.java); [StoreFeaturesTest.java](../bundles/sirix-core/src/test/java/io/sirix/page/StoreFeaturesTest.java) **Planned:** WriterToggleReadConformance: create under each supported opt-in, reopen with it disabled, compare logical historical content. | partial |
| CONF-108 | No existing test mapped. **Planned:** StorageProviderConformance: missing provider, wrong provider name, removed FILE, and correct built-in reopen with identical logical content. | partial |
| CONF-109 | No existing test mapped. **Planned:** RequirePreconditionsSettingConformance: omitted-when-false byte identity, round trip and rewrite, persisted value over process default, invalid value rejection, 428 for a request without a precondition and an unaffected embedded Java write. | proposed |
| CONF-110 | No existing test mapped. **Planned:** DescendantCountSettingConformance: default true persisted after `incarnationId`, explicit false round trip and rewrite, hash-and-no-counts refusal on every creation surface and on read, absent/duplicate/non-boolean member refusal, immutability across rewrite, reopen, truncate and restore, no process property. | proposed |
| CONF-111 | No existing test mapped. **Planned:** HashKindConfigurationConformance: NONE/ROLLING creation and cold reopen, default NONE, POSTORDER/unknown refusal on read and every creation surface before side effects, unchanged bytes on refusal, process-property validation and precedence. | proposed |
| CONF-201 | See [requirement mapping](#conf-201--dispatcher-queue-and-close-defaults). | partial |
