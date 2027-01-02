# CONF — Persisted configuration

Spec target: **1.0.0**. Chapter status: **Draft for adoption before the
freeze of the 1.0 formats**. Code baseline: `13f65148b117b9c8e1858a7f1510d2f65501bad9` (17 November 2026).
[Conventions](CONV-conventions.md) define requirement status, evidence and conformance.
Existing test links are evidence inventories, not assertions that tests passed in this task.

## Scope

P0 database/resource settings, format identity, defaults, validation and accepted opt-in policies, including the `descendantCounts` creation choice (CONF-110), the two supported hash kinds (CONF-111) and the names of formats that settings hold (CONF-113), the checksums of the text files of a store (CONF-114), and the names an index catalogue may hold (CONF-115). General tuning knobs are outside this persisted-settings freeze slice.

## Requirements

### CONF-101 — Persisted settings own format identity

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [ResourceConfiguration.java](../bundles/sirix-core/src/main/java/io/sirix/access/ResourceConfiguration.java):`serialize`; [ResourceConfiguration.java](../bundles/sirix-core/src/main/java/io/sirix/access/ResourceConfiguration.java):`deserialize`; [DatabaseConfiguration.java](../bundles/sirix-core/src/main/java/io/sirix/access/DatabaseConfiguration.java):`deserializeOnce`
- **Verified by:** [ResourceConfigurationTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/ResourceConfigurationTest.java); [DatabaseConfigurationTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/conf/DatabaseConfigurationTest.java); [SuperblockResourceUuidTest.java](../bundles/sirix-core/src/test/java/io/sirix/io/SuperblockResourceUuidTest.java); [BackupRestoreTest.java](../bundles/sirix-core/src/test/java/io/sirix/backup/BackupRestoreTest.java)
- **Evidence class:** code+test (source inspection)
- **Gap/note:** Source/test inspection only; round-trip conformance must run for release.

Resource creation MUST persist the selected configuration in ressetting.obj, contents and directory entry durable before creation returns (TXN-616). Reopen MUST use those persisted format-affecting choices rather than current process defaults. Rewriting a configuration MUST preserve its known values, resource ID and UUID; copying or moving a database MUST bind I/O to the actual directory opened. No settings file holds the place of its own database or resource (CONF-113).

### CONF-102 — Resource settings schema

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [ResourceConfiguration.java](../bundles/sirix-core/src/main/java/io/sirix/access/ResourceConfiguration.java):`JSONNAMES`; [ResourceConfiguration.java](../bundles/sirix-core/src/main/java/io/sirix/access/ResourceConfiguration.java):`expectField`; [ResourceConfiguration.java](../bundles/sirix-core/src/main/java/io/sirix/access/ResourceConfiguration.java):`serialize`; [ResourceConfiguration.java](../bundles/sirix-core/src/main/java/io/sirix/access/ResourceConfiguration.java):`deserialize`
- **Verified by:** [ResourceSettingsExtensionsTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/ResourceSettingsExtensionsTest.java); [IncarnationIdConformanceTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/IncarnationIdConformanceTest.java); [HashFunctionSettingConformanceTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/HashFunctionSettingConformanceTest.java)
- **Evidence class:** code+test (source inspection)
- **Gap/note:** extensions is an optional metadata escape hatch and is not retained by this reader. It cannot carry required decoding semantics; use FMT feature negotiation. Partial valid-time pairs currently become disabled; stricter valid-time schema policy is deferred with the broader P1 valid-time contract. The required `incarnationId` member is written and validated on read: absent, duplicated, non-string, wrong-length or non-lowercase-hex values are refused without rewriting the document (FMT-209).

The resource-settings writer MUST emit the names, nesting and types in the table below, including the historical spelling `numbersOfRevisiontoRestore`. Required fields MUST be read in the established prefix order; only tail fields with a documented read default may be omitted. Unknown fields MUST fail with their name except an object-valued `extensions` field, whose contents are skipped. Unknown nested revisioning/valid-time fields MUST fail. The `hashKind` value domain and refusal of unknown values follow CONF-111. The `incarnationId` member MUST be persisted as a 16-digit lowercase hexadecimal string, because JSON numbers cannot safely represent every unsigned 64-bit value; its generation and lifecycle follow FMT-209.

### CONF-103 — Database settings

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [DatabaseConfiguration.java](../bundles/sirix-core/src/main/java/io/sirix/access/DatabaseConfiguration.java):`serialize`; [DatabaseConfiguration.java](../bundles/sirix-core/src/main/java/io/sirix/access/DatabaseConfiguration.java):`deserializeOnce`
- **Verified by:** [DatabaseSettingsFormConformanceTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/DatabaseSettingsFormConformanceTest.java) (each member missing, renamed, moved or of a wrong kind); [DatabaseConfigurationTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/conf/DatabaseConfigurationTest.java); [BackupRestoreTest.java](../bundles/sirix-core/src/test/java/io/sirix/backup/BackupRestoreTest.java) **Planned:** DatabaseSettingsConformance: atomic replacement under concurrent readers, moved/copied directory with old source present, cache mutation isolation and invalid JSON.
- **Evidence class:** code+test (source inspection)
- **Gap/note:** Until the format audit (S3) the parser checked the names with `assert` only, so a build without assertions took the next value for a member whatever its name was.

dbsetting.obj MUST carry ID (maximum resource ID), databaseId (database identity, -1 when none is assigned), databaseType, maxSegmentAllocationSize and the checksum (CONF-114), in this order and nothing else. A reader MUST refuse a missing, misplaced or unknown member, an unknown databaseType and a value of the wrong kind with a message that names the file and the member. Serialization MUST write a temporary file, force its contents and atomically replace the settings file, and the replacement MUST be durable when serialization returns (TXN-616); it holds no path of the database (CONF-113), so a moved or restored directory is read where it lies. Cache reuse MUST NOT share mutable configuration instances among callers.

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
- **Gap/note:** Maintainer call 7: keep all three as today. This preserves current support and defaults; it does not remove existing column-major reads/builds or promise missing incremental paths.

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
- **Status:** partial
- **Since:** 1.0
- **Code:** [ResourceConfiguration.java](../bundles/sirix-core/src/main/java/io/sirix/access/ResourceConfiguration.java):`requiresPreconditions`, `publishRequirePreconditions`, `serialize`, `deserialize`; [ConditionalWrite.kt](../bundles/sirix-rest-api/src/main/kotlin/io/sirix/rest/crud/ConditionalWrite.kt):`checkWritePrecondition`, `requireNoStrictResource`, `requireNoStrictReplacement`; [AbstractCreateHandler.kt](../bundles/sirix-rest-api/src/main/kotlin/io/sirix/rest/crud/AbstractCreateHandler.kt):`createAndWriteResource`, `handleUploads`
- **Verified by:** [RequirePreconditionsSettingConformanceTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/RequirePreconditionsSettingConformanceTest.java) (default-off creation omits the member, enable then disable reproduces the original settings bytes, enabled creation and a rewrite round-trip the value and preserve every other field, an open session adopts a published policy, a non-boolean and a duplicate member are rejected naming it, an embedded Java write is not bound); [RequiredPreconditionHttpTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/crud/RequiredPreconditionHttpTest.kt) (428 for an update and a subtree delete without a precondition); [ConditionalWriteRouteTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/crud/ConditionalWriteRouteTest.kt) (428 for a delete that removes the resource, its database or every database, in both hash modes); [PutConditionalReplaceTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/crud/PutConditionalReplaceTest.kt) (428 for a `PUT` replacement and for a multipart upload naming the resource, the setting surviving a replacement, and the legacy request `ETag` header satisfying none of it) **Planned:** RequirePreconditionsSettingConformance remainder: a reopened resource keeps its persisted value when a process default differs.
- **Evidence class:** code+test (source inspection)
- **Gap/note:** Implemented as an optional settings member written only when true, set at creation through the builder and changed later by `publishRequirePreconditions`, which replaces the settings file atomically and leaves every other member as it was. No process default exists, so the persisted value is the only source. It is a policy knob rather than a format-affecting choice, so it is the one persisted setting a later configuration rewrite may legitimately change. REST enforces it on node update and delete, on the delete of a whole resource, on the revert route, on the create-or-replace route (REST-217) and on every write a query performs (REST-212); a delete that would remove a database holding such a resource, and a multipart upload naming it, are refused with 428 before anything is removed or imported, because neither addresses a resource a token could be about. A `PUT` replacement carries the setting over to the resource it publishes, so the request that discards a protected history does not drop the protection of the next one. No REST route sets it.

Resource settings MUST carry an optional boolean `requirePreconditions`, defaulting to false and omitted from the serialized settings when false, so a resource that never enables it keeps its existing settings bytes. Reopen MUST use the persisted value rather than a process default (CONF-101), and an explicit configuration rewrite MAY change it while preserving every other persisted value. When true, every interface that carries request-level preconditions MUST reject a mutating request that supplies none, before any effect, with the status that interface defines for a missing precondition (REST-204); the create-or-replace route of REST-217 is one of them, and a request that replaces such a resource MUST publish a replacement that carries the setting, so the protection survives the history it replaced. An interface that carries no request-level precondition at all, such as a multipart upload, MUST refuse to replace such a resource rather than replace it unconditionally. The setting MUST NOT be interpreted as enforcing a precondition on the embedded Java API: an embedder already holds the writer and is the trust boundary, and internal maintenance writes such as index maintenance, revert and import carry no token. Unknown or non-boolean values MUST be rejected naming the member, under CONF-102.

### CONF-110 — Descendant-count setting

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [ResourceConfiguration.java](../bundles/sirix-core/src/main/java/io/sirix/access/ResourceConfiguration.java):`Builder`, `JSONNAMES`, `serialize`, `deserialize`; [OptionsFactory.java](../bundles/sirix-query/src/main/java/io/sirix/query/json/OptionsFactory.java); [BasicJsonDBStore.java](../bundles/sirix-query/src/main/java/io/sirix/query/json/BasicJsonDBStore.java):`Builder`; [BasicXmlDBStore.java](../bundles/sirix-query/src/main/java/io/sirix/query/node/BasicXmlDBStore.java); [XmlResourceOptions.java](../bundles/sirix-query/src/main/java/io/sirix/query/node/XmlResourceOptions.java); [DescendantCountSupport.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/node/DescendantCountSupport.java):`refusedCombination`, `requireCountsWithHashes`; [XmlStoreOptions.java](../bundles/sirix-query/src/main/java/io/sirix/query/node/XmlStoreOptions.java):`of`; [CliArgType.kt](../bundles/sirix-kotlin-cli/src/main/kotlin/io/sirix/cli/parser/CliArgType.kt):`StrictBoolean`; [CliCommand.kt](../bundles/sirix-kotlin-cli/src/main/kotlin/io/sirix/cli/commands/CliCommand.kt):`requireCountsWithHashes`; [CreateResource.kt](../bundles/sirix-kotlin-cli/src/main/kotlin/io/sirix/cli/commands/CreateResource.kt); [AbstractCreate.kt](../bundles/sirix-kotlin-cli/src/main/kotlin/io/sirix/cli/commands/AbstractCreate.kt)
- **Verified by:** [DescendantCountSettingConformanceTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/DescendantCountSettingConformanceTest.java):`defaultCreationPersistsTrueAfterIncarnationId`, `explicitFalseRoundTripsAndLeavesEveryOtherFieldUnchanged`, `rollingWithoutCountsIsRefusedBeforeAnythingIsCreated`, `rollingWithoutTheOptionPersistsTrue`, `malformedMembersAreRefusedOnReadWithoutRewriting`, `noOperationChangesThePersistedValue`, `noProcessPropertySelectsTheValue`; [StoreDescendantCountOptionsConformanceTest.java](../bundles/sirix-query/src/test/java/io/sirix/query/StoreDescendantCountOptionsConformanceTest.java):`jsonStoreBuilderDefaultAndExplicitValue`, `xmlStoreBuilderDefaultAndExplicitValue`, `storeBuildersRefuseHashesWithoutCounts`, `jsonStoreOptionIsPersisted`, `jsonStoreOptionRefusals`, `xmlStoreOption`; [RestDescendantCountsParameterConformanceTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/crud/RestDescendantCountsParameterConformanceTest.kt):`acceptedCreationPersistsTheValue`, `refusedValueLeavesNothingBehind`, `replacementDoesNotInheritTheReplacedValue`; [DescendantCountCliConformanceTest.kt](../bundles/sirix-kotlin-cli/src/test/kotlin/io/sirix/cli/commands/DescendantCountCliConformanceTest.kt):`createPersistsTheOption`, `createResourcePersistsTheOption`, `nonBooleanValuesAreRefused`, `hashesWithoutCountsAreRefused`, `hashTypeOptionDecidesWhetherCountsAreRequired`; enabled since descendant-count step 2 of [CountSteps.java](../bundles/sirix-core/src/test/java/io/sirix/counts/CountSteps.java). The builder cases `builderAndAccessorReportTheSetting` and `buildRefusesHashesWithoutCounts` of [DescendantCountApiConformanceTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/node/DescendantCountApiConformanceTest.java) are listed under [JAPI-112](JAPI-java-api.md#japi-112--descendant-count-option-and-honest-refusal), and the REST test inventory under [REST-214](REST-api.md#rest-214--descendant-count-creation-parameter). Default creation persists `"descendantCounts":true` immediately after `incarnationId`. An explicit `false` round-trips through serialize, cold reopen and a settings rewrite, and every other field, the resource ID and the UUID stay unchanged. A ROLLING `hashKind` combined with `false` is refused with an invalid-argument error naming both settings, with no resource directory created, through the Java builder, both store builders, the `jn:store` and `xn:store` options, REST creation and both CLI create commands. On the command line the refused pair is the chosen one: `--hash-type NONE` with `--descendant-counts false` is created in a process whose `sirix.hashType` is ROLLING. A ROLLING resource created without the option persists true. A settings document whose member is absent, duplicated, a string `"true"` or a number is refused, with the member named and the document unchanged; so is a document that combines ROLLING with `false`. No reopen, truncate, revert, backup restore or settings rewrite changes the persisted value. In a clean subprocess with `sirix.hashType=ROLLING` the default stays true, and no system property changes `descendantCounts`.
- **Evidence class:** code+test (source inspection)
- **Gap/note:** Decided by the maintainer on 2026-11-28 (Q3 A). The member exists since descendant-count step 2: it is always written, has no read default, and every listed surface exposes it. Counts and node hashes are stored and maintained independently, except that hashes require counts. ROLLING with `descendantCounts` false is refused by the Java builder, the settings reader, both store builders, the `jn:store` and `xn:store` options and both CLI commands through one shared check (`DescendantCountSupport`); REST creation refuses it in `requestedDescendantCounts`, before anything is created. No process-wide system property selects the value in 1.0: the maintainer rejected a JVM-wide default as the mechanism (option Q3 C), and none is added beside the per-resource choice.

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
- **Status:** partial
- **Since:** 1.0
- **Code:** [HashType.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/node/HashType.java); [ResourceConfiguration.java](../bundles/sirix-core/src/main/java/io/sirix/access/ResourceConfiguration.java):`Builder`, `serialize`, `deserialize`, `parseHashKind`, `defaultHashType`; [OptionsFactory.java](../bundles/sirix-query/src/main/java/io/sirix/query/json/OptionsFactory.java):`toHashType`; [BasicJsonDBStore.java](../bundles/sirix-query/src/main/java/io/sirix/query/json/BasicJsonDBStore.java):`Builder.processHashType`; [BasicXmlDBStore.java](../bundles/sirix-query/src/main/java/io/sirix/query/node/BasicXmlDBStore.java):`Builder.processHashType`; [XmlResourceOptions.java](../bundles/sirix-query/src/main/java/io/sirix/query/node/XmlResourceOptions.java):`with`; [XmlStoreOptions.java](../bundles/sirix-query/src/main/java/io/sirix/query/node/XmlStoreOptions.java):`of`; [CliArgType.kt](../bundles/sirix-kotlin-cli/src/main/kotlin/io/sirix/cli/parser/CliArgType.kt):`NodeHashType`; [CliCommand.kt](../bundles/sirix-kotlin-cli/src/main/kotlin/io/sirix/cli/commands/CliCommand.kt):`requireSupportedHashKind`, `chosenHashType`; [CreateResource.kt](../bundles/sirix-kotlin-cli/src/main/kotlin/io/sirix/cli/commands/CreateResource.kt); [AbstractCreate.kt](../bundles/sirix-kotlin-cli/src/main/kotlin/io/sirix/cli/commands/AbstractCreate.kt)
- **Verified by:** [HashKindConfigurationConformanceTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/HashKindConfigurationConformanceTest.java); [StoreHashKindOptionsConformanceTest.java](../bundles/sirix-query/src/test/java/io/sirix/query/StoreHashKindOptionsConformanceTest.java); [DescendantCountCliConformanceTest.kt](../bundles/sirix-kotlin-cli/src/test/kotlin/io/sirix/cli/commands/DescendantCountCliConformanceTest.kt):`supportedHashKindsArePersisted`, `unsupportedHashKindsAreRefused`, `hashTypeOptionTakesPrecedenceOverTheProcessProperty`, `usageStatesTheDomainAndTheDefault`; [HashTypeOptionCommandTest.kt](../bundles/sirix-kotlin-cli/src/test/kotlin/io/sirix/cli/commands/HashTypeOptionCommandTest.kt); enabled since descendant-count step 1 of [CountSteps.java](../bundles/sirix-core/src/test/java/io/sirix/counts/CountSteps.java). For the REST test inventory, see [REST-216](REST-api.md#rest-216--supported-hash-kind-creation-parameter). For JSON and XML, NONE and ROLLING are created, serialized and reopened with the persisted choice, with NONE as the unset default. A settings document carrying POSTORDER or an unknown hash kind is refused with the member and value named, leaving the settings and resource bytes unchanged. Creation with POSTORDER or an unknown kind fails before creating or replacing any database, resource or upload file, through the Java parsing/builder path, both store builders, the `jn:store` and `xn:store` options, REST creation and both CLI creation commands. Clean subprocesses exercise `sirix.hashType` and the query stores' legacy `hashType` override with NONE, ROLLING, POSTORDER and an unknown value: supported choices retain their precedence, and unsupported choices fail before creation rather than fall back to a default. API and HTTP details belong to JAPI-113 and REST-216.
- **Evidence class:** code+test (source inspection)
- **Gap/note:** Decided by the maintainer on 2026-11-28, before the format freeze. POSTORDER is removed from 1.0: the enum, the parsers and the hash maintenance no longer know it. There is no compatibility requirement for pre-1.0 stores (FMT-401). The persisted value is matched exactly as the writer spells it; creation surfaces match without regard to letter case, as before.

The persisted `hashKind` domain MUST be exactly NONE and ROLLING. Its creation default MUST be
NONE (CONF-104). ROLLING is the only enabled hash kind and requires counts (CONF-110).
A settings document carrying POSTORDER or any other unsupported value MUST be refused on read,
naming `hashKind` and the rejected value, without rewriting the document or changing the resource.
1.0 MUST NOT provide a reader, writer, option or compatibility path for POSTORDER.

Every creation surface that accepts a hash-kind value MUST enforce this domain before any side
effect. An unsupported choice MUST be refused with an invalid-argument error naming the choice
and the supported kinds, NONE and ROLLING. It MUST NOT be replaced by a default. This applies to:

- `ResourceConfiguration.Builder.hashType` and `HashType.fromString` (JAPI-113);
- `BasicJsonDBStore.Builder` and `BasicXmlDBStore.Builder`;
- the `hashType` option of `jn:store` and `xn:store`;
- REST resource creation (REST-216);
- the Kotlin CLI commands `create` and `create-resource`, through an option `--hash-type`;
- `sirix.hashType` and the query stores' legacy `hashType` process override.

A creation surface that offers the choice MUST name it `hashType` (`--hash-type` on the command
line), so that one name turns hashes on everywhere. The persisted settings member keeps its name
`hashKind` (CONF-102). An explicit choice for a resource MUST take precedence over a process
property. The CLI help text and the Java builder documentation MUST state the default, NONE unless
`sirix.hashType` names another kind.

### CONF-112 — Valid-time paths of an XML resource

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [XmlValidTimePath.java](../bundles/sirix-core/src/main/java/io/sirix/access/XmlValidTimePath.java); [XmlValidTimePaths.java](../bundles/sirix-core/src/main/java/io/sirix/access/XmlValidTimePaths.java); [ValidTimeConfig.java](../bundles/sirix-core/src/main/java/io/sirix/access/ValidTimeConfig.java):`withConventionalXmlPaths`; [LocalDatabase.java](../bundles/sirix-core/src/main/java/io/sirix/access/LocalDatabase.java):`createResourceQuiescent`; [XmlStoreOptions.java](../bundles/sirix-query/src/main/java/io/sirix/query/node/XmlStoreOptions.java)
- **Verified by:** [XmlValidTimePathTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/XmlValidTimePathTest.java); [XmlValidTimeCreationTest.java](../bundles/sirix-query/src/test/java/io/sirix/query/function/xml/temporal/XmlValidTimeCreationTest.java); **Planned:** the automatic index in the revision that stores the document, with VER-403
- **Evidence class:** code+test (source inspection)
- **Gap/note:** The settings members stay `validFromPath` and `validToPath` (CONF-102). JSON paths are unchanged. Not implemented: `autoCreateValidTimeIndex`. It is not accepted until the index exists (VER-403) and is refused as an unknown option, with `true` and with `false`; it arrives with the index.

In an XML database each of the two paths MUST be one step, relative to the record element:

| Path | Selects |
|---|---|
| `@validFrom` | the attribute `validFrom` in no namespace |
| `@Q{http://example.org/t}validFrom` | that attribute in a namespace |
| `validFrom` | the direct child element in no namespace |
| `Q{http://example.org/t}validFrom` | that child element in a namespace |

The local name MUST be an NCName and the URI MUST NOT contain a brace. Both paths MUST be of the same
kind, both attributes or both child elements, and MUST differ. Creating an XML resource with any
other path MUST fail before the resource exists, and the error MUST name the path. The conventional
paths of an XML resource are `@_validFrom` and `@_validTo`.

`xn:store` and `xn:load` MUST accept valid-time configuration through
[XML creation options](../docs/STORE_LOAD_FUNCTIONS_SPEC.md#xml-creation-options), which defines the
accepted members, defaults and refusals. Automatic index creation is deferred with VER-403.

A resource created before this requirement can hold any two paths. It MUST stay usable. `xn:valid-at`
and `xn:open-bitemporal` MUST refuse it with a query error that names the path, and `sdb:valid-from`
and `sdb:valid-to` MUST answer the empty sequence for it, as they did before.

### CONF-113 — Settings name formats, not code or places

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [ByteHandlerKind.java](../bundles/sirix-core/src/main/java/io/sirix/io/bytepipe/ByteHandlerKind.java):`write`, `read`; [ResourceConfiguration.java](../bundles/sirix-core/src/main/java/io/sirix/access/ResourceConfiguration.java):`serialize`, `deserialize`, `keyResource`; [DatabaseConfiguration.java](../bundles/sirix-core/src/main/java/io/sirix/access/DatabaseConfiguration.java):`serialize`, `parseConfigFile`
- **Verified by:** [SettingsFormatNamesConformanceTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/SettingsFormatNamesConformanceTest.java)
- **Evidence class:** code+test (local execution)
- **Gap/note:** `persistenter` and `byteHandlerClasses` held Java class names that the reader loaded with `Class.forName`, an encrypted resource held the absolute path of its own directory, and dbsetting.obj held that of the database, which nothing read ([audit, M3 and S10](../docs/FORMAT_FREEZE_AUDIT.md#m3-settings-that-name-code-and-places)). Whether an external key directory stays an option is for the maintainer to decide.

A settings file MUST name what is stored by a fixed format name and MUST NOT hold the name of a class.
The names are part of the format and are matched exactly:

| Member | Name | Meaning |
|---|---|---|
| `persistenter` | `default` | the record form of the FMT chapter |
| `byteHandlers` | `deflate` | zlib stream ([FMT-266](FMT-disk-format.md#fmt-266--byte-handlers-order-deflate-and-lz4), as for the order of the list) |
| `byteHandlers` | `lz4` | a length and an LZ4 block (FMT-266); it stands alone |
| `byteHandlers` | `encryptor` | encrypted stream ([FMT-267](FMT-disk-format.md#fmt-267--the-encrypted-stream)); the key lies in `encryption/encryptionKey.json` of the resource itself |

A reader MUST refuse any other name, naming the member and the value, and MUST NOT load or construct
anything because of a name in the file. A resource whose record serializer or byte handler has no name
in this table MUST be refused before its settings are written; no settings file changes and no
resource is left behind.

The key resource of an `encryptor` is the resource whose settings are read, and for a derived resource
(`$derived`) its source resource. So a database that was moved, copied or restored to another directory
opens with the key that lies in it, and a published or recovered replacement (TXN-405) uses the key in
its own directory.

A caller MAY give an encryptor the directory of another resource as the place of the key. Only then the
element is an object with the one member `encryptor`, whose value is that directory as the caller gave
it. It stays as it is when the database moves, and reading the settings does not need it to exist. An
encryptor that was given the resource's own directory MUST be written by its name.

dbsetting.obj MUST NOT hold a path. A file with a `file` member is refused.

**Acceptance criteria.** The settings of a resource with every handler, and dbsetting.obj, contain no
`io.sirix` and no part of the path of the database. An encrypted database is moved to another directory
while the old one is gone: every revision reads and the next commit succeeds; the same for a restored
backup and for a derived resource. An external key directory is kept. Unknown names, class names, a
wrong type and an object with another member are refused, naming what was read. A resource with an
unnamed handler or serializer is not created.

### CONF-114 — Checksums of settings files and index catalogues

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [TextFileChecksum.java](../bundles/sirix-core/src/main/java/io/sirix/io/TextFileChecksum.java); [ResourceConfiguration.java](../bundles/sirix-core/src/main/java/io/sirix/access/ResourceConfiguration.java):`serialize`, `deserialize`, `replaceSettings`; [DatabaseConfiguration.java](../bundles/sirix-core/src/main/java/io/sirix/access/DatabaseConfiguration.java):`serialize`, `parseConfigFile`; [NodeStorageEngineWriter.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/page/NodeStorageEngineWriter.java):`serializeIndexDefinitions`; [AbstractResourceSession.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/node/AbstractResourceSession.java):`parsedIndexCatalogue`
- **Verified by:** [TextFileChecksumConformanceTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/TextFileChecksumConformanceTest.java) (hand-made files, every bit and every shortened length of each file); [ResourceSettingsReadAllocationBudgetTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/ResourceSettingsReadAllocationBudgetTest.java) (the check costs no second parse)
- **Evidence class:** code+test (local execution)
- **Gap/note:** These files had no checksum. One flipped bit could change the restore window, a valid-time path, an identity or an index definition without an error, and two such bits gave wrong query answers ([audit, S2](../docs/FORMAT_FREEZE_AUDIT.md#2-should-be-changed-before-the-freeze)). A consequence for the maintainer to confirm: a settings file that was edited by hand is refused. The update-diff sidecars and the publish record of a replacement are not covered; the first is a cache that can be built again, the second is checked by its content.

The text files `ressetting.obj`, `dbsetting.obj` and `indexes/<revision>.xml` are UTF-8 on every machine
and MUST end with a checksum of all bytes before it: their XXH3-64 with seed 0, as 16 lowercase
hexadecimal digits, most significant first. With `C` the content that is protected, the file is

| File | Bytes |
|---|---|
| a settings file | `C` `,"checksum":"` digits `"}` where `C` is the object without its closing brace |
| an index catalogue | `C` `<?checksum ` digits `?>` where `C` is the whole document |

So both stay well-formed JSON and XML. Nothing follows the checksum, and members a later release adds
stand before it.

A reader MUST check it before it uses anything of the file, whatever `verifyChecksumsOnRead` says, since
that is a member of the file itself. A file without a checksum in its place, or with another one,
MUST be refused with the name of the file, and MUST NOT be changed. One thing comes first: a
resource-settings file whose `binaryEncoding` is not supported is refused for that (FMT-401), because how
the files of another format end is not known. Every rewrite of one of the files MUST write the
checksum of the new content.

**Acceptance criteria.** Files made by hand from the table read back, and the writer emits them. For each of
the three files of a store: every single flipped bit and every shortened length is refused, or, for a
bit in the version, is refused as another version. A rewritten file (CONF-109, FMT-209) holds a valid
checksum. A name outside ASCII gives the same bytes under another default charset.

### CONF-115 — The names of an index catalogue

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [IndexCatalogueForm.java](../bundles/sirix-core/src/main/java/io/sirix/index/IndexCatalogueForm.java); [Indexes.java](../bundles/sirix-core/src/main/java/io/sirix/index/Indexes.java):`init`, `materialize`
- **Verified by:** [IndexCatalogueFormConformanceTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/IndexCatalogueFormConformanceTest.java) (each attribute and element of a hand-made catalogue renamed, removed, added and repeated); [ValidTimeIndexOfAnotherFormatTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/node/json/ValidTimeIndexOfAnotherFormatTest.java) (the valid-time index that is not used)
- **Evidence class:** code+test (local execution)
- **Gap/note:** A reader ignored the names it did not know, so a definition of a later release would have been read as another definition ([audit, S3](../docs/FORMAT_FREEZE_AUDIT.md#2-should-be-changed-before-the-freeze)). This form has no optional extension: a release that adds a name to a catalogue raises the version, or sets a feature bit (FMT-205), because an engine that does not know a part of a definition cannot maintain the index.

An index catalogue `indexes/<revision>.xml` holds the element `indexes` with `version="1"` and one element
`index` for each definition, in the order the definitions were created. `index` has `id` and
`dbType` (`XML` or `JSON`), and by its `type`:

| `type` | Further attributes | Elements |
|---|---|---|
| `PATH` | none | `path`, any number |
| `CAS` | `keyType`; optional `unique`, `numericValuesOnly`, `completeNumericCoverage` | `path`, any number |
| `NAME` | none | at most one `excluding` and one `including`, each with any number of `name` |
| `VALIDTIME` | `keyType`; `validTimeFormat` | `path`, any number |
| `VECTOR` | `dimension`, `distanceType`, `hnswM`, `hnswEfConstruction`, `hnswEfSearch` | `path`, any number |
| `PROJECTION` | none | at most one each of `path`, `projectionFields`, `projectionSort` |
| `TEMPORAL_AGGREGATE` | none | at most one `path` and one `temporalAggregate` |

- `path` holds the text of a JSON path, or for XML one `step` with `axis` and optionally `uri`, `prefix` and
  `local` for each step. `name` has `uri`, `prefix` and `local`.
- `projectionFields` holds a `projectionField` with `contentType` and the content of a `path` for each column;
  `projectionSort` holds a `keyColumn` with `column` for each sort key.
- `temporalAggregate` has `projection` and holds `group` with `left`, and `lane` with `left`, `right` (-1 for
  none) and `operations`.
- Numbers are decimal without sign or leading zero, `right` excepted. Truth values are `true` or `false`. An
  absent truth value means `false`.

A reader MUST refuse a catalogue without the version or with another one, an element, attribute or text
that is not in the table, an attribute the table requires and that is missing, an element repeated beyond
the table, and a number or truth value in another form. The refusal MUST name what is wrong. One case stays
as it is: a `VALIDTIME` index without `validTimeFormat`, or with another value than 6, is not used, and the
resource can be read but not written.

**Acceptance criteria.** A catalogue made by hand with every type reads back with its definitions and is
what the writer emits for them. Each change of it that the paragraph above lists is refused.

### CONF-116 — An empty member name in a JSON path

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [JsonPathText.java](../bundles/sirix-core/src/main/java/io/sirix/index/path/JsonPathText.java):`parse`, `print`, `chain`; [IndexDef.java](../bundles/sirix-core/src/main/java/io/sirix/index/IndexDef.java):`materializePath`, `readPath`; [JsonSteps.java](../bundles/sirix-query/src/main/java/io/sirix/query/compiler/optimizer/walker/json/JsonSteps.java); [SirixVectorizedExecutor.java](../bundles/sirix-query/src/main/java/io/sirix/query/scan/SirixVectorizedExecutor.java):`resolvedLocalName`
- **Verified by:** [JsonPathTextTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/path/JsonPathTextTest.java) (random paths printed and read back, alone and in a stored definition; texts that are refused); [EmptyMemberNameTest.java](../bundles/sirix-query/src/test/java/io/sirix/query/scan/EmptyMemberNameTest.java) (every query, index lookup and update on a document with empty names against the same document with an ordinary name, with each index kind and all four versioning types)
- **Evidence class:** code+test (local execution)
- **Gap/note:** The key of an empty name in a NAME index is FMT-305. No stored byte changes for a path that could be used before: a definition with an empty name could not be created by a query, and one made through the Java API was read back as another path or not at all. Other names still have no form in a path: `*`, `.`, `..` and `[]`, a name that starts with `*`, `.` or `[]` where the parser takes these characters for a step, and one that ends with a backslash. The `nameIndex` parameter (REST-221) and the `nameIndexes` option refuse an empty name as they require; `jn:create-name-index` takes it. `sdb:path` and the paths of a diff are display text and write an empty name as nothing.

An empty member name is a name like any other. A step of a JSON path whose name is empty MUST be written `.""`
when another step follows, and MUST be written as nothing at the end of a path. A reader MUST take
`.""` in both places. So for a member of the empty name

| Path | Text |
|---|---|
| in each record of an array | `/[]/` |
| anywhere | `//` |
| `b` in the empty name, in each record | `/[]/.""/b` |
| the elements of the array in the empty name | `/.""/[]` |

`//b` stays the descendant `b`. A text with three slashes in a row has more than one meaning and MUST be refused. Every
other text MUST keep its meaning and every path without an empty name its text.

This holds for the paths given to the index functions, for the text of `path` and `projectionField` in an
index catalogue (CONF-115) and for the paths a projection index records. A definition MUST read back with the
same member names. No route may take an empty name for an array layer, for a descendant step or for the document.

**Acceptance criteria.** A document with empty names answers every query, lookup and update as the same
document with an ordinary name in their place, with and without an index of each kind.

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
| byteHandlers | ordered array of format names: deflate, lz4 or encryptor; an encryptor whose key lies in another resource is an object with that directory (CONF-113) |
| storageKind | StorageType enum name |
| hashKind | NONE or ROLLING only; every other value is refused without rewriting (CONF-111) |
| hashFunction | the text `XX3`, for XXH3 with 64 bits. It is compared exactly: every other text, also another spelling of the same function, MUST be refused by an error that names the member and the text, and the file MUST NOT be rewritten |
| compression | boolean (text compression) |
| pathSummary | boolean |
| resourceID | integer |
| deweyIDsStored | boolean |
| persistenter | name of the record form; the only value is default (CONF-113) |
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
| checksum | 16 lowercase hexadecimal digits, always the last member (CONF-114) | required |

## Creation defaults (CONF-104, CONF-106)

| Setting | Current default |
|---|---|
| storage / versioning / restore window | FILE_CHANNEL / SLIDING_SNAPSHOT / 3 |
| binary version / record form | V0 / default |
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

Remaining creation-default coverage (CONF-104), complete valid-time pair validation, database settings parser strictness,
and dispatcher configuration keys/ranges remain implementation/verification work. Serializer and byte-handler internals remain outside the stable core under JAPI-109. Runtime tuning property enumeration beyond these format-affecting choices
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
| CONF-109 | [RequirePreconditionsSettingConformanceTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/RequirePreconditionsSettingConformanceTest.java); [RequiredPreconditionHttpTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/crud/RequiredPreconditionHttpTest.kt) **Planned:** RequirePreconditionsSettingConformance remainder, see the requirement. | partial |
| CONF-110 | See [CONF-110 verification](#conf-110--descendant-count-setting). | partial |
| CONF-111 | See [CONF-111 verification](#conf-111--supported-hash-kinds). | [See requirement](#conf-111--supported-hash-kinds) |
| CONF-112 | See [CONF-112 verification](#conf-112--valid-time-paths-of-an-xml-resource). | partial |
| CONF-113 | See [CONF-113 verification](#conf-113--settings-name-formats-not-code-or-places). | partial |
| CONF-114 | See [CONF-114 verification](#conf-114--checksums-of-settings-files-and-index-catalogues). | partial |
| CONF-115 | See [CONF-115 verification](#conf-115--the-names-of-an-index-catalogue). | partial |
| CONF-116 | See [CONF-116 verification](#conf-116--an-empty-member-name-in-a-json-path). | partial |
| CONF-201 | See [requirement mapping](#conf-201--dispatcher-queue-and-close-defaults). | partial |
