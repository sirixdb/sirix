# JAPI — Classified Java API manifest

Target: 1.0.0. **Draft declaration inventory with the decided three-tier boundary**,
governed by JAPI-101, JAPI-109 and JAPI-110. The declarations between the two markers are
generated from the compiled classes of `sirix-core` and `sirix-query`
([JAPI-119](JAPI-java-api.md#japi-119--the-inventory-is-generated-from-the-compiled-classes)): do
not edit them. The tier, the reason and the notes come from
[JAPI-api-tiers.txt](JAPI-api-tiers.txt), which people write. After a change to either side run
`./gradlew :sirix-api-manifest:updateApiManifest`; default CI fails and names the member when this
file differs from the code. After a merge conflict in the generated part, take either side and run it
again.

A tier is an intention until the 1.0 baseline is frozen
([JAPI-120](JAPI-java-api.md#japi-120--freezing-a-release-and-comparing-later-ones-with-it)).

## Scope and classification (JAPI-101, JAPI-109)

| Tier | Contract |
|---|---|
| stable | Small user-facing core: database/resource opening, read/write transactions, revisions/time travel, diff, history, query entry points and configuration builders. The explicitly marked type/member signatures receive the 1.x compatibility guarantee. |
| expert | Explicit extension/callback APIs with weaker guarantees, outside the stable 1.x signature promise. Users must review release compatibility notes; exact expert deprecation/support windows remain to specify. |
| internal | Low-level page/storage/index/cursor implementation details and other unselected declarations. May change in any release, even when Java visibility is public. |

Each declaration below is labelled independently. A stable type name does **not**
promote all of its methods, nested types or public fields. Basic node navigation on
public read/write transactions is stable; page bindings, record objects, cache paths,
internal cursor implementations and storage/index-controller access are internal.
Visitor/axis extension APIs, transaction hooks and raw record-history callbacks are
labelled expert. Their weaker signature guarantees do not waive applicable behavioral
requirements such as TXN-801–804. Custom index hooks, when exposed as a supported
extension, belong in the labelled expert tier; this baseline has no separately
invented custom-index-hook API, and existing index controllers remain internal.

The explicit inventory includes current low-level declarations to make their exclusion
reviewable. It is not a package wildcard. Unlisted implementation declarations are
internal, not automatically stable because an object happens to expose them. A type that a
stable signature exposes must receive a tier of its own, or be removed from that signature,
before freezing; the generated part lists those that have none. External
Brackit/JDK/JSON-library types are listed where exposed without promising compatibility of
those libraries' entire APIs. A declaration marked `undecided` is a question to the
maintainer and promises nothing.

From 1.0 default CI compares every build with the frozen releases (JAPI-110, JAPI-120). **No JPMS export lockdown is
required for 1.0**; module visibility is not the compatibility classification.

<!-- BEGIN GENERATED: ./gradlew :sirix-api-manifest:updateApiManifest -->

## Undecided declarations (JAPI-109)

- `io.sirix.access.ResourceConfiguration#getCacheIdentity()`
- `io.sirix.access.ResourceConfiguration#startCacheIdentity()`
- `io.sirix.api.Database#beginResourceCreation()`
- `io.sirix.api.NodeReadOnlyTrx#isRevisionRequested()`
- `io.sirix.api.NodeReadOnlyTrx#markRevisionRequested()`
- `io.sirix.api.NodeTrx#basisFor(int, boolean)`
- `io.sirix.query.SirixQueryContext#areEvaluationUpdatesDeferred()`
- `io.sirix.query.SirixQueryContext#deferEvaluationUpdates()`
- `io.sirix.query.SirixQueryContext#jsonItemPaths()`
- `io.sirix.query.StructuredDBItem#getTrxUnpositioned()`
- `io.sirix.query.json.BasicJsonDBStore#rollbackWriters(Throwable)`
- `io.sirix.query.json.JsonDBStore#rollbackWriters(Throwable)`
- `io.sirix.query.node.XmlStoreOptions#loadOptions()`
- `io.sirix.query.node.XmlStoreOptions#ofImport(Object, String)`
- `io.sirix.query.node.XmlStoreOptions#ofLoad(Object, String)`
- `io.sirix.query.node.XmlStoreOptions#ofLoad(XmlLoadOptions)`
- `io.sirix.query.node.XmlStoreOptions#ofReplacement(Object, String)`
- `io.sirix.settings.VersioningType#copySlotsNotTaken(KeyValueLeafPage, KeyValueLeafPage, long[], long[])`
- `io.sirix.settings.VersioningType#requireCompleteChain(List, int)`
- `io.sirix.settings.VersioningType#requireWithinRestoreWindow(List, int)`

## Explicit type inventory (JAPI-101, JAPI-109)

| Type | Tier | Source | Reason |
|---|---|---|---|
| `io.sirix.access.DatabaseConfiguration` | stable | [DatabaseConfiguration.java](../bundles/sirix-core/src/main/java/io/sirix/access/DatabaseConfiguration.java) | Configuration core: a database |
| `io.sirix.access.DatabaseConfiguration.DatabasePaths` | internal | [DatabaseConfiguration.java](../bundles/sirix-core/src/main/java/io/sirix/access/DatabaseConfiguration.java) | File layout of a database directory |
| `io.sirix.access.DatabaseType` | stable | [DatabaseType.java](../bundles/sirix-core/src/main/java/io/sirix/access/DatabaseType.java) | Configuration core: JSON or XML |
| `io.sirix.access.Databases` | stable | [Databases.java](../bundles/sirix-core/src/main/java/io/sirix/access/Databases.java) | Opening core: creates, opens and removes databases (JAPI-102) |
| `io.sirix.access.ResourceConfiguration` | stable | [ResourceConfiguration.java](../bundles/sirix-core/src/main/java/io/sirix/access/ResourceConfiguration.java) | Configuration core: a resource |
| `io.sirix.access.ResourceConfiguration.Builder` | stable | [ResourceConfiguration.java](../bundles/sirix-core/src/main/java/io/sirix/access/ResourceConfiguration.java) | Configuration core: the settings of a new resource |
| `io.sirix.access.ResourceConfiguration.ResourcePaths` | internal | [ResourceConfiguration.java](../bundles/sirix-core/src/main/java/io/sirix/access/ResourceConfiguration.java) | File layout of a resource directory |
| `io.sirix.access.User` | stable | [User.java](../bundles/sirix-core/src/main/java/io/sirix/access/User.java) | Support type: the author of a revision |
| `io.sirix.access.ValidTimeConfig` | stable | [ValidTimeConfig.java](../bundles/sirix-core/src/main/java/io/sirix/access/ValidTimeConfig.java) | Proposed, for the maintainer to confirm: the valid-time setting of a resource, taken and returned by its configuration |
| `io.sirix.access.trx.node.AfterCommitState` | stable | [AfterCommitState.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/node/AfterCommitState.java) | Support type of ResourceSession.beginNodeTrx |
| `io.sirix.access.trx.node.CommitCredentials` | stable | [CommitCredentials.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/node/CommitCredentials.java) | Proposed, for the maintainer to confirm: author and message of a revision, returned by NodeReadOnlyTrx |
| `io.sirix.access.trx.node.HashType` | stable | [HashType.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/node/HashType.java) | Configuration core: the node hashes of a resource (JAPI-113) |
| `io.sirix.access.trx.node.json.objectvalue.ArrayValue` | stable | [ArrayValue.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/node/json/objectvalue/ArrayValue.java) | Proposed, for the maintainer to confirm: the ObjectRecordValue of an empty array |
| `io.sirix.access.trx.node.json.objectvalue.BooleanValue` | stable | [BooleanValue.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/node/json/objectvalue/BooleanValue.java) | Proposed, for the maintainer to confirm: the ObjectRecordValue of a boolean |
| `io.sirix.access.trx.node.json.objectvalue.ByteStringValue` | internal | [ByteStringValue.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/node/json/objectvalue/ByteStringValue.java) | Proposed, for the maintainer to confirm: an ObjectRecordValue over raw bytes, for importers |
| `io.sirix.access.trx.node.json.objectvalue.NullValue` | stable | [NullValue.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/node/json/objectvalue/NullValue.java) | Proposed, for the maintainer to confirm: the ObjectRecordValue of null |
| `io.sirix.access.trx.node.json.objectvalue.NumberValue` | stable | [NumberValue.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/node/json/objectvalue/NumberValue.java) | Proposed, for the maintainer to confirm: the ObjectRecordValue of a number |
| `io.sirix.access.trx.node.json.objectvalue.ObjectRecordValue` | stable | [ObjectRecordValue.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/node/json/objectvalue/ObjectRecordValue.java) | Proposed, for the maintainer to confirm: the value argument of every JsonNodeTrx insert of an object record |
| `io.sirix.access.trx.node.json.objectvalue.ObjectValue` | stable | [ObjectValue.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/node/json/objectvalue/ObjectValue.java) | Proposed, for the maintainer to confirm: the ObjectRecordValue of an empty object |
| `io.sirix.access.trx.node.json.objectvalue.PrimitiveNumberValue` | internal | [PrimitiveNumberValue.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/node/json/objectvalue/PrimitiveNumberValue.java) | Proposed, for the maintainer to confirm: an ObjectRecordValue that importers reuse |
| `io.sirix.access.trx.node.json.objectvalue.StringValue` | stable | [StringValue.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/node/json/objectvalue/StringValue.java) | Proposed, for the maintainer to confirm: the ObjectRecordValue of a string |
| `io.sirix.api.Axis` | expert | [Axis.java](../bundles/sirix-core/src/main/java/io/sirix/api/Axis.java) | Extension point: a traversal that users can write themselves |
| `io.sirix.api.Builder` | stable | [Builder.java](../bundles/sirix-core/src/main/java/io/sirix/api/Builder.java) | Configuration core: what every configuration builder implements |
| `io.sirix.api.CommitOutcome` | stable | [CommitOutcome.java](../bundles/sirix-core/src/main/java/io/sirix/api/CommitOutcome.java) | Transaction core: how a commit of unknown outcome ended (TXN-705) |
| `io.sirix.api.Database` | stable | [Database.java](../bundles/sirix-core/src/main/java/io/sirix/api/Database.java) | Opening core: the handle that creates, opens and removes resources |
| `io.sirix.api.Expression` | internal | [Expression.java](../bundles/sirix-core/src/main/java/io/sirix/api/Expression.java) | Leftover of the XPath evaluator; no entry point takes it |
| `io.sirix.api.Filter` | expert | [Filter.java](../bundles/sirix-core/src/main/java/io/sirix/api/Filter.java) | Extension point: a predicate of a traversal |
| `io.sirix.api.ItemList` | internal | [ItemList.java](../bundles/sirix-core/src/main/java/io/sirix/api/ItemList.java) | Backs the atomic values of the XPath evaluator |
| `io.sirix.api.JsonDiff` | stable | [JsonDiff.java](../bundles/sirix-core/src/main/java/io/sirix/api/JsonDiff.java) | Diff core: the difference of two revisions as JSON |
| `io.sirix.api.Movement` | stable | [Movement.java](../bundles/sirix-core/src/main/java/io/sirix/api/Movement.java) | Support type of the cursor contract |
| `io.sirix.api.NodeCursor` | stable | [NodeCursor.java](../bundles/sirix-core/src/main/java/io/sirix/api/NodeCursor.java) | Transaction core: navigation, the same for readers and writers |
| `io.sirix.api.NodeReadOnlyTrx` | stable | [NodeReadOnlyTrx.java](../bundles/sirix-core/src/main/java/io/sirix/api/NodeReadOnlyTrx.java) | Transaction core: one revision, read |
| `io.sirix.api.NodeTrx` | stable | [NodeTrx.java](../bundles/sirix-core/src/main/java/io/sirix/api/NodeTrx.java) | Transaction core: commit, rollback, revert and conditional writes |
| `io.sirix.api.PostCommitHook` | expert | [PostCommitHook.java](../bundles/sirix-core/src/main/java/io/sirix/api/PostCommitHook.java) | Extension point: a callback after a commit (JAPI-201) |
| `io.sirix.api.PreCommitHook` | expert | [PreCommitHook.java](../bundles/sirix-core/src/main/java/io/sirix/api/PreCommitHook.java) | Extension point: a callback before a commit (JAPI-201) |
| `io.sirix.api.RecordHistoryVisitor` | expert | [RecordHistoryVisitor.java](../bundles/sirix-core/src/main/java/io/sirix/api/RecordHistoryVisitor.java) | Extension point: receives raw records of a history scan |
| `io.sirix.api.RecordRunVisitor` | expert | [RecordRunVisitor.java](../bundles/sirix-core/src/main/java/io/sirix/api/RecordRunVisitor.java) | Extension point: receives raw records of a history scan by runs |
| `io.sirix.api.ResourceReplacement` | stable | [ResourceReplacement.java](../bundles/sirix-core/src/main/java/io/sirix/api/ResourceReplacement.java) | Proposed, for the maintainer to confirm: what Database.beginResourceReplacement returns |
| `io.sirix.api.ResourceSession` | stable | [ResourceSession.java](../bundles/sirix-core/src/main/java/io/sirix/api/ResourceSession.java) | Transaction and history core: opens transactions on any revision and lists the revisions |
| `io.sirix.api.RevisionInfo` | stable | [RevisionInfo.java](../bundles/sirix-core/src/main/java/io/sirix/api/RevisionInfo.java) | History core: author, time and message of a revision |
| `io.sirix.api.SirixAxis` | expert | [SirixAxis.java](../bundles/sirix-core/src/main/java/io/sirix/api/SirixAxis.java) | Extension point: the root of the traversals |
| `io.sirix.api.StorageEngineReader` | internal | [StorageEngineReader.java](../bundles/sirix-core/src/main/java/io/sirix/api/StorageEngineReader.java) | Page access below the transactions |
| `io.sirix.api.StorageEngineReader.RecordPageGuard` | internal | [StorageEngineReader.java](../bundles/sirix-core/src/main/java/io/sirix/api/StorageEngineReader.java) | Page access below the transactions |
| `io.sirix.api.StorageEngineWriter` | internal | [StorageEngineWriter.java](../bundles/sirix-core/src/main/java/io/sirix/api/StorageEngineWriter.java) | Page access below the transactions |
| `io.sirix.api.StorageEngineWriter.WriteSingletonBinder` | internal | [StorageEngineWriter.java](../bundles/sirix-core/src/main/java/io/sirix/api/StorageEngineWriter.java) | Page access below the transactions |
| `io.sirix.api.Transaction` | internal | [Transaction.java](../bundles/sirix-core/src/main/java/io/sirix/api/Transaction.java) | Coordinator without a supported entry point (JAPI-108) |
| `io.sirix.api.TransactionManager` | internal | [TransactionManager.java](../bundles/sirix-core/src/main/java/io/sirix/api/TransactionManager.java) | Coordinator without a supported entry point (JAPI-108) |
| `io.sirix.api.WritePrecondition` | stable | [WritePrecondition.java](../bundles/sirix-core/src/main/java/io/sirix/api/WritePrecondition.java) | Transaction core: the precondition of a conditional write (JAPI-111) |
| `io.sirix.api.WritePrecondition.InsertionSide` | stable | [WritePrecondition.java](../bundles/sirix-core/src/main/java/io/sirix/api/WritePrecondition.java) | Support type of WritePrecondition |
| `io.sirix.api.WritePrecondition.TargetKind` | stable | [WritePrecondition.java](../bundles/sirix-core/src/main/java/io/sirix/api/WritePrecondition.java) | Support type of WritePrecondition |
| `io.sirix.api.json.JsonNodeReadOnlyTrx` | stable | [JsonNodeReadOnlyTrx.java](../bundles/sirix-core/src/main/java/io/sirix/api/json/JsonNodeReadOnlyTrx.java) | Transaction core: one revision of a JSON resource, read |
| `io.sirix.api.json.JsonNodeTrx` | stable | [JsonNodeTrx.java](../bundles/sirix-core/src/main/java/io/sirix/api/json/JsonNodeTrx.java) | Transaction core: changes to a JSON resource |
| `io.sirix.api.json.JsonNodeTrx.CheckParentNode` | internal | [JsonNodeTrx.java](../bundles/sirix-core/src/main/java/io/sirix/api/json/JsonNodeTrx.java) | Option of the internal bulk inserts |
| `io.sirix.api.json.JsonNodeTrx.Commit` | internal | [JsonNodeTrx.java](../bundles/sirix-core/src/main/java/io/sirix/api/json/JsonNodeTrx.java) | Option of the bulk inserts |
| `io.sirix.api.json.JsonNodeTrx.LdjsonResult` | internal | [JsonNodeTrx.java](../bundles/sirix-core/src/main/java/io/sirix/api/json/JsonNodeTrx.java) | Result of the bulk insert of JSON lines |
| `io.sirix.api.json.JsonNodeTrx.SkipRootToken` | internal | [JsonNodeTrx.java](../bundles/sirix-core/src/main/java/io/sirix/api/json/JsonNodeTrx.java) | Option of the internal bulk inserts |
| `io.sirix.api.json.JsonResourceSession` | stable | [JsonResourceSession.java](../bundles/sirix-core/src/main/java/io/sirix/api/json/JsonResourceSession.java) | Transaction core: the session of a JSON resource |
| `io.sirix.api.visitor.JsonNodeVisitor` | expert | [JsonNodeVisitor.java](../bundles/sirix-core/src/main/java/io/sirix/api/visitor/JsonNodeVisitor.java) | Extension point: a callback per JSON node kind |
| `io.sirix.api.visitor.NodeVisitor` | expert | [NodeVisitor.java](../bundles/sirix-core/src/main/java/io/sirix/api/visitor/NodeVisitor.java) | Extension point: the root of the visitors |
| `io.sirix.api.visitor.VisitResult` | expert | [VisitResult.java](../bundles/sirix-core/src/main/java/io/sirix/api/visitor/VisitResult.java) | Support type of the visitors |
| `io.sirix.api.visitor.VisitResultType` | expert | [VisitResultType.java](../bundles/sirix-core/src/main/java/io/sirix/api/visitor/VisitResultType.java) | Support type of the visitors |
| `io.sirix.api.visitor.XmlNodeVisitor` | expert | [XmlNodeVisitor.java](../bundles/sirix-core/src/main/java/io/sirix/api/visitor/XmlNodeVisitor.java) | Extension point: a callback per XML node kind |
| `io.sirix.api.xml.XmlNodeReadOnlyTrx` | stable | [XmlNodeReadOnlyTrx.java](../bundles/sirix-core/src/main/java/io/sirix/api/xml/XmlNodeReadOnlyTrx.java) | Transaction core: one revision of an XML resource, read |
| `io.sirix.api.xml.XmlNodeTrx` | stable | [XmlNodeTrx.java](../bundles/sirix-core/src/main/java/io/sirix/api/xml/XmlNodeTrx.java) | Transaction core: changes to an XML resource |
| `io.sirix.api.xml.XmlNodeTrx.Commit` | internal | [XmlNodeTrx.java](../bundles/sirix-core/src/main/java/io/sirix/api/xml/XmlNodeTrx.java) | Option of the bulk inserts |
| `io.sirix.api.xml.XmlResourceSession` | stable | [XmlResourceSession.java](../bundles/sirix-core/src/main/java/io/sirix/api/xml/XmlResourceSession.java) | Transaction core: the session of an XML resource |
| `io.sirix.backup.BackupManager` | expert | [BackupManager.java](../bundles/sirix-core/src/main/java/io/sirix/backup/BackupManager.java) | Proposed, for the maintainer to confirm: backup and restore from a program; the command line is the supported way |
| `io.sirix.backup.BackupManager.BackupSummary` | expert | [BackupManager.java](../bundles/sirix-core/src/main/java/io/sirix/backup/BackupManager.java) | Proposed, for the maintainer to confirm: what a backup and a restore return |
| `io.sirix.backup.BackupManager.ResourceSummary` | expert | [BackupManager.java](../bundles/sirix-core/src/main/java/io/sirix/backup/BackupManager.java) | Proposed, for the maintainer to confirm: what a backup reports for a resource |
| `io.sirix.diff.DiffDepth` | stable | [DiffDepth.java](../bundles/sirix-core/src/main/java/io/sirix/diff/DiffDepth.java) | Support type of DiffObserver |
| `io.sirix.diff.DiffFactory` | stable | [DiffFactory.java](../bundles/sirix-core/src/main/java/io/sirix/diff/DiffFactory.java) | Diff core: compares two revisions node by node |
| `io.sirix.diff.DiffFactory.Builder` | stable | [DiffFactory.java](../bundles/sirix-core/src/main/java/io/sirix/diff/DiffFactory.java) | Diff core: the settings of a comparison |
| `io.sirix.diff.DiffFactory.DiffOptimized` | stable | [DiffFactory.java](../bundles/sirix-core/src/main/java/io/sirix/diff/DiffFactory.java) | Support type of DiffFactory: whether hashes prune the comparison |
| `io.sirix.diff.DiffFactory.DiffType` | stable | [DiffFactory.java](../bundles/sirix-core/src/main/java/io/sirix/diff/DiffFactory.java) | Support type of DiffFactory: what happened to a node |
| `io.sirix.diff.DiffObserver` | stable | [DiffObserver.java](../bundles/sirix-core/src/main/java/io/sirix/diff/DiffObserver.java) | Diff core: the callback users implement for a comparison |
| `io.sirix.exception.CommitOutcomeUnknownException` | stable | [CommitOutcomeUnknownException.java](../bundles/sirix-core/src/main/java/io/sirix/exception/CommitOutcomeUnknownException.java) | Failure of the stable core: whether the commit is durable is not known (TXN-705) |
| `io.sirix.exception.SirixException` | stable | [SirixException.java](../bundles/sirix-core/src/main/java/io/sirix/exception/SirixException.java) | Error contract (JAPI-106) |
| `io.sirix.exception.SirixIOException` | stable | [SirixIOException.java](../bundles/sirix-core/src/main/java/io/sirix/exception/SirixIOException.java) | Error contract (JAPI-106): input or output failed |
| `io.sirix.exception.SirixPreconditionFailedException` | stable | [SirixPreconditionFailedException.java](../bundles/sirix-core/src/main/java/io/sirix/exception/SirixPreconditionFailedException.java) | Error contract (JAPI-111): a conditional write that was refused |
| `io.sirix.exception.SirixPreconditionFailedException.Failure` | stable | [SirixPreconditionFailedException.java](../bundles/sirix-core/src/main/java/io/sirix/exception/SirixPreconditionFailedException.java) | Support type of SirixPreconditionFailedException |
| `io.sirix.exception.SirixRevisionInUseException` | stable | [SirixRevisionInUseException.java](../bundles/sirix-core/src/main/java/io/sirix/exception/SirixRevisionInUseException.java) | Failure of the stable core: a truncation that open readers forbid (TXN-404) |
| `io.sirix.exception.SirixRevisionInUseException.OpenReader` | stable | [SirixRevisionInUseException.java](../bundles/sirix-core/src/main/java/io/sirix/exception/SirixRevisionInUseException.java) | What SirixRevisionInUseException reports |
| `io.sirix.exception.SirixRevisionInUseException.ReaderKind` | stable | [SirixRevisionInUseException.java](../bundles/sirix-core/src/main/java/io/sirix/exception/SirixRevisionInUseException.java) | What SirixRevisionInUseException reports |
| `io.sirix.exception.SirixRevisionPrunedException` | stable | [SirixRevisionPrunedException.java](../bundles/sirix-core/src/main/java/io/sirix/exception/SirixRevisionPrunedException.java) | Error contract (JAPI-106): a revision that retention removed |
| `io.sirix.exception.SirixRuntimeException` | stable | [SirixRuntimeException.java](../bundles/sirix-core/src/main/java/io/sirix/exception/SirixRuntimeException.java) | Proposed, for the maintainer to confirm: the supertype of every unchecked failure of the stable core |
| `io.sirix.exception.SirixUsageException` | stable | [SirixUsageException.java](../bundles/sirix-core/src/main/java/io/sirix/exception/SirixUsageException.java) | Error contract (JAPI-106): wrong use |
| `io.sirix.exception.UnsupportedStoreFeatureException` | stable | [UnsupportedStoreFeatureException.java](../bundles/sirix-core/src/main/java/io/sirix/exception/UnsupportedStoreFeatureException.java) | Error contract (JAPI-106): a store that needs an unknown feature |
| `io.sirix.index.ProjectionSortedSpec` | stable | [ProjectionSortedSpec.java](../bundles/sirix-core/src/main/java/io/sirix/index/ProjectionSortedSpec.java) | Proposed, for the maintainer to confirm: the sort order of a ProjectionSpec |
| `io.sirix.io.HashAlgorithm` | stable | [HashAlgorithm.java](../bundles/sirix-core/src/main/java/io/sirix/io/HashAlgorithm.java) | Proposed, for the maintainer to confirm: the page checksum setting of a resource |
| `io.sirix.io.StorageType` | stable | [StorageType.java](../bundles/sirix-core/src/main/java/io/sirix/io/StorageType.java) | Configuration core: the storage backend of a resource |
| `io.sirix.node.NodeKind` | stable | [NodeKind.java](../bundles/sirix-core/src/main/java/io/sirix/node/NodeKind.java) | Proposed, for the maintainer to confirm: what NodeCursor returns for the kind of a node |
| `io.sirix.node.NodeKind.DumbNode` | internal | [NodeKind.java](../bundles/sirix-core/src/main/java/io/sirix/node/NodeKind.java) | Stand-in record of the page layer |
| `io.sirix.node.SirixDeweyID` | expert | [SirixDeweyID.java](../bundles/sirix-core/src/main/java/io/sirix/node/SirixDeweyID.java) | Proposed, for the maintainer to confirm: the order label of a node; its arithmetic belongs to the engine |
| `io.sirix.node.interfaces.DeweyIdSerializer` | internal | [DeweyIdSerializer.java](../bundles/sirix-core/src/main/java/io/sirix/node/interfaces/DeweyIdSerializer.java) | How the page layer writes the records of a NodeKind |
| `io.sirix.query.ImplicitRevisionResolver` | internal | [ImplicitRevisionResolver.java](../bundles/sirix-query/src/main/java/io/sirix/query/ImplicitRevisionResolver.java) | How a paged query pins the revisions it does not name (QRY-801) |
| `io.sirix.query.SirixCompileChain` | stable | [SirixCompileChain.java](../bundles/sirix-query/src/main/java/io/sirix/query/SirixCompileChain.java) | Query core: compiles a query against the stores |
| `io.sirix.query.SirixQueryContext` | stable | [SirixQueryContext.java](../bundles/sirix-query/src/main/java/io/sirix/query/SirixQueryContext.java) | Query core: the context a query runs in |
| `io.sirix.query.SirixQueryContext.CommitStrategy` | stable | [SirixQueryContext.java](../bundles/sirix-query/src/main/java/io/sirix/query/SirixQueryContext.java) | Support type of SirixQueryContext |
| `io.sirix.query.StructuredDBItem` | stable | [StructuredDBItem.java](../bundles/sirix-query/src/main/java/io/sirix/query/StructuredDBItem.java) | Proposed, for the maintainer to confirm: what JsonDBItem and XmlDBNode have in common |
| `io.sirix.query.json.BasicJsonDBStore` | stable | [BasicJsonDBStore.java](../bundles/sirix-query/src/main/java/io/sirix/query/json/BasicJsonDBStore.java) | Query core: the JSON store users build |
| `io.sirix.query.json.BasicJsonDBStore.Builder` | stable | [BasicJsonDBStore.java](../bundles/sirix-query/src/main/java/io/sirix/query/json/BasicJsonDBStore.java) | Query core: the settings of the JSON store |
| `io.sirix.query.json.JsonDBCollection` | stable | [JsonDBCollection.java](../bundles/sirix-query/src/main/java/io/sirix/query/json/JsonDBCollection.java) | Query core: one JSON database as a collection |
| `io.sirix.query.json.JsonDBItem` | stable | [JsonDBItem.java](../bundles/sirix-query/src/main/java/io/sirix/query/json/JsonDBItem.java) | Proposed, for the maintainer to confirm: what a JSON collection and a query return |
| `io.sirix.query.json.JsonDBStore` | stable | [JsonDBStore.java](../bundles/sirix-query/src/main/java/io/sirix/query/json/JsonDBStore.java) | Query core: the databases a JSON query sees |
| `io.sirix.query.json.ProjectionSpec` | stable | [ProjectionSpec.java](../bundles/sirix-query/src/main/java/io/sirix/query/json/ProjectionSpec.java) | Proposed, for the maintainer to confirm: the projection argument of BasicJsonDBStore.create |
| `io.sirix.query.node.BasicXmlDBStore` | stable | [BasicXmlDBStore.java](../bundles/sirix-query/src/main/java/io/sirix/query/node/BasicXmlDBStore.java) | Query core: the XML store users build |
| `io.sirix.query.node.BasicXmlDBStore.Builder` | stable | [BasicXmlDBStore.java](../bundles/sirix-query/src/main/java/io/sirix/query/node/BasicXmlDBStore.java) | Query core: the settings of the XML store |
| `io.sirix.query.node.XmlDBCollection` | stable | [XmlDBCollection.java](../bundles/sirix-query/src/main/java/io/sirix/query/node/XmlDBCollection.java) | Query core: one XML database as a collection |
| `io.sirix.query.node.XmlDBNode` | stable | [XmlDBNode.java](../bundles/sirix-query/src/main/java/io/sirix/query/node/XmlDBNode.java) | Proposed, for the maintainer to confirm: what an XML collection and a query return |
| `io.sirix.query.node.XmlDBStore` | stable | [XmlDBStore.java](../bundles/sirix-query/src/main/java/io/sirix/query/node/XmlDBStore.java) | Query core: the databases an XML query sees |
| `io.sirix.query.node.XmlStoreOptions` | stable | [XmlStoreOptions.java](../bundles/sirix-query/src/main/java/io/sirix/query/node/XmlStoreOptions.java) | Proposed, for the maintainer to confirm: the options argument of the XML store and collection |
| `io.sirix.service.InsertPosition` | stable | [InsertPosition.java](../bundles/sirix-core/src/main/java/io/sirix/service/InsertPosition.java) | Proposed, for the maintainer to confirm: the position argument of JsonNodeTrx.copyNodeWithKey |
| `io.sirix.service.json.BasicJsonDiff` | stable | [BasicJsonDiff.java](../bundles/sirix-core/src/main/java/io/sirix/service/json/BasicJsonDiff.java) | Diff core: the JsonDiff users create |
| `io.sirix.service.json.JsonNewVersion` | expert | [JsonNewVersion.java](../bundles/sirix-core/src/main/java/io/sirix/service/json/JsonNewVersion.java) | A new version of a JSON document in one call (JAPI-118) |
| `io.sirix.service.validtime.ValidTimeRange` | stable | [ValidTimeRange.java](../bundles/sirix-core/src/main/java/io/sirix/service/validtime/ValidTimeRange.java) | Valid-time core: the range of a split (VTP-601) |
| `io.sirix.service.validtime.ValidTimeSplitError` | stable | [ValidTimeSplitError.java](../bundles/sirix-core/src/main/java/io/sirix/service/validtime/ValidTimeSplitError.java) | Valid-time core: the reason of a refused split (VTP-601) |
| `io.sirix.service.validtime.ValidTimeSplitException` | stable | [ValidTimeSplitException.java](../bundles/sirix-core/src/main/java/io/sirix/service/validtime/ValidTimeSplitException.java) | Valid-time core: a refused split (VTP-601) |
| `io.sirix.settings.RegionCompressionType` | stable | [RegionCompressionType.java](../bundles/sirix-core/src/main/java/io/sirix/settings/RegionCompressionType.java) | Proposed, for the maintainer to confirm: a storage setting of a resource |
| `io.sirix.settings.StringCompressionType` | stable | [StringCompressionType.java](../bundles/sirix-core/src/main/java/io/sirix/settings/StringCompressionType.java) | Proposed, for the maintainer to confirm: a storage setting of a resource |
| `io.sirix.settings.VersioningType` | stable | [VersioningType.java](../bundles/sirix-core/src/main/java/io/sirix/settings/VersioningType.java) | Configuration core: the versioning strategy of a resource |
| `io.sirix.transfer.ExportRefusedException` | expert | [ExportRefusedException.java](../bundles/sirix-core/src/main/java/io/sirix/transfer/ExportRefusedException.java) | Proposed, for the maintainer to confirm: a refused export file |
| `io.sirix.transfer.HistoryExport` | expert | [HistoryExport.java](../bundles/sirix-core/src/main/java/io/sirix/transfer/HistoryExport.java) | Proposed, for the maintainer to confirm: export of a history from a program; the form of the file has its own version (FMT-701) |
| `io.sirix.transfer.HistoryImport` | expert | [HistoryImport.java](../bundles/sirix-core/src/main/java/io/sirix/transfer/HistoryImport.java) | Proposed, for the maintainer to confirm: import of a history from a program |
| `io.sirix.transfer.TransferredResource` | expert | [TransferredResource.java](../bundles/sirix-core/src/main/java/io/sirix/transfer/TransferredResource.java) | Proposed, for the maintainer to confirm: what an export and an import return |

## Declared API signatures (JAPI-119)

### io.sirix.access.DatabaseConfiguration

```text
import io.sirix.access.DatabaseType;
import io.sirix.exception.SirixIOException;
import java.nio.file.Path;
import org.jspecify.annotations.Nullable;
[stable] public final class DatabaseConfiguration
[stable] public DatabaseConfiguration(Path);
[internal] public static final String SEGMENT_ALLOCATION_SIZE_PROPERTY = "sirix.allocator.maxSize";
[internal] public static DatabaseConfiguration deserialize(Path);
[internal] public static DatabaseConfiguration deserializeForTool(Path); // proposed, for the maintainer to confirm
[stable] public boolean equals(@Nullable Object);
[internal] public Path getConfigFile();
[stable] public Path getDatabaseFile();
[internal] public long getDatabaseId();
[stable] public String getDatabaseName();
[stable] public DatabaseType getDatabaseType();
[internal] public long getMaxResourceID();
[stable] public long getMaxSegmentAllocationSize();
[stable] public int hashCode();
[internal] public static void serialize(DatabaseConfiguration) throws SirixIOException;
[internal] public DatabaseConfiguration setDatabaseId(long);
[stable] public DatabaseConfiguration setDatabaseType(DatabaseType);
[stable] public DatabaseConfiguration setMaxSegmentAllocationSize(long);
[internal] public DatabaseConfiguration setMaximumResourceID(long);
[stable] public String toString();
```

### io.sirix.access.DatabaseConfiguration.DatabasePaths

```text
import java.nio.file.Path;
[internal] public enum DatabasePaths
[internal] enum CONFIG_BINARY
[internal] enum DATA
[internal] enum KEY_SELECTOR
[internal] enum LOCK
[internal] public static int compareStructure(Path);
[internal] public Path getFile();
[internal] public boolean isFolder();
[internal] public static DatabasePaths valueOf(String);
[internal] public static DatabasePaths[] values();
```

### io.sirix.access.DatabaseType

```text
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.User;
import io.sirix.api.Database;
import io.sirix.api.NodeReadOnlyTrx;
import io.sirix.api.NodeTrx;
import io.sirix.api.ResourceSession;
import io.sirix.node.SirixDeweyID;
import io.sirix.node.interfaces.Node;
import java.util.Optional;
[stable] public enum DatabaseType
[stable] enum JSON
[stable] enum XML
[internal] public abstract <R extends ResourceSession<? extends NodeReadOnlyTrx, ? extends NodeTrx>> Database<R> createDatabase(DatabaseConfiguration, User);
[internal] public static Optional<DatabaseType> fromString(String);
[internal] public abstract Node getDocumentNode(SirixDeweyID);
[internal] public String getStringType();
[stable] public static DatabaseType valueOf(String);
[stable] public static DatabaseType[] values();
```

### io.sirix.access.Databases

```text
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.DatabaseType;
import io.sirix.access.User;
import io.sirix.access.trx.RevisionEpochTracker;
import io.sirix.api.Database;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.api.xml.XmlResourceSession;
import io.sirix.cache.BufferManager;
import java.nio.file.Path;
import org.jspecify.annotations.Nullable;
[stable] public final class Databases
[internal] public static final String PROP_PAGE_CACHE = "sirix.cache.page";
[internal] public static final String PROP_RECORD_PAGE_CACHE = "sirix.cache.recordPage";
[internal] public static final String PROP_RECORD_PAGE_FRAGMENT_CACHE = "sirix.cache.recordPageFragment";
[internal] public static final String PROP_REVISION_ROOT_CACHE_ENTRIES = "sirix.cache.revisionRoot.max.entries";
[internal] public static void clearCachesForDatabase(long);
[internal] public static void clearCachesForResource(long, long);
[internal] public static void clearGlobalCaches();
[internal] public static @Nullable Database<JsonResourceSession> createAndOpenJsonDatabase(DatabaseConfiguration);
[internal] public static @Nullable Database<XmlResourceSession> createAndOpenXmlDatabase(DatabaseConfiguration);
[stable] public static boolean createJsonDatabase(DatabaseConfiguration);
[stable] public static boolean createXmlDatabase(DatabaseConfiguration);
[stable] public static boolean existsDatabase(Path);
[internal] public static void freeAllocatedMemory();
[stable] public static DatabaseType getDatabaseType(Path);
[internal] public static BufferManager getGlobalBufferManager();
[internal] public static RevisionEpochTracker getGlobalEpochTracker();
[stable] public static Database<JsonResourceSession> openJsonDatabase(Path);
[stable] public static Database<JsonResourceSession> openJsonDatabase(Path, User);
[stable] public static Database<XmlResourceSession> openXmlDatabase(Path);
[stable] public static Database<XmlResourceSession> openXmlDatabase(Path, User);
[internal] public static @Nullable BufferManager peekGlobalBufferManager();
[internal] public static void reinitializeBufferManagerForTesting(long, long);
[internal] public static void reinitializeBufferManagerForTesting(long, long, long);
[stable] public static void removeDatabase(Path);
[stable] public static void shutdown(); // proposed, for the maintainer to confirm
```

### io.sirix.access.ResourceConfiguration

```text
import io.sirix.BinaryEncodingVersion;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.ValidTimeConfig;
import io.sirix.access.trx.node.HashType;
import io.sirix.exception.SirixIOException;
import io.sirix.io.HashAlgorithm;
import io.sirix.io.StorageType;
import io.sirix.io.bytepipe.ByteHandlerPipeline;
import io.sirix.node.interfaces.RecordSerializer;
import io.sirix.settings.RegionCompressionType;
import io.sirix.settings.StringCompressionType;
import io.sirix.settings.VersioningType;
import java.nio.file.Path;
import java.util.UUID;
import net.openhft.hashing.LongHashFunction;
[stable] public final class ResourceConfiguration
[internal] public static final BinaryEncodingVersion BINARY_ENCODING_VERSION;
[internal] public static final HashType DEFAULT_HASH_TYPE; // proposed, for the maintainer to confirm
[internal] public static final String HASH_TYPE_PROPERTY = "sirix.hashType"; // proposed, for the maintainer to confirm
[internal] public static final String NODE_HASH_FUNCTION_ID = "XX3";
[internal] public final boolean areDeweyIDsStored;
[internal] public final ByteHandlerPipeline byteHandlePipeline;
[internal] public final int deweyIdSiblingDistance;
[internal] public final HashAlgorithm hashAlgorithm;
[internal] public final HashType hashType;
[internal] public final int maxNumberOfRevisionsToRestore;
[internal] public final LongHashFunction nodeHashFunction;
[internal] public final RecordSerializer recordPersister;
[internal] public final RegionCompressionType regionCompressionType;
[internal] public final boolean repairBulkInsertHashes;
[internal] public Path resourcePath;
[internal] public final UUID resourceUuid;
[internal] public final boolean saltRecordPages;
[internal] public final StorageType storageType;
[internal] public final StringCompressionType stringCompressionType;
[internal] public final boolean useTextCompression;
[internal] public final ValidTimeConfig validTimeConfig;
[internal] public final boolean verifyChecksumsOnRead;
[internal] public final VersioningType versioningType;
[internal] public final boolean withPathStatistics;
[internal] public final boolean withPathSummary;
[stable] public boolean aggregateKernel();
[internal] public static String canonicalResourceName(String);
[stable] public boolean customCommitTimestamps();
[internal] public static ResourceConfiguration deserialize(Path) throws SirixIOException;
[internal] public static ResourceConfiguration deserializeForTool(Path); // proposed, for the maintainer to confirm
[internal] public static ResourceConfiguration deserializeForTool(Path, DatabaseConfiguration);
[stable] public boolean equals(Object);
[internal] public static String formatIncarnationId(long);
[internal] public BinaryEncodingVersion getBinaryEncodingVersion();
[undecided] public long getCacheIdentity();
[internal] public Path getConfigFile();
[stable] public long getDatabaseId();
[stable] public long getID();
[internal] public long getIncarnationId();
[stable] public String getName();
[stable] public Path getResource();
[stable] public StorageType getStorageType();
[stable] public ValidTimeConfig getValidTimeConfig();
[stable] public boolean hasDescendantCounts();
[stable] public boolean hasValidTimeSupport();
[stable] public int hashCode();
[stable] public static Builder newBuilder(String);
[internal] public void publishFreshIncarnationId();
[internal] public static void publishFreshIncarnationId(Path);
[stable] public static void publishRequirePreconditions(Path, boolean);
[stable] public void publishRequirePreconditions(boolean);
[stable] public boolean requiresPreconditions();
[internal] public static void serialize(ResourceConfiguration) throws SirixIOException;
[internal] public ResourceConfiguration setID(long);
[undecided] public void startCacheIdentity();
[stable] public boolean storeChildCount();
[stable] public boolean storeDiffs();
[stable] public boolean storeNodeHistory();
[stable] public String toString();
```

### io.sirix.access.ResourceConfiguration.Builder

```text
import io.sirix.BinaryEncodingVersion;
import io.sirix.access.ValidTimeConfig;
import io.sirix.access.trx.node.HashType;
import io.sirix.io.HashAlgorithm;
import io.sirix.io.StorageType;
import io.sirix.io.bytepipe.ByteHandlerPipeline;
import io.sirix.node.interfaces.RecordSerializer;
import io.sirix.settings.RegionCompressionType;
import io.sirix.settings.StringCompressionType;
import io.sirix.settings.VersioningType;
import java.util.UUID;
[stable] public static final class Builder
[stable] public Builder(String);
[internal] public boolean storeDiffs;
[internal] public Builder binaryEncodingVersion(BinaryEncodingVersion);
[stable] public ResourceConfiguration build();
[stable] public Builder buildPathStatistics(boolean);
[stable] public Builder buildPathSummary(boolean);
[internal] public Builder byteHandlerPipeline(ByteHandlerPipeline);
[stable] public Builder customCommitTimestamps(boolean);
[stable] public Builder descendantCounts(boolean);
[stable] public Builder deweyIdSiblingDistance(int);
[stable] public Builder hashAlgorithm(HashAlgorithm);
[stable] public Builder hashType(HashType);
[stable] public Builder maxNumberOfRevisionsToRestore(int);
[internal] public Builder persistenter(RecordSerializer);
[stable] public Builder regionCompressionType(RegionCompressionType);
[internal] public Builder repairBulkInsertHashes(boolean);
[stable] public Builder requirePreconditions(boolean);
[internal] public Builder resourceUuid(UUID);
[stable] public Builder saltRecordPages(boolean);
[stable] public Builder storageType(StorageType);
[stable] public Builder storeChildCount(boolean);
[stable] public Builder storeDiffs(boolean);
[stable] public Builder storeNodeHistory(boolean);
[stable] public Builder stringCompressionType(StringCompressionType);
[stable] public String toString();
[stable] public Builder useConventionalValidTimePaths();
[stable] public Builder useDeweyIDs(boolean);
[stable] public Builder useTextCompression(boolean);
[stable] public Builder validTimeConfig(ValidTimeConfig);
[stable] public Builder validTimePaths(String, String);
[stable] public Builder verifyChecksumsOnRead(boolean);
[stable] public Builder versioningApproach(VersioningType);
```

### io.sirix.access.ResourceConfiguration.ResourcePaths

```text
import java.nio.file.Path;
[internal] public enum ResourcePaths
[internal] enum CONFIG_BINARY
[internal] enum DATA
[internal] enum ENCRYPTION_KEY
[internal] enum INDEXES
[internal] enum TRANSACTION_INTENT_LOG
[internal] enum UPDATE_OPERATIONS
[internal] public static int compareStructure(Path);
[internal] public Path getPath();
[internal] public boolean isFolder();
[internal] public static ResourcePaths valueOf(String);
[internal] public static ResourcePaths[] values();
```

### io.sirix.access.User

```text
import java.util.UUID;
[stable] public final class User
[stable] public User(String, UUID);
[stable] public boolean equals(Object);
[stable] public UUID getId();
[stable] public String getName();
[stable] public int hashCode();
[stable] public String toString();
```

### io.sirix.access.ValidTimeConfig

```text
import io.sirix.access.XmlValidTimePaths;
import org.jspecify.annotations.Nullable;
[stable] public final class ValidTimeConfig
[stable] public ValidTimeConfig(String, String);
[stable] public boolean equals(Object);
[internal] public String getNormalizedValidFromPath();
[internal] public String getNormalizedValidToPath();
[stable] public String getValidFromPath();
[stable] public String getValidToPath();
[internal] public @Nullable XmlValidTimePaths getXmlValidTimePaths();
[stable] public int hashCode();
[internal] public static String normalizePath(String);
[internal] public static String toSlashSeparatedPath(String);
[stable] public String toString();
[stable] public static ValidTimeConfig withConventionalPaths();
[stable] public static ValidTimeConfig withConventionalXmlPaths();
[stable] public static ValidTimeConfig withPaths(String, String);
```

### io.sirix.access.trx.node.AfterCommitState

```text
[stable] public enum AfterCommitState
[stable] enum CLOSE
[stable] enum KEEP_OPEN
[stable] enum KEEP_OPEN_ASYNC_COMMIT
[stable] enum KEEP_OPEN_ASYNC_FLUSH
[stable] public static final int MAX_ASYNC_FLUSH_NODE_COUNT;
[stable] public static AfterCommitState valueOf(String);
[stable] public static AfterCommitState[] values();
```

### io.sirix.access.trx.node.CommitCredentials

```text
import io.sirix.access.User;
[stable] public final class CommitCredentials
[stable] public CommitCredentials(User, String);
[stable] public String getMessage();
[stable] public User getUser();
```

### io.sirix.access.trx.node.HashType

```text
[stable] public enum HashType
[stable] enum NONE
[stable] enum ROLLING
[stable] public static HashType fromString(String);
[stable] public static HashType valueOf(String);
[stable] public static HashType[] values();
```

### io.sirix.access.trx.node.json.objectvalue.ArrayValue

```text
import io.sirix.access.trx.node.json.objectvalue.ObjectRecordValue;
import io.sirix.node.NodeKind;
[stable] public final class ArrayValue implements ObjectRecordValue<Void>
[stable] public ArrayValue();
[stable] public static final ArrayValue INSTANCE;
[stable] public NodeKind getKind();
[stable] public Void getValue();
```

### io.sirix.access.trx.node.json.objectvalue.BooleanValue

```text
import io.sirix.access.trx.node.json.objectvalue.ObjectRecordValue;
import io.sirix.node.NodeKind;
[stable] public final class BooleanValue implements ObjectRecordValue<Boolean>
[stable] public BooleanValue(boolean);
[stable] public static final BooleanValue FALSE;
[stable] public static final BooleanValue TRUE;
[stable] public NodeKind getKind();
[stable] public Boolean getValue();
[stable] public static BooleanValue of(boolean);
```

### io.sirix.access.trx.node.json.objectvalue.ByteStringValue

```text
import io.sirix.access.trx.node.json.objectvalue.ObjectRecordValue;
import io.sirix.node.NodeKind;
[internal] public final class ByteStringValue implements ObjectRecordValue<byte[]>
[internal] public ByteStringValue();
[internal] public ByteStringValue(byte[]);
[internal] public NodeKind getKind();
[internal] public int getLength();
[internal] public int getOffset();
[internal] public byte[] getValue();
[internal] public void set(byte[], int, int);
```

### io.sirix.access.trx.node.json.objectvalue.NullValue

```text
import io.sirix.access.trx.node.json.objectvalue.ObjectRecordValue;
import io.sirix.node.NodeKind;
[stable] public final class NullValue implements ObjectRecordValue<Void>
[stable] public NullValue();
[stable] public static final NullValue INSTANCE;
[stable] public NodeKind getKind();
[stable] public Void getValue();
```

### io.sirix.access.trx.node.json.objectvalue.NumberValue

```text
import io.sirix.access.trx.node.json.objectvalue.ObjectRecordValue;
import io.sirix.node.NodeKind;
[stable] public final class NumberValue implements ObjectRecordValue<Number>
[stable] public NumberValue(Number);
[stable] public NodeKind getKind();
[stable] public Number getValue();
```

### io.sirix.access.trx.node.json.objectvalue.ObjectRecordValue

```text
import io.sirix.node.NodeKind;
[stable] public interface ObjectRecordValue<T>
[stable] NodeKind getKind();
[stable] T getValue();
```

### io.sirix.access.trx.node.json.objectvalue.ObjectValue

```text
import io.sirix.access.trx.node.json.objectvalue.ObjectRecordValue;
import io.sirix.node.NodeKind;
[stable] public final class ObjectValue implements ObjectRecordValue<Void>
[stable] public ObjectValue();
[stable] public static final ObjectValue INSTANCE;
[stable] public NodeKind getKind();
[stable] public Void getValue();
```

### io.sirix.access.trx.node.json.objectvalue.PrimitiveNumberValue

```text
import io.sirix.access.trx.node.json.objectvalue.ObjectRecordValue;
[internal] public interface PrimitiveNumberValue extends ObjectRecordValue<Number>
[internal] static final byte INT = 1;
[internal] static final byte LONG = 2;
[internal] static final byte NONE = 0;
[internal] byte primitiveType();
[internal] long primitiveValue();
```

### io.sirix.access.trx.node.json.objectvalue.StringValue

```text
import io.sirix.access.trx.node.json.objectvalue.ObjectRecordValue;
import io.sirix.node.NodeKind;
[stable] public final class StringValue implements ObjectRecordValue<String>
[stable] public StringValue(String);
[stable] public NodeKind getKind();
[stable] public String getValue();
```

### io.sirix.api.Axis

```text
import io.sirix.api.NodeCursor;
import io.sirix.api.NodeReadOnlyTrx;
import io.sirix.api.SirixAxis;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.visitor.XmlNodeVisitor;
import io.sirix.api.xml.XmlNodeReadOnlyTrx;
import io.sirix.axis.IncludeSelf;
import io.sirix.index.path.summary.PathSummaryReader;
import it.unimi.dsi.fastutil.longs.LongIterable;
import it.unimi.dsi.fastutil.longs.LongIterator;
[expert] public interface Axis extends LongIterable, LongIterator, SirixAxis, AutoCloseable
[expert] JsonNodeReadOnlyTrx asJsonNodeReadTrx();
[expert] PathSummaryReader asPathSummary();
[expert] XmlNodeReadOnlyTrx asXmlNodeReadTrx();
[expert] default void close(); // proposed, for the maintainer to confirm
[expert] void foreach(XmlNodeVisitor);
[expert] NodeCursor getCursor();
[expert] long getStartKey();
[expert] <T extends NodeReadOnlyTrx & NodeCursor> T getTrx();
[expert] IncludeSelf includeSelf();
[expert] long nextNode();
[expert] long peek();
[expert] void reset(long);
```

### io.sirix.api.Builder

```text
[stable] public interface Builder<T>
[stable] T build();
```

### io.sirix.api.CommitOutcome

```text
[stable] public enum CommitOutcome
[stable] enum COMMITTED
[stable] enum NOT_COMMITTED
[stable] enum UNKNOWN
[stable] public static CommitOutcome valueOf(String);
[stable] public static CommitOutcome[] values();
```

### io.sirix.api.Database

```text
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.NodeReadOnlyTrx;
import io.sirix.api.NodeTrx;
import io.sirix.api.ResourceCreation;
import io.sirix.api.ResourceReplacement;
import io.sirix.api.ResourceSession;
import io.sirix.api.Transaction;
import java.nio.file.Path;
import java.util.List;
[stable] public interface Database<T extends ResourceSession<? extends NodeReadOnlyTrx, ? extends NodeTrx>> extends AutoCloseable
[undecided] ResourceCreation beginResourceCreation();
[stable] ResourceReplacement beginResourceReplacement(String); // proposed, for the maintainer to confirm
[stable] T beginResourceSession(String);
[internal] Transaction beginTransaction();
[stable] void close();
[stable] boolean createResource(ResourceConfiguration);
[stable] boolean existsResource(String);
[stable] DatabaseConfiguration getDatabaseConfig();
[stable] String getName();
[stable] long getResourceID(String);
[stable] String getResourceName(long);
[stable] boolean isOpen();
[stable] List<Path> listResources();
[stable] Database<T> removeResource(String);
```

### io.sirix.api.Expression

```text
import io.sirix.exception.SirixXPathException;
[internal] @FunctionalInterface public interface Expression
[internal] void evaluate() throws SirixXPathException;
```

### io.sirix.api.Filter

```text
[expert] public interface Filter<R>
[expert] boolean filter();
[expert] R getTrx();
[expert] void setTrx(R);
```

### io.sirix.api.ItemList

```text
import io.sirix.node.interfaces.Node;
[internal] public interface ItemList<T extends Node>
[internal] int addItem(T);
[internal] T getItem(long);
[internal] int size();
```

### io.sirix.api.JsonDiff

```text
import io.sirix.api.json.JsonResourceSession;
[stable] public interface JsonDiff
[stable] String generateDiff(JsonResourceSession, int, int);
[stable] String generateDiff(JsonResourceSession, int, int, long, long);
```

### io.sirix.api.Movement

```text
[stable] public enum Movement
[stable] enum NONE
[stable] enum TOPARENT
[stable] public static Movement valueOf(String);
[stable] public static Movement[] values();
```

### io.sirix.api.NodeCursor

```text
import io.sirix.node.NodeKind;
import io.sirix.node.interfaces.immutable.ImmutableNode;
[stable] public interface NodeCursor extends AutoCloseable
[stable] long getFirstChildKey();
[stable] NodeKind getFirstChildKind();
[stable] NodeKind getKind();
[stable] long getLastChildKey();
[stable] NodeKind getLastChildKind();
[stable] long getLeftSiblingKey();
[stable] NodeKind getLeftSiblingKind();
[internal] ImmutableNode getNode();
[stable] long getNodeKey();
[stable] long getParentKey();
[stable] NodeKind getParentKind();
[stable] long getRightSiblingKey();
[stable] NodeKind getRightSiblingKind();
[stable] boolean hasFirstChild();
[stable] boolean hasLastChild();
[stable] boolean hasLeftSibling();
[stable] boolean hasNode(long);
[stable] boolean hasParent();
[stable] boolean hasRightSibling();
[stable] boolean moveTo(long);
[stable] boolean moveToDocumentRoot();
[stable] boolean moveToFirstChild();
[stable] boolean moveToLastChild();
[stable] boolean moveToLeftSibling();
[stable] boolean moveToNext();
[stable] boolean moveToNextFollowing();
[stable] boolean moveToParent();
[stable] boolean moveToPrevious();
[stable] boolean moveToRightSibling();
```

### io.sirix.api.NodeReadOnlyTrx

```text
import io.brackit.query.atomic.QNm;
import io.sirix.access.User;
import io.sirix.access.trx.node.CommitCredentials;
import io.sirix.api.NodeTrx;
import io.sirix.api.ResourceSession;
import io.sirix.api.StorageEngineReader;
import io.sirix.node.NodeKind;
import io.sirix.node.SirixDeweyID;
import java.time.Instant;
import java.util.Optional;
[stable] public interface NodeReadOnlyTrx extends AutoCloseable
[stable] void close();
[stable] long getChildCount();
[stable] CommitCredentials getCommitCredentials();
[stable] long getDescendantCount();
[internal] SirixDeweyID getDeweyID();
[stable] long getHash();
[stable] int getId();
[stable] int getLastModifiedRevisionNumber();
[stable] long getMaxNodeKey();
[stable] QNm getName();
[stable] long getNodeKey();
[internal] NodeKind getPathKind();
[internal] long getPathNodeKey();
[stable] int getPreviousRevisionNumber();
[stable] ResourceSession<? extends NodeReadOnlyTrx, ? extends NodeTrx> getResourceSession();
[stable] int getRevisionNumber();
[stable] Instant getRevisionTimestamp();
[internal] StorageEngineReader getStorageEngineReader();
[stable] Optional<User> getUser();
[stable] String getValue();
[stable] default byte[] getValueBytes();
[stable] boolean hasChildren();
[stable] boolean isClosed();
[stable] boolean isDocumentRoot();
[undecided] boolean isRevisionRequested();
[internal] int keyForName(String);
[undecided] void markRevisionRequested();
[stable] boolean moveTo(long);
[internal] String nameForKey(int);
[internal] boolean storeDeweyIDs();
[stable] default boolean valueEquals(byte[]);
```

### io.sirix.api.NodeTrx

```text
import io.sirix.access.User;
import io.sirix.api.ChangeBasis;
import io.sirix.api.NodeReadOnlyTrx;
import io.sirix.api.PostCommitHook;
import io.sirix.api.PreCommitHook;
import io.sirix.api.StorageEngineWriter;
import io.sirix.api.WritePrecondition;
import io.sirix.index.path.summary.PathSummaryReader;
import java.time.Instant;
import java.util.Optional;
import org.jspecify.annotations.Nullable;
[stable] public interface NodeTrx extends NodeReadOnlyTrx
[expert] NodeTrx addPostCommitHook(PostCommitHook);
[expert] NodeTrx addPreCommitHook(PreCommitHook);
[expert] void awaitPendingAsyncCommit();
[undecided] ChangeBasis basisFor(int, boolean);
[stable] void checkPrecondition(WritePrecondition);
[stable] void close();
[stable] default NodeTrx commit();
[stable] default NodeTrx commit(@Nullable String);
[stable] NodeTrx commit(@Nullable String, @Nullable Instant);
[internal] long getMutationSequence();
[internal] PathSummaryReader getPathSummary();
[internal] StorageEngineWriter getStorageEngineWriter();
[internal] default long getStructuralMutationSequence();
[stable] Optional<User> getUserOfRevisionToRepresent();
[internal] void markRollbackOnly(Throwable);
[stable] NodeTrx remove();
[stable] NodeTrx revertTo(int);
[stable] NodeTrx rollback();
[expert] default void runLocked(Runnable);
[stable] NodeTrx truncateTo(int);
```

### io.sirix.api.PostCommitHook

```text
import io.sirix.api.NodeReadOnlyTrx;
[expert] @FunctionalInterface public interface PostCommitHook
[expert] void postCommit(NodeReadOnlyTrx);
```

### io.sirix.api.PreCommitHook

```text
import io.sirix.api.NodeReadOnlyTrx;
[expert] @FunctionalInterface public interface PreCommitHook
[expert] void preCommit(NodeReadOnlyTrx);
```

### io.sirix.api.RecordHistoryVisitor

```text
import io.sirix.node.interfaces.DataRecord;
[expert] @FunctionalInterface public interface RecordHistoryVisitor
[expert] void visit(int, DataRecord);
```

### io.sirix.api.RecordRunVisitor

```text
import io.sirix.node.interfaces.DataRecord;
[expert] @FunctionalInterface public interface RecordRunVisitor
[expert] void visit(int, int, DataRecord);
```

### io.sirix.api.ResourceReplacement

```text
[stable] public interface ResourceReplacement extends AutoCloseable
[stable] void close();
[stable] void publish();
[stable] void publish(long, int);
[stable] String stagedResourceName();
[stable] String targetResourceName();
```

### io.sirix.api.ResourceSession

```text
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.User;
import io.sirix.access.trx.node.AfterCommitState;
import io.sirix.access.trx.node.IndexController;
import io.sirix.api.CommitOutcome;
import io.sirix.api.NodeCursor;
import io.sirix.api.NodeReadOnlyTrx;
import io.sirix.api.NodeTrx;
import io.sirix.api.RecordHistoryVisitor;
import io.sirix.api.RecordRunVisitor;
import io.sirix.api.RevisionInfo;
import io.sirix.api.StorageEngineReader;
import io.sirix.api.StorageEngineWriter;
import io.sirix.index.interval.ValidTimeReadCache;
import io.sirix.index.path.summary.PathSummaryReader;
import java.nio.file.Path;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.TimeUnit;
import org.jspecify.annotations.Nullable;
[stable] public interface ResourceSession<R extends NodeReadOnlyTrx & NodeCursor, W extends NodeTrx & NodeCursor> extends AutoCloseable
[internal] int activeTrxCount();
[stable] default R beginNodeReadOnlyTrx();
[stable] R beginNodeReadOnlyTrx(Instant);
[stable] R beginNodeReadOnlyTrx(int);
[stable] W beginNodeTrx();
[stable] W beginNodeTrx(AfterCommitState);
[stable] W beginNodeTrx(int);
[stable] W beginNodeTrx(int, AfterCommitState);
[stable] W beginNodeTrx(int, TimeUnit);
[stable] W beginNodeTrx(int, TimeUnit, AfterCommitState);
[stable] W beginNodeTrx(int, int, TimeUnit);
[stable] W beginNodeTrx(int, int, TimeUnit, AfterCommitState);
[internal] default StorageEngineReader beginStorageEngineReader();
[internal] StorageEngineReader beginStorageEngineReader(int);
[internal] default StorageEngineWriter beginStorageEngineWriter();
[internal] StorageEngineWriter beginStorageEngineWriter(int);
[stable] void close();
[internal] void closeSharedReadOnlyTrxs(int);
[stable] List<RevisionInfo> getHistory();
[stable] List<RevisionInfo> getHistory(int);
[stable] List<RevisionInfo> getHistory(int, int);
[stable] long[] getHistoryTimestampsMicros();
[stable] long[] getHistoryTimestampsMicros(int, int);
[stable] int getMostRecentRevisionNumber();
[internal] Optional<R> getNodeReadTrxByTrxId(Integer);
[stable] Optional<W> getNodeTrx();
[internal] R getOrCreateSharedReadOnlyTrx(int);
[stable] int[] getRecordChangeRevisions(long);
[stable] ResourceConfiguration getResourceConfig();
[stable] Path getResourcePath();
[stable] int getRevisionNumber(Instant);
[stable] int getRevisionNumber(Instant, int);
[internal] <C extends IndexController<R, W>> C getRtxIndexController(int);
[stable] Optional<User> getUser();
[internal] default @Nullable ValidTimeReadCache getValidTimeReadCache();
[internal] <C extends IndexController<R, W>> C getWtxIndexController(int);
[internal] boolean hasRunningNodeWriteTrx();
[stable] boolean isClosed();
[internal] default @Nullable StorageEngineReader openDerivedIndexReader(StorageEngineReader);
[internal] default PathSummaryReader openPathSummary();
[internal] PathSummaryReader openPathSummary(int);
[stable] CommitOutcome resolveCommitOutcome(int, Instant);
[expert] void scanRecordHistory(long, RecordHistoryVisitor);
[expert] void scanValueRuns(long, RecordRunVisitor);
```

### io.sirix.api.RevisionInfo

```text
import io.sirix.access.User;
import java.time.Instant;
import java.util.Optional;
[stable] public final class RevisionInfo
[stable] public RevisionInfo(User, int, Instant, String);
[stable] public boolean equals(Object);
[stable] public Optional<String> getCommitMessage();
[stable] public int getRevision();
[stable] public Instant getRevisionTimestamp();
[stable] public User getUser();
[stable] public int hashCode();
[stable] public String toString();
```

### io.sirix.api.SirixAxis

```text
[expert] public interface SirixAxis
```

### io.sirix.api.StorageEngineReader

```text
import io.sirix.access.trx.node.CommitCredentials;
import io.sirix.access.trx.page.NodeStorageEngineReader;
import io.sirix.api.NodeReadOnlyTrx;
import io.sirix.api.NodeTrx;
import io.sirix.api.ResourceSession;
import io.sirix.cache.BufferManager;
import io.sirix.cache.IndexLogKey;
import io.sirix.index.IndexType;
import io.sirix.index.hot.cache.HOTMiniPageCache;
import io.sirix.index.hot.page.HOTLeafEntry;
import io.sirix.index.hot.page.HOTLeafPage;
import io.sirix.index.hot.reader.HOTReadIntent;
import io.sirix.io.Reader;
import io.sirix.node.NodeKind;
import io.sirix.node.interfaces.DataRecord;
import io.sirix.page.CASPage;
import io.sirix.page.ChangeLogIndexPage;
import io.sirix.page.DeweyIDPage;
import io.sirix.page.IndirectPage;
import io.sirix.page.KeyValueLeafPage;
import io.sirix.page.NamePage;
import io.sirix.page.OverflowPage;
import io.sirix.page.PageReference;
import io.sirix.page.PathPage;
import io.sirix.page.PathSummaryPage;
import io.sirix.page.ProjectionIndexPage;
import io.sirix.page.RegionsOnlyPage;
import io.sirix.page.RevisionRootPage;
import io.sirix.page.TemporalAggregateIndexPage;
import io.sirix.page.UberPage;
import io.sirix.page.ValidTimeIndexPage;
import io.sirix.page.ValuePage;
import io.sirix.page.VectorPage;
import io.sirix.page.interfaces.KeyValuePage;
import io.sirix.page.interfaces.Page;
import io.sirix.page.row.ShapeTable;
import java.util.List;
import org.jspecify.annotations.Nullable;
[internal] public interface StorageEngineReader extends AutoCloseable
[internal] default void cacheProjectionDictionaryRecord(long, DataRecord);
[internal] default @Nullable DataRecord cachedProjectionDictionaryRecord(long);
[internal] void close();
[internal] IndirectPage dereferenceIndirectPageReference(PageReference);
[internal] default void ensureFsstSymbolTable(KeyValueLeafPage);
[internal] default void evictProjectionDictionaryRecord(long);
[internal] default byte @Nullable [] fsstSymbolTable(long);
[internal] RevisionRootPage getActualRevisionRootPage();
[internal] BufferManager getBufferManager();
[internal] CASPage getCASPage(RevisionRootPage);
[internal] ChangeLogIndexPage getChangeLogIndexPage(RevisionRootPage);
[internal] CommitCredentials getCommitCredentials();
[internal] int getCurrentMaxIndirectPageTreeLevel(IndexType, int, RevisionRootPage);
[internal] long getDatabaseId();
[internal] default @Nullable StorageEngineReader getDerivedIndexReader();
[internal] DeweyIDPage getDeweyIDPage(RevisionRootPage);
[internal] HOTLeafPage getHOTLeafPage(IndexType, int);
[internal] @Nullable PageReference getLeafPageReference(long, int, IndexType);
[internal] String getName(int, NodeKind);
[internal] long getNameCount(int, NodeKind);
[internal] NamePage getNamePage(RevisionRootPage);
[internal] PathPage getPathPage(RevisionRootPage);
[internal] PathSummaryPage getPathSummaryPage(RevisionRootPage);
[internal] ProjectionIndexPage getProjectionIndexPage(RevisionRootPage);
[internal] byte[] getRawName(int, NodeKind);
[internal] Reader getReader();
[internal] <V extends DataRecord> V getRecord(long, IndexType, int);
[internal] NodeStorageEngineReader.PageReferenceToPage getRecordPage(IndexLogKey);
[internal] default RegionsOnlyPage @Nullable [] getRecordPageFragmentRegions(IndexLogKey, int);
[internal] default RegionsOnlyPage @Nullable [] getRecordPageFragmentRegions(IndexLogKey, int, boolean);
[internal] default @Nullable RegionsOnlyPage getRecordPageRegionsOnly(IndexLogKey, int, int);
[internal] @Nullable PageReference getReferenceToLeafOfSubtree(PageReference, long, int, IndexType, RevisionRootPage);
[internal] long getResourceId();
[internal] ResourceSession<? extends NodeReadOnlyTrx, ? extends NodeTrx> getResourceSession();
[internal] int getRevisionNumber();
[internal] TemporalAggregateIndexPage getTemporalAggregateIndexPage(RevisionRootPage);
[internal] StorageEngineReader getTransactionView();
[internal] int getTrxId();
[internal] UberPage getUberPage();
[internal] ValidTimeIndexPage getValidTimeIndexPage(RevisionRootPage);
[internal] DataRecord getValue(KeyValuePage<? extends DataRecord>, long);
[internal] @Nullable ValuePage getValuePage(RevisionRootPage);
[internal] VectorPage getVectorPage(RevisionRootPage);
[internal] boolean hasTrxIntentLog();
[internal] default long hotPagesReadAlone();
[internal] boolean isClosed();
[internal] default int keyForName(String, NodeKind);
[internal] List<HOTLeafPage> loadHOTLeafFragments(PageReference);
[internal] @Nullable Page loadHOTPage(PageReference);
[internal] @Nullable Page loadHOTPageAndGuard(PageReference);
[internal] default int loadHOTPagesTogether(PageReference[], int);
[internal] RevisionRootPage loadRevRoot(int);
[internal] long pageKey(long, IndexType);
[internal] default void prefetchPageSpans(PageReference[], int);
[internal] default void prefetchRecordPages(long[], int, IndexType);
[internal] RecordPageGuard preserveRecordPageGuard();
[internal] default @Nullable HOTLeafEntry readHOTProjectionEntry(PageReference, byte[], long);
[internal] default @Nullable HOTLeafEntry readHOTProjectionEntry(PageReference, byte[], long, HOTReadIntent);
[internal] default @Nullable HOTLeafEntry readHOTProjectionEntry(PageReference, byte[], long, HOTReadIntent, @Nullable HOTMiniPageCache.ReadScope);
[internal] default void readPathSummaryWithNames();
[internal] default @Nullable OverflowPage readSideOverflowPage(PageReference);
[internal] default OverflowPage @Nullable [] readSideOverflowPageBatch(long[]);
[internal] static int recordPageOffset(long);
[internal] default int recordPagePrefetchBatch();
[internal] void releaseHOTLeafFragments(List<HOTLeafPage>, @Nullable HOTLeafPage);
[internal] ShapeTable shapes();
```

### io.sirix.api.StorageEngineReader.RecordPageGuard

```text
[internal] public interface RecordPageGuard extends AutoCloseable
[internal] void close();
```

### io.sirix.api.StorageEngineWriter

```text
import io.sirix.access.User;
import io.sirix.api.StorageEngineReader;
import io.sirix.cache.PageContainer;
import io.sirix.cache.PageGuard;
import io.sirix.cache.TransactionIntentLog;
import io.sirix.index.IndexType;
import io.sirix.node.BytesOut;
import io.sirix.node.NodeKind;
import io.sirix.node.interfaces.DataRecord;
import io.sirix.page.KeyValueLeafPage;
import io.sirix.page.PageReference;
import io.sirix.page.RevisionRootPage;
import io.sirix.page.UberPage;
import io.sirix.page.ValuePage;
import io.sirix.page.interfaces.Page;
import io.sirix.page.pax.GlobalStringDictionaries;
import io.sirix.page.row.ShapeAppender;
import java.time.Instant;
import java.util.function.LongConsumer;
import java.util.function.LongFunction;
import org.jspecify.annotations.Nullable;
[internal] public interface StorageEngineWriter extends StorageEngineReader
[internal] PageGuard acquireGuardForNode(long);
[internal] default void addNameCount(int, long, NodeKind);
[internal] default void adoptCommitCredentials(@Nullable User, @Nullable String);
[internal] default void adoptDocumentLeafPage(KeyValueLeafPage);
[internal] default void allocateForDocumentCreation();
[internal] StorageEngineWriter appendLogRecord(PageReference, PageContainer);
[internal] void assertTransactionWritable();
[internal] default void asyncFlush();
[internal] default void asyncFlushStorageEpoch();
[internal] default void awaitPendingAsyncFlush();
[internal] default void captureRecordForDeferredRead(long);
[internal] default UberPage commit();
[internal] void commit(PageReference);
[internal] default UberPage commit(@Nullable String);
[internal] default UberPage commit(@Nullable String, @Nullable Instant);
[internal] default UberPage commit(@Nullable String, @Nullable Instant, boolean);
[internal] UberPage commit(@Nullable String, @Nullable Instant, boolean, boolean);
[internal] void commitShapeTable(RevisionRootPage);
[internal] default UberPage commitWritePages(@Nullable String, @Nullable Instant, boolean);
[internal] int createNameKey(String, NodeKind);
[internal] <V extends DataRecord> V createRecord(V, IndexType, int);
[internal] PageContainer dereferenceRecordPageForModification(PageReference);
[internal] default byte[] encodeStringValueForInsert(KeyValueLeafPage, byte[], int, int);
[internal] void enterFirstName(String, NodeKind);
[internal] default KeyValueLeafPage getAllocKvl();
[internal] default long getAllocNodeKey();
[internal] default int getAllocSlotOffset();
[internal] default @Nullable PageContainer getChangedDocumentPage(long);
[internal] default @Nullable DataRecord getDetachedRecordForRead(KeyValueLeafPage, long);
[internal] TransactionIntentLog getLog();
[internal] PageContainer getLogRecord(PageReference);
[internal] default @Nullable KeyValueLeafPage getModifiedPageForRead(long, IndexType, int);
[internal] int getRevisionToRepresent();
[internal] StorageEngineReader getStorageEngineReader();
[internal] default void hardenCommit(UberPage, boolean);
[internal] default void installDocumentPageEncodedListener(@Nullable LongConsumer);
[internal] default void installDocumentStringDictionaries(@Nullable GlobalStringDictionaries);
[internal] default void installDocumentStringDictionaryFactory(@Nullable LongFunction<GlobalStringDictionaries>);
[internal] default void installEncodePassCompleteListener(@Nullable Runnable);
[internal] default void installLiveDocumentStringReadView(@Nullable GlobalStringDictionaries);
[internal] default boolean isAsyncFlushLogBoundaryReached();
[internal] default boolean isReadOnlyPageForRead(KeyValueLeafPage);
[internal] default boolean isStorageEpochLogBoundaryReached();
[internal] int keyForName(String, NodeKind);
[internal] void markTransactionRollbackOnly(Throwable);
[internal] BytesOut<?> newBufferedBytesInstance();
[internal] void persistRecord(DataRecord, IndexType, int);
[internal] default @Nullable Throwable postCommitCleanupFailure();
[internal] default KeyValueLeafPage prepareDocumentLeafForBlit(long);
[internal] <V extends DataRecord> V prepareRecordForModification(long, IndexType, int);
[internal] default <V extends DataRecord> V prepareRecordForModificationDocument(long);
[internal] <P extends Page> P prepareSecondaryIndexPage(IndexType);
[internal] ValuePage prepareValuePage();
[internal] default void recordAsyncFlushForegroundNanos(long);
[internal] default void releasePageForRead(@Nullable KeyValueLeafPage);
[internal] void removeRecord(long, IndexType, int);
[internal] int reserveNameKey(String, NodeKind);
[internal] UberPage rollback();
[internal] default void setStorageEpochSpilling(boolean);
[internal] default void setWriteSingletonBinder(WriteSingletonBinder);
[internal] ShapeAppender shapeAppender();
[internal] default void stageOverflowCarriersOfLiveLeaf(KeyValueLeafPage);
[internal] default boolean stageUncommittedOverflowPage(PageReference);
[internal] default boolean stageUncommittedOverflowPage(PageReference, long);
[internal] StorageEngineWriter truncateTo(int);
```

### io.sirix.api.StorageEngineWriter.WriteSingletonBinder

```text
import io.sirix.node.interfaces.DataRecord;
import io.sirix.page.KeyValueLeafPage;
[internal] @FunctionalInterface public interface WriteSingletonBinder
[internal] DataRecord bind(KeyValueLeafPage, int, long);
```

### io.sirix.api.Transaction

```text
import io.sirix.api.NodeTrx;
[internal] public interface Transaction extends AutoCloseable
[internal] Transaction add(NodeTrx);
[internal] void close();
[internal] Transaction commit();
[internal] long getId();
[internal] Transaction rollback();
```

### io.sirix.api.TransactionManager

```text
import io.sirix.api.Transaction;
[internal] public interface TransactionManager extends AutoCloseable
[internal] Transaction beginTransaction();
[internal] void close();
[internal] TransactionManager closeTransaction(Transaction);
```

### io.sirix.api.WritePrecondition

```text
import org.jspecify.annotations.Nullable;
[stable] public final class WritePrecondition
[stable] public long incarnationId();
[stable] public static WritePrecondition insertionPointUnchanged(long, int, long, long, InsertionSide);
[stable] public long nodeKey();
[stable] public long parentKey();
[stable] public static WritePrecondition resourceUnchanged(long, int);
[stable] public int revision();
[stable] public @Nullable InsertionSide side();
[stable] public static WritePrecondition subtreeUnchanged(long, int, long);
[stable] public TargetKind targetKind();
[stable] public String toString();
```

### io.sirix.api.WritePrecondition.InsertionSide

```text
[stable] public enum InsertionSide
[stable] enum FIRST_CHILD
[stable] enum LAST_CHILD
[stable] enum LEFT_SIBLING
[stable] enum RIGHT_SIBLING
[stable] public boolean isChildSide();
[stable] public static InsertionSide valueOf(String);
[stable] public static InsertionSide[] values();
```

### io.sirix.api.WritePrecondition.TargetKind

```text
[stable] public enum TargetKind
[stable] enum INSERTION_POINT
[stable] enum RESOURCE
[stable] enum SUBTREE
[stable] public static TargetKind valueOf(String);
[stable] public static TargetKind[] values();
```

### io.sirix.api.json.JsonNodeReadOnlyTrx

```text
import com.google.gson.JsonObject;
import io.sirix.api.NodeCursor;
import io.sirix.api.NodeReadOnlyTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.api.visitor.JsonNodeVisitor;
import io.sirix.api.visitor.VisitResult;
import io.sirix.node.SirixDeweyID;
import java.util.List;
[stable] public interface JsonNodeReadOnlyTrx extends NodeCursor, NodeReadOnlyTrx
[stable] VisitResult acceptVisitor(JsonNodeVisitor);
[stable] boolean getBooleanValue();
[stable] default byte[] getNameBytes();
[internal] int getNameKey();
[stable] Number getNumberValue();
[stable] JsonResourceSession getResourceSession();
[stable] List<JsonObject> getUpdateOperations();
[stable] List<JsonObject> getUpdateOperationsInSubtreeOfNode(SirixDeweyID, long);
[stable] String getValue();
[stable] boolean isArray();
[stable] boolean isBooleanValue();
[internal] boolean isFusedSyntheticChild();
[stable] boolean isNullValue();
[stable] boolean isNumberValue();
[stable] boolean isObject();
[stable] boolean isObjectKey();
[stable] boolean isStringValue();
[stable] boolean moveTo(long);
[stable] boolean moveToDocumentRoot();
[stable] boolean moveToFirstChild();
[stable] boolean moveToLastChild();
[stable] boolean moveToLeftSibling();
[stable] boolean moveToNext();
[stable] boolean moveToNextFollowing();
[stable] boolean moveToParent();
[stable] boolean moveToPrevious();
[stable] boolean moveToRightSibling();
```

### io.sirix.api.json.JsonNodeTrx

```text
import com.fasterxml.jackson.core.JsonParser;
import com.google.gson.stream.JsonReader;
import io.brackit.query.jdm.Item;
import io.sirix.access.trx.node.json.objectvalue.ObjectRecordValue;
import io.sirix.api.NodeTrx;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.service.InsertPosition;
[stable] public interface JsonNodeTrx extends JsonNodeReadOnlyTrx, NodeTrx
[stable] JsonNodeTrx copyNodeWithKey(JsonNodeReadOnlyTrx, InsertPosition);
[stable] JsonNodeTrx copySubtreeAsFirstChild(JsonNodeReadOnlyTrx);
[stable] JsonNodeTrx copySubtreeAsLeftSibling(JsonNodeReadOnlyTrx);
[stable] JsonNodeTrx copySubtreeAsRightSibling(JsonNodeReadOnlyTrx);
[stable] JsonNodeTrx insertArrayAsFirstChild();
[stable] JsonNodeTrx insertArrayAsLastChild();
[stable] JsonNodeTrx insertArrayAsLeftSibling();
[stable] JsonNodeTrx insertArrayAsRightSibling();
[stable] JsonNodeTrx insertBooleanValueAsFirstChild(boolean);
[stable] JsonNodeTrx insertBooleanValueAsLastChild(boolean);
[stable] JsonNodeTrx insertBooleanValueAsLeftSibling(boolean);
[stable] JsonNodeTrx insertBooleanValueAsRightSibling(boolean);
[stable] default LdjsonResult insertLdjsonAsFirstChild(JsonParser, Commit);
[stable] default LdjsonResult insertLdjsonAsLastChild(JsonParser, Commit);
[stable] JsonNodeTrx insertNullValueAsFirstChild();
[stable] JsonNodeTrx insertNullValueAsLastChild();
[stable] JsonNodeTrx insertNullValueAsLeftSibling();
[stable] JsonNodeTrx insertNullValueAsRightSibling();
[stable] JsonNodeTrx insertNumberValueAsFirstChild(Number);
[stable] JsonNodeTrx insertNumberValueAsLastChild(Number);
[stable] JsonNodeTrx insertNumberValueAsLeftSibling(Number);
[stable] JsonNodeTrx insertNumberValueAsRightSibling(Number);
[stable] JsonNodeTrx insertObjectAsFirstChild();
[stable] JsonNodeTrx insertObjectAsLastChild();
[stable] JsonNodeTrx insertObjectAsLeftSibling();
[stable] JsonNodeTrx insertObjectAsRightSibling();
[stable] JsonNodeTrx insertObjectRecordAsFirstChild(String, ObjectRecordValue<?>);
[stable] JsonNodeTrx insertObjectRecordAsLastChild(String, ObjectRecordValue<?>);
[stable] JsonNodeTrx insertObjectRecordAsLeftSibling(String, ObjectRecordValue<?>);
[stable] JsonNodeTrx insertObjectRecordAsRightSibling(String, ObjectRecordValue<?>);
[stable] JsonNodeTrx insertObjectRecordWithPrimitiveAsFirstChild(String, ObjectRecordValue<?>);
[stable] JsonNodeTrx insertObjectRecordWithPrimitiveAsRightSibling(String, ObjectRecordValue<?>);
[stable] JsonNodeTrx insertStringValueAsFirstChild(String);
[stable] JsonNodeTrx insertStringValueAsLastChild(String);
[stable] JsonNodeTrx insertStringValueAsLeftSibling(String);
[stable] JsonNodeTrx insertStringValueAsRightSibling(String);
[stable] default JsonNodeTrx insertSubtreeAsFirstChild(Item);
[stable] default JsonNodeTrx insertSubtreeAsFirstChild(Item, Commit);
[stable] default JsonNodeTrx insertSubtreeAsFirstChild(Item, Commit, CheckParentNode);
[stable] JsonNodeTrx insertSubtreeAsFirstChild(Item, Commit, CheckParentNode, SkipRootToken);
[stable] default JsonNodeTrx insertSubtreeAsFirstChild(JsonParser);
[stable] default JsonNodeTrx insertSubtreeAsFirstChild(JsonParser, Commit);
[stable] default JsonNodeTrx insertSubtreeAsFirstChild(JsonParser, Commit, CheckParentNode);
[stable] JsonNodeTrx insertSubtreeAsFirstChild(JsonParser, Commit, CheckParentNode, SkipRootToken);
[stable] default JsonNodeTrx insertSubtreeAsFirstChild(JsonReader);
[stable] default JsonNodeTrx insertSubtreeAsFirstChild(JsonReader, Commit);
[stable] default JsonNodeTrx insertSubtreeAsFirstChild(JsonReader, Commit, CheckParentNode);
[stable] JsonNodeTrx insertSubtreeAsFirstChild(JsonReader, Commit, CheckParentNode, SkipRootToken);
[stable] default JsonNodeTrx insertSubtreeAsLastChild(Item);
[stable] default JsonNodeTrx insertSubtreeAsLastChild(Item, Commit);
[stable] default JsonNodeTrx insertSubtreeAsLastChild(Item, Commit, CheckParentNode);
[stable] JsonNodeTrx insertSubtreeAsLastChild(Item, Commit, CheckParentNode, SkipRootToken);
[stable] default JsonNodeTrx insertSubtreeAsLastChild(JsonParser);
[stable] default JsonNodeTrx insertSubtreeAsLastChild(JsonParser, Commit);
[stable] default JsonNodeTrx insertSubtreeAsLastChild(JsonParser, Commit, CheckParentNode);
[stable] JsonNodeTrx insertSubtreeAsLastChild(JsonParser, Commit, CheckParentNode, SkipRootToken);
[stable] default JsonNodeTrx insertSubtreeAsLastChild(JsonReader);
[stable] default JsonNodeTrx insertSubtreeAsLastChild(JsonReader, Commit);
[stable] default JsonNodeTrx insertSubtreeAsLastChild(JsonReader, Commit, CheckParentNode);
[stable] JsonNodeTrx insertSubtreeAsLastChild(JsonReader, Commit, CheckParentNode, SkipRootToken);
[stable] default JsonNodeTrx insertSubtreeAsLeftSibling(Item);
[stable] default JsonNodeTrx insertSubtreeAsLeftSibling(Item, Commit);
[stable] default JsonNodeTrx insertSubtreeAsLeftSibling(Item, Commit, CheckParentNode);
[stable] JsonNodeTrx insertSubtreeAsLeftSibling(Item, Commit, CheckParentNode, SkipRootToken);
[stable] default JsonNodeTrx insertSubtreeAsLeftSibling(JsonParser);
[stable] default JsonNodeTrx insertSubtreeAsLeftSibling(JsonParser, Commit);
[stable] default JsonNodeTrx insertSubtreeAsLeftSibling(JsonParser, Commit, CheckParentNode);
[stable] JsonNodeTrx insertSubtreeAsLeftSibling(JsonParser, Commit, CheckParentNode, SkipRootToken);
[stable] default JsonNodeTrx insertSubtreeAsLeftSibling(JsonReader);
[stable] default JsonNodeTrx insertSubtreeAsLeftSibling(JsonReader, Commit);
[stable] default JsonNodeTrx insertSubtreeAsLeftSibling(JsonReader, Commit, CheckParentNode);
[stable] JsonNodeTrx insertSubtreeAsLeftSibling(JsonReader, Commit, CheckParentNode, SkipRootToken);
[stable] default JsonNodeTrx insertSubtreeAsRightSibling(Item);
[stable] default JsonNodeTrx insertSubtreeAsRightSibling(Item, Commit);
[stable] default JsonNodeTrx insertSubtreeAsRightSibling(Item, Commit, CheckParentNode);
[stable] JsonNodeTrx insertSubtreeAsRightSibling(Item, Commit, CheckParentNode, SkipRootToken);
[stable] default JsonNodeTrx insertSubtreeAsRightSibling(JsonParser);
[stable] default JsonNodeTrx insertSubtreeAsRightSibling(JsonParser, Commit);
[stable] default JsonNodeTrx insertSubtreeAsRightSibling(JsonParser, Commit, CheckParentNode);
[stable] JsonNodeTrx insertSubtreeAsRightSibling(JsonParser, Commit, CheckParentNode, SkipRootToken);
[stable] default JsonNodeTrx insertSubtreeAsRightSibling(JsonReader);
[stable] default JsonNodeTrx insertSubtreeAsRightSibling(JsonReader, Commit);
[stable] default JsonNodeTrx insertSubtreeAsRightSibling(JsonReader, Commit, CheckParentNode);
[stable] JsonNodeTrx insertSubtreeAsRightSibling(JsonReader, Commit, CheckParentNode, SkipRootToken);
[stable] JsonNodeTrx moveSubtreeToFirstChild(long);
[stable] JsonNodeTrx moveSubtreeToLeftSibling(long);
[stable] JsonNodeTrx moveSubtreeToRightSibling(long);
[stable] JsonNodeTrx remove();
[stable] JsonNodeTrx replaceObjectRecordValue(ObjectRecordValue<?>);
[stable] JsonNodeTrx setBooleanValue(boolean);
[stable] JsonNodeTrx setNumberValue(Number);
[stable] JsonNodeTrx setObjectKeyName(String);
[stable] JsonNodeTrx setStringValue(String);
```

### io.sirix.api.json.JsonNodeTrx.CheckParentNode

```text
[internal] public enum CheckParentNode
[internal] enum NO
[internal] enum YES
[internal] public static CheckParentNode valueOf(String);
[internal] public static CheckParentNode[] values();
```

### io.sirix.api.json.JsonNodeTrx.Commit

```text
[internal] public enum Commit
[internal] enum IMPLICIT
[internal] enum NO
[internal] public static Commit valueOf(String);
[internal] public static Commit[] values();
```

### io.sirix.api.json.JsonNodeTrx.LdjsonResult

```text
[internal] public record LdjsonResult(long documentCount, long arrayNodeKey)
[internal] public LdjsonResult(long, long);
[internal] public long arrayNodeKey();
[internal] public long documentCount();
[internal] public final boolean equals(Object);
[internal] public final int hashCode();
[internal] public final String toString();
```

### io.sirix.api.json.JsonNodeTrx.SkipRootToken

```text
[internal] public enum SkipRootToken
[internal] enum NO
[internal] enum YES
[internal] public static SkipRootToken valueOf(String);
[internal] public static SkipRootToken[] values();
```

### io.sirix.api.json.JsonResourceSession

```text
import io.sirix.api.ResourceSession;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeTrx;
[stable] public interface JsonResourceSession extends ResourceSession<JsonNodeReadOnlyTrx, JsonNodeTrx>
```

### io.sirix.api.visitor.JsonNodeVisitor

```text
import io.sirix.api.visitor.NodeVisitor;
import io.sirix.api.visitor.VisitResult;
import io.sirix.node.immutable.json.ImmutableArrayNode;
import io.sirix.node.immutable.json.ImmutableBooleanNode;
import io.sirix.node.immutable.json.ImmutableJsonDocumentRootNode;
import io.sirix.node.immutable.json.ImmutableNullNode;
import io.sirix.node.immutable.json.ImmutableNumberNode;
import io.sirix.node.immutable.json.ImmutableObjectNode;
import io.sirix.node.immutable.json.ImmutableStringNode;
import io.sirix.node.json.ObjectNamedArrayNode;
import io.sirix.node.json.ObjectNamedBooleanNode;
import io.sirix.node.json.ObjectNamedNullNode;
import io.sirix.node.json.ObjectNamedNumberNode;
import io.sirix.node.json.ObjectNamedObjectNode;
import io.sirix.node.json.ObjectNamedStringNode;
[expert] public interface JsonNodeVisitor extends NodeVisitor
[expert] default VisitResult visit(ImmutableArrayNode);
[expert] default VisitResult visit(ImmutableBooleanNode);
[expert] default VisitResult visit(ImmutableJsonDocumentRootNode);
[expert] default VisitResult visit(ImmutableNullNode);
[expert] default VisitResult visit(ImmutableNumberNode);
[expert] default VisitResult visit(ImmutableObjectNode);
[expert] default VisitResult visit(ImmutableStringNode);
[expert] default VisitResult visit(ObjectNamedArrayNode);
[expert] default VisitResult visit(ObjectNamedBooleanNode);
[expert] default VisitResult visit(ObjectNamedNullNode);
[expert] default VisitResult visit(ObjectNamedNumberNode);
[expert] default VisitResult visit(ObjectNamedObjectNode);
[expert] default VisitResult visit(ObjectNamedStringNode);
```

### io.sirix.api.visitor.NodeVisitor

```text
[expert] public interface NodeVisitor
```

### io.sirix.api.visitor.VisitResult

```text
[expert] public interface VisitResult
```

### io.sirix.api.visitor.VisitResultType

```text
import io.sirix.api.visitor.VisitResult;
[expert] public enum VisitResultType implements VisitResult
[expert] enum CONTINUE
[expert] enum SKIPSIBLINGS
[expert] enum SKIPSUBTREE
[expert] enum TERMINATE
[expert] public static VisitResultType valueOf(String);
[expert] public static VisitResultType[] values();
```

### io.sirix.api.visitor.XmlNodeVisitor

```text
import io.sirix.api.visitor.NodeVisitor;
import io.sirix.api.visitor.VisitResult;
import io.sirix.node.immutable.xml.ImmutableAttributeNode;
import io.sirix.node.immutable.xml.ImmutableComment;
import io.sirix.node.immutable.xml.ImmutableElement;
import io.sirix.node.immutable.xml.ImmutableNamespace;
import io.sirix.node.immutable.xml.ImmutablePI;
import io.sirix.node.immutable.xml.ImmutableText;
import io.sirix.node.immutable.xml.ImmutableXmlDocumentRootNode;
[expert] public interface XmlNodeVisitor extends NodeVisitor
[expert] default VisitResult visit(ImmutableAttributeNode);
[expert] default VisitResult visit(ImmutableComment);
[expert] default VisitResult visit(ImmutableElement);
[expert] default VisitResult visit(ImmutableNamespace);
[expert] default VisitResult visit(ImmutablePI);
[expert] default VisitResult visit(ImmutableText);
[expert] default VisitResult visit(ImmutableXmlDocumentRootNode);
```

### io.sirix.api.xml.XmlNodeReadOnlyTrx

```text
import io.brackit.query.atomic.QNm;
import io.sirix.api.ItemList;
import io.sirix.api.NodeCursor;
import io.sirix.api.NodeReadOnlyTrx;
import io.sirix.api.StorageEngineReader;
import io.sirix.api.visitor.VisitResult;
import io.sirix.api.visitor.XmlNodeVisitor;
import io.sirix.api.xml.XmlResourceSession;
import io.sirix.node.NodeKind;
import io.sirix.node.SirixDeweyID;
import io.sirix.node.interfaces.immutable.ImmutableNameNode;
import io.sirix.node.interfaces.immutable.ImmutableValueNode;
import io.sirix.node.interfaces.immutable.ImmutableXmlNode;
import io.sirix.service.xml.xpath.AtomicValue;
import java.util.List;
[stable] public interface XmlNodeReadOnlyTrx extends NodeCursor, NodeReadOnlyTrx
[stable] VisitResult acceptVisitor(XmlNodeVisitor);
[stable] int getAttributeCount();
[stable] long getAttributeKey(int);
[stable] List<Long> getAttributeKeys();
[stable] long getChildCount();
[stable] long getDescendantCount();
[internal] SirixDeweyID getDeweyID();
[internal] SirixDeweyID getFirstChildDeweyID();
[stable] long getHash();
[internal] ItemList<AtomicValue> getItemList();
[internal] SirixDeweyID getLeftSiblingDeweyID();
[internal] int getLocalNameKey();
[stable] QNm getName();
[internal] long getNameCount(String, NodeKind);
[internal] ImmutableNameNode getNameNode();
[stable] int getNamespaceCount();
[stable] List<Long> getNamespaceKeys();
[stable] String getNamespaceURI();
[internal] ImmutableXmlNode getNode();
[internal] SirixDeweyID getParentDeweyID();
[internal] NodeKind getPathKind();
[internal] long getPathNodeKey();
[internal] int getPrefixKey();
[stable] byte[] getRawValue();
[stable] XmlResourceSession getResourceSession();
[internal] SirixDeweyID getRightSiblingDeweyID();
[internal] StorageEngineReader getStorageEngineReader();
[stable] String getType();
[internal] int getTypeKey();
[internal] int getURIKey();
[stable] String getValue();
[internal] ImmutableValueNode getValueNode();
[stable] boolean hasAttributes();
[stable] boolean hasChildren();
[stable] boolean hasNamespaces();
[stable] boolean isAttribute();
[stable] boolean isClosed();
[stable] boolean isComment();
[stable] boolean isDocumentRoot();
[stable] boolean isElement();
[stable] boolean isNameNode();
[stable] boolean isNamespace();
[stable] boolean isPI();
[stable] boolean isStructuralNode();
[stable] boolean isText();
[stable] boolean isValueNode();
[stable] boolean moveTo(long);
[stable] boolean moveToAttribute(int);
[stable] boolean moveToAttributeByName(QNm);
[stable] boolean moveToDocumentRoot();
[stable] boolean moveToFirstChild();
[stable] boolean moveToLastChild();
[stable] boolean moveToLeftSibling();
[stable] boolean moveToNamespace(int);
[stable] boolean moveToNext();
[stable] boolean moveToNextFollowing();
[stable] boolean moveToParent();
[stable] boolean moveToPrevious();
[stable] boolean moveToRightSibling();
[internal] byte[] rawNameForKey(int);
```

### io.sirix.api.xml.XmlNodeTrx

```text
import io.brackit.query.atomic.QNm;
import io.sirix.api.Movement;
import io.sirix.api.NodeTrx;
import io.sirix.api.PostCommitHook;
import io.sirix.api.PreCommitHook;
import io.sirix.api.xml.XmlNodeReadOnlyTrx;
import java.time.Instant;
import javax.xml.stream.XMLEventReader;
import org.jspecify.annotations.Nullable;
[stable] public interface XmlNodeTrx extends XmlNodeReadOnlyTrx, NodeTrx
[expert] XmlNodeTrx addPostCommitHook(PostCommitHook);
[expert] XmlNodeTrx addPreCommitHook(PreCommitHook);
[internal] void beginAtomicOperation();
[stable] void close();
[stable] default XmlNodeTrx commit();
[stable] default XmlNodeTrx commit(@Nullable String);
[stable] XmlNodeTrx commit(@Nullable String, @Nullable Instant);
[stable] XmlNodeTrx copySubtreeAsFirstChild(XmlNodeReadOnlyTrx);
[stable] XmlNodeTrx copySubtreeAsLeftSibling(XmlNodeReadOnlyTrx);
[stable] XmlNodeTrx copySubtreeAsRightSibling(XmlNodeReadOnlyTrx);
[internal] void endAtomicOperation();
[stable] XmlNodeTrx insertAttribute(QNm, String);
[stable] XmlNodeTrx insertAttribute(QNm, String, Movement);
[stable] XmlNodeTrx insertCommentAsFirstChild(String);
[stable] XmlNodeTrx insertCommentAsLeftSibling(String);
[stable] XmlNodeTrx insertCommentAsRightSibling(String);
[stable] XmlNodeTrx insertElementAsFirstChild(QNm);
[stable] XmlNodeTrx insertElementAsLeftSibling(QNm);
[stable] XmlNodeTrx insertElementAsRightSibling(QNm);
[stable] XmlNodeTrx insertNamespace(QNm);
[stable] XmlNodeTrx insertNamespace(QNm, Movement);
[stable] XmlNodeTrx insertPIAsFirstChild(String, String);
[stable] XmlNodeTrx insertPIAsLeftSibling(String, String);
[stable] XmlNodeTrx insertPIAsRightSibling(String, String);
[stable] XmlNodeTrx insertSubtreeAsFirstChild(XMLEventReader);
[stable] XmlNodeTrx insertSubtreeAsFirstChild(XMLEventReader, Commit);
[stable] XmlNodeTrx insertSubtreeAsLeftSibling(XMLEventReader);
[stable] XmlNodeTrx insertSubtreeAsLeftSibling(XMLEventReader, Commit);
[stable] XmlNodeTrx insertSubtreeAsRightSibling(XMLEventReader);
[stable] XmlNodeTrx insertSubtreeAsRightSibling(XMLEventReader, Commit);
[stable] XmlNodeTrx insertTextAsFirstChild(String);
[stable] XmlNodeTrx insertTextAsLeftSibling(String);
[stable] XmlNodeTrx insertTextAsRightSibling(String);
[stable] XmlNodeTrx moveSubtreeToFirstChild(long);
[stable] XmlNodeTrx moveSubtreeToLeftSibling(long);
[stable] XmlNodeTrx moveSubtreeToRightSibling(long);
[stable] XmlNodeTrx remove();
[stable] XmlNodeTrx replaceNode(XMLEventReader);
[stable] XmlNodeTrx replaceNode(XmlNodeReadOnlyTrx);
[stable] XmlNodeTrx revertTo(int);
[stable] XmlNodeTrx rollback();
[stable] XmlNodeTrx setName(QNm);
[stable] XmlNodeTrx setValue(String);
[stable] XmlNodeTrx truncateTo(int);
```

### io.sirix.api.xml.XmlNodeTrx.Commit

```text
[internal] public enum Commit
[internal] enum Implicit
[internal] enum No
[internal] public static Commit valueOf(String);
[internal] public static Commit[] values();
```

### io.sirix.api.xml.XmlResourceSession

```text
import io.sirix.api.ResourceSession;
import io.sirix.api.xml.XmlNodeReadOnlyTrx;
import io.sirix.api.xml.XmlNodeTrx;
[stable] public interface XmlResourceSession extends ResourceSession<XmlNodeReadOnlyTrx, XmlNodeTrx>
```

### io.sirix.backup.BackupManager

```text
import java.nio.file.Path;
[expert] public final class BackupManager
[expert] public static BackupSummary backupDatabase(Path, Path);
[expert] public static BackupSummary restoreDatabase(Path, Path);
```

### io.sirix.backup.BackupManager.BackupSummary

```text
import java.nio.file.Path;
import java.util.List;
[expert] public record BackupSummary(Path sourceDir, Path targetDir, List<ResourceSummary> resources, List<ResourceSummary> derivedResources, long totalBytesCopied, List<String> notBackedUp)
[expert] public BackupSummary(Path, Path, List<ResourceSummary>, List<ResourceSummary>, long, List<String>);
[expert] public BackupSummary(Path, Path, List<ResourceSummary>, long);
[expert] public List<ResourceSummary> derivedResources();
[expert] public int derivedResourcesCopied();
[expert] public final boolean equals(Object);
[expert] public final int hashCode();
[expert] public List<String> notBackedUp();
[expert] public List<ResourceSummary> resources();
[expert] public int resourcesCopied();
[expert] public Path sourceDir();
[expert] public Path targetDir();
[expert] public final String toString();
[expert] public long totalBytesCopied();
```

### io.sirix.backup.BackupManager.ResourceSummary

```text
[expert] public record ResourceSummary(String resourceName, int mostRecentRevision, long bytesCopied)
[expert] public ResourceSummary(String, int, long);
[expert] public long bytesCopied();
[expert] public final boolean equals(Object);
[expert] public final int hashCode();
[expert] public int mostRecentRevision();
[expert] public String resourceName();
[expert] public final String toString();
```

### io.sirix.diff.DiffDepth

```text
import java.io.Serializable;
[stable] public final class DiffDepth implements Serializable
[stable] public DiffDepth(int, int);
[stable] public int getNewDepth();
[stable] public int getOldDepth();
```

### io.sirix.diff.DiffFactory

```text
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.xml.XmlNodeReadOnlyTrx;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.api.xml.XmlResourceSession;
import io.sirix.diff.DiffObserver;
import java.util.Set;
[stable] public final class DiffFactory
[stable] public static Builder<XmlNodeReadOnlyTrx, XmlNodeTrx> builder(XmlResourceSession, int, int, DiffOptimized, Set<DiffObserver>);
[stable] public static void invokeFullXmlDiff(Builder<XmlNodeReadOnlyTrx, XmlNodeTrx>);
[stable] public static void invokeJsonDiff(Builder<JsonNodeReadOnlyTrx, JsonNodeTrx>);
[stable] public static void invokeStructuralXmlDiff(Builder<XmlNodeReadOnlyTrx, XmlNodeTrx>);
```

### io.sirix.diff.DiffFactory.Builder

```text
import io.sirix.access.trx.node.HashType;
import io.sirix.api.NodeCursor;
import io.sirix.api.NodeReadOnlyTrx;
import io.sirix.api.NodeTrx;
import io.sirix.api.ResourceSession;
import io.sirix.diff.DiffObserver;
import io.sirix.service.json.serialize.DiffReadWork;
import java.util.Set;
[stable] public static final class Builder<R extends NodeReadOnlyTrx & NodeCursor, W extends NodeTrx & NodeCursor>
[stable] public Builder(ResourceSession<R, W>, int, int, DiffOptimized, Set<DiffObserver>);
[internal] public Builder<R, W> diffAlgorithm(DiffAlgorithm);
[stable] public Builder<R, W> hashKind(HashType);
[internal] public Builder<R, W> isGUI(boolean);
[stable] public Builder<R, W> newDepth(int);
[stable] public Builder<R, W> newStartKey(long);
[stable] public Builder<R, W> oldDepth(int);
[stable] public Builder<R, W> oldMaxDepth(long);
[stable] public Builder<R, W> oldStartKey(long);
[internal] public Builder<R, W> requestWork(DiffReadWork);
[stable] public Builder<R, W> skipSubtrees(boolean);
```

### io.sirix.diff.DiffFactory.DiffOptimized

```text
[stable] public enum DiffOptimized
[stable] enum HASHED
[stable] enum NO
[stable] public static DiffOptimized valueOf(String);
[stable] public static DiffOptimized[] values();
```

### io.sirix.diff.DiffFactory.DiffType

```text
[stable] public enum DiffType
[stable] enum DELETED
[stable] enum INSERTED
[stable] enum MOVEDFROM
[stable] enum MOVEDTO
[stable] enum REPLACED
[stable] enum REPLACEDNEW
[stable] enum REPLACEDOLD
[stable] enum SAME
[stable] enum SAMEHASH
[stable] enum UPDATED
[stable] public static DiffType valueOf(String);
[stable] public static DiffType[] values();
```

### io.sirix.diff.DiffObserver

```text
import io.sirix.diff.DiffDepth;
import io.sirix.diff.DiffFactory;
[stable] public interface DiffObserver
[stable] void diffDone();
[stable] void diffListener(DiffFactory.DiffType, long, long, DiffDepth);
```

### io.sirix.exception.CommitOutcomeUnknownException

```text
import io.sirix.exception.SirixRuntimeException;
import java.time.Instant;
import org.jspecify.annotations.Nullable;
[stable] public final class CommitOutcomeUnknownException extends SirixRuntimeException
[stable] public CommitOutcomeUnknownException(String, String, int, Instant, boolean, Throwable);
[stable] public static @Nullable CommitOutcomeUnknownException findIn(@Nullable Throwable);
[stable] public Instant getCommitTimestamp();
[stable] public String getDatabaseName();
[stable] public String getResourceName();
[stable] public int getRevision();
[stable] public boolean isRefusal();
```

### io.sirix.exception.SirixException

```text
[stable] public class SirixException extends RuntimeException
[stable] public SirixException(String);
[stable] public SirixException(String, Object...);
[stable] public SirixException(String, Throwable);
[stable] public SirixException(String...);
[stable] public SirixException(Throwable);
[stable] public SirixException(Throwable, String, Object[]);
[stable] public static StringBuilder concat(String...);
```

### io.sirix.exception.SirixIOException

```text
import io.sirix.exception.SirixRuntimeException;
[stable] public final class SirixIOException extends SirixRuntimeException
[stable] public SirixIOException(String);
[stable] public SirixIOException(String, Throwable);
[stable] public SirixIOException(Throwable);
```

### io.sirix.exception.SirixPreconditionFailedException

```text
import io.sirix.api.WritePrecondition;
import io.sirix.exception.SirixRuntimeException;
[stable] public final class SirixPreconditionFailedException extends SirixRuntimeException
[stable] public SirixPreconditionFailedException(WritePrecondition, Failure, long, int);
[stable] public long getCurrentIncarnationId();
[stable] public Failure getFailure();
[stable] public int getHeadRevision();
[stable] public WritePrecondition getPrecondition();
[stable] public WritePrecondition.TargetKind getTargetKind();
[stable] public long getTokenIncarnationId();
[stable] public int getTokenRevision();
```

### io.sirix.exception.SirixPreconditionFailedException.Failure

```text
[stable] public enum Failure
[stable] enum INCARNATION_MISMATCH
[stable] enum REVISION_AFTER_HEAD
[stable] enum REVISION_BEFORE_LAST_REVERT
[stable] enum TARGET_ABSENT
[stable] enum TARGET_CHANGED
[stable] public String description();
[stable] public static Failure valueOf(String);
[stable] public static Failure[] values();
```

### io.sirix.exception.SirixRevisionInUseException

```text
import io.sirix.exception.SirixRuntimeException;
import java.util.List;
[stable] public final class SirixRevisionInUseException extends SirixRuntimeException
[stable] public SirixRevisionInUseException(int, List<OpenReader>);
[stable] public List<OpenReader> getReaders();
[stable] public int getTargetRevision();
```

### io.sirix.exception.SirixRevisionInUseException.OpenReader

```text
import java.io.Serializable;
[stable] public record OpenReader(ReaderKind kind, int id, int revision) implements Serializable
[stable] public OpenReader(ReaderKind, int, int);
[stable] public final boolean equals(Object);
[stable] public final int hashCode();
[stable] public int id();
[stable] public ReaderKind kind();
[stable] public int revision();
[stable] public final String toString();
```

### io.sirix.exception.SirixRevisionInUseException.ReaderKind

```text
[stable] public enum ReaderKind
[stable] enum NODE_READ_TRANSACTION
[stable] enum STORAGE_ENGINE_READER
[stable] public static ReaderKind valueOf(String);
[stable] public static ReaderKind[] values();
```

### io.sirix.exception.SirixRevisionPrunedException

```text
import io.sirix.exception.SirixRuntimeException;
import java.time.Instant;
[stable] public final class SirixRevisionPrunedException extends SirixRuntimeException
[stable] public SirixRevisionPrunedException(int, Instant);
[stable] public int getRevision();
[stable] public Instant getTimestamp();
```

### io.sirix.exception.SirixRuntimeException

```text
[stable] public class SirixRuntimeException extends RuntimeException
[stable] public SirixRuntimeException(String);
[stable] public SirixRuntimeException(String, Object...);
[stable] public SirixRuntimeException(String, Throwable);
[stable] public SirixRuntimeException(String...);
[stable] public SirixRuntimeException(Throwable);
[stable] public SirixRuntimeException(Throwable, String, Object[]);
[internal] public static StringBuilder concat(String...);
```

### io.sirix.exception.SirixUsageException

```text
import io.sirix.exception.SirixRuntimeException;
[stable] public class SirixUsageException extends SirixRuntimeException
[stable] public SirixUsageException(String...);
```

### io.sirix.exception.UnsupportedStoreFeatureException

```text
[stable] public class UnsupportedStoreFeatureException extends UnsupportedOperationException
[stable] public UnsupportedStoreFeatureException(String);
```

### io.sirix.index.ProjectionSortedSpec

```text
import io.brackit.query.atomic.QNm;
import io.brackit.query.jdm.Type;
import io.brackit.query.util.path.Path;
import java.util.List;
[stable] public record ProjectionSortedSpec(List<Integer> keyColumns)
[stable] public ProjectionSortedSpec(List<Integer>);
[stable] public final boolean equals(Object);
[stable] public final int hashCode();
[stable] public List<Integer> keyColumns();
[stable] public final String toString();
[stable] public void validate(List<Path<QNm>>, List<Type>);
```

### io.sirix.io.HashAlgorithm

```text
import java.lang.foreign.MemorySegment;
import java.nio.ByteBuffer;
import org.jspecify.annotations.Nullable;
[stable] public enum HashAlgorithm
[stable] enum XXH3
[internal] public static long bytesToLong(byte[]);
[internal] public byte[] computeHash(MemorySegment);
[internal] public byte[] computeHash(byte[]);
[internal] public byte[] computeHash(byte[], int, int);
[internal] public abstract long computeHashLong(ByteBuffer);
[internal] public abstract long computeHashLong(MemorySegment);
[internal] public abstract long computeHashLong(byte[]);
[internal] public abstract long computeHashLong(byte[], int, int);
[internal] public static @Nullable HashAlgorithm fromHashLength(int);
[internal] public int getHashLength();
[internal] public static byte[] longToBytes(long);
[stable] public static HashAlgorithm valueOf(String);
[stable] public static HashAlgorithm[] values();
[internal] public boolean verify(MemorySegment, byte[]);
[internal] public boolean verify(byte[], byte[]);
[internal] public abstract boolean verifyLong(MemorySegment, long);
[internal] public abstract boolean verifyLong(byte[], long);
```

### io.sirix.io.StorageType

```text
import com.github.benmanes.caffeine.cache.AsyncCache;
import io.sirix.access.ResourceConfiguration;
import io.sirix.io.IOStorage;
import io.sirix.io.ResourceFormatCompatibility;
import io.sirix.io.RevisionFileData;
import io.sirix.io.RevisionIndexHolder;
import java.nio.file.Path;
import java.util.concurrent.ConcurrentMap;
import org.jspecify.annotations.Nullable;
[stable] public enum StorageType
[stable] enum FILE
[stable] enum FILE_CHANNEL
[stable] enum IN_MEMORY
[stable] enum IO_URING
[stable] enum MEMORY_MAPPED
[stable] enum S3
[internal] public static final ConcurrentMap<Path, AsyncCache<Integer, RevisionFileData>> CACHE_REPOSITORY;
[internal] public static final long DEFAULT_REVISION_FILE_DATA_CACHE_MAX_SIZE = 1000000L;
[internal] public static final String REVISION_FILE_DATA_CACHE_SIZE_PROPERTY = "sirix.revision.file.data.cache.size";
[internal] public static final ConcurrentMap<Path, RevisionIndexHolder> REVISION_INDEX_REPOSITORY;
[internal] public static void clearRevisionMetadataCaches();
[internal] public static StorageType fromString(String);
[internal] public abstract IOStorage getInstance(ResourceConfiguration);
[internal] public IOStorage getInstance(ResourceConfiguration, @Nullable ResourceFormatCompatibility.Proof);
[internal] public static RevisionIndexHolder getRevisionIndexHolder(ResourceConfiguration);
[internal] public static IOStorage getStorage(ResourceConfiguration);
[internal] public static IOStorage getStorage(ResourceConfiguration, @Nullable ResourceFormatCompatibility.Proof);
[internal] public static boolean isExternalProvider(String);
[stable] public static StorageType valueOf(String);
[stable] public static StorageType[] values();
```

### io.sirix.node.NodeKind

```text
import io.brackit.query.atomic.QNm;
import io.sirix.access.ResourceConfiguration;
import io.sirix.node.BytesIn;
import io.sirix.node.BytesOut;
import io.sirix.node.interfaces.DataRecord;
import io.sirix.node.interfaces.DeweyIdSerializer;
[stable] public enum NodeKind implements DeweyIdSerializer
[stable] enum ARRAY
[internal] enum ATOMIC
[stable] enum ATTRIBUTE
[stable] enum BOOLEAN_VALUE
[stable] enum COMMENT
[internal] enum DELETE
[internal] enum DEWEYIDMAPPING
[internal] enum DEWEY_ID_NODE
[internal] enum DUMB
[stable] enum ELEMENT
[internal] enum FSST_SYMBOL_TABLE
[internal] enum HASH_ENTRY
[internal] enum HASH_NAME_COUNT_TO_NAME_ENTRY
[stable] enum JSON_DOCUMENT
[stable] enum NAMESPACE
[internal] enum NULL
[stable] enum NULL_VALUE
[stable] enum NUMBER_VALUE
[stable] enum OBJECT
[stable] enum OBJECT_NAMED_ARRAY
[stable] enum OBJECT_NAMED_BOOLEAN
[stable] enum OBJECT_NAMED_NULL
[stable] enum OBJECT_NAMED_NUMBER
[stable] enum OBJECT_NAMED_OBJECT
[stable] enum OBJECT_NAMED_STRING
[internal] enum PATH
[stable] enum PROCESSING_INSTRUCTION
[internal] enum PROJECTION_INDEX_LEAF
[internal] enum REVISION_REFERENCES_NODE
[internal] enum SEGMENT_DICTIONARY_DIRECTORY
[stable] enum STRING_VALUE
[stable] enum TEXT
[internal] enum UNKNOWN
[internal] enum VALUE_DICTIONARY_BLOCK_INDEX
[internal] enum VALUE_DICTIONARY_COLLISION
[internal] enum VALUE_DICTIONARY_DIRECTORY
[internal] enum VALUE_DICTIONARY_ENTRY
[internal] enum VALUE_DICTIONARY_HASH_BUCKET
[internal] enum VALUE_DICTIONARY_HEADER
[internal] enum VALUE_DICTIONARY_RADIX
[internal] enum VALUE_DICTIONARY_RANK_TABLE
[internal] enum VALUE_DICTIONARY_SEGMENT
[internal] enum VALUE_DICTIONARY_VALUE_BLOCK
[internal] enum VALUE_DICTIONARY_VALUE_BUCKET
[internal] enum VECTOR_INDEX_METADATA
[internal] enum VECTOR_NODE
[internal] enum WHITESPACE
[stable] enum XML_DOCUMENT
[internal] public static final QNm EMPTY_QNM;
[internal] DataRecord deserialize(BytesIn<?>, long, byte[], ResourceConfiguration); // from io.sirix.node.interfaces.RecordSerializer
[internal] public byte[] deserializeDeweyID(BytesIn<?>, byte[], ResourceConfiguration);
[internal] public static Number deserializeNumber(BytesIn<?>);
[internal] public byte getId();
[internal] public static NodeKind getKind(byte);
[internal] public boolean isFusedAnyNamed();
[internal] public boolean isFusedObjectNamed();
[internal] public boolean isFusedStructural();
[internal] public boolean playsObjectKeyRole();
[internal] void serialize(BytesOut<?>, DataRecord, ResourceConfiguration); // from io.sirix.node.interfaces.RecordSerializer
[internal] public void serializeDeweyID(BytesOut<?>, byte[], byte[], ResourceConfiguration);
[internal] public static void serializeNumber(Number, BytesOut<?>);
[stable] public static NodeKind valueOf(String);
[stable] public static NodeKind[] values();
```

### io.sirix.node.NodeKind.DumbNode

```text
import io.sirix.node.SirixDeweyID;
import io.sirix.node.interfaces.DataRecord;
[internal] public record DumbNode(long nodeKey) implements DataRecord
[internal] public DumbNode(long);
[internal] public final boolean equals(Object);
[internal] public SirixDeweyID getDeweyID();
[internal] public byte[] getDeweyIDAsBytes();
[internal] public NodeKind getKind();
[internal] public int getLastModifiedRevisionNumber();
[internal] public long getNodeKey();
[internal] public int getPreviousRevisionNumber();
[internal] public final int hashCode();
[internal] public long nodeKey();
[internal] public final String toString();
```

### io.sirix.node.SirixDeweyID

```text
import io.sirix.node.interfaces.SimpleDeweyID;
import org.jspecify.annotations.Nullable;
[expert] public final class SirixDeweyID implements Comparable<SirixDeweyID>, SimpleDeweyID
[internal] public SirixDeweyID(SirixDeweyID, int);
[internal] public SirixDeweyID(String);
[internal] public SirixDeweyID(byte[]);
[internal] public SirixDeweyID(byte[], int, int);
[internal] public SirixDeweyID(int, int[]);
[internal] public SirixDeweyID(int, int[], int);
[internal] public SirixDeweyID(int[]);
[internal] public SirixDeweyID(int[], int);
[internal] public static final int DEFAULT_SIBLING_DISTANCE = 16;
[internal] public int calcLCALevel(SirixDeweyID);
[internal] public static int compare(byte[], byte[]);
[internal] public static int compareAsPrefix(byte[], byte[]);
[internal] public int compareParentTo(SirixDeweyID);
[internal] public int compareReduced(SirixDeweyID);
[expert] public int compareTo(SirixDeweyID);
[internal] public static int decodeDivisions(byte[], int, int, int[]);
[expert] public boolean equals(@Nullable Object);
[expert] public boolean equals(SirixDeweyID);
[internal] public @Nullable SirixDeweyID getAncestor(int);
[internal] public @Nullable SirixDeweyID getAncestor(int, SirixDeweyID);
[internal] public SirixDeweyID @Nullable [] getAncestors();
[internal] public SirixDeweyID @Nullable [] getAncestors(SirixDeweyID);
[internal] public SirixDeweyID getAttributeRootID();
[internal] public static int getDistanceToSibling();
[internal] public static String getDivisionLengths();
[internal] public int getDivisionValue(int);
[internal] public int[] getDivisionValues();
[internal] public SirixDeweyID getLCA(SirixDeweyID);
[expert] public int getLevel();
[internal] public SirixDeweyID getNewAttributeID();
[internal] public SirixDeweyID getNewChildID();
[internal] public SirixDeweyID getNewChildID(int);
[internal] public SirixDeweyID getNewNamespaceID();
[internal] public SirixDeweyID getNewRecordID();
[internal] public int getNumberOfDivisions();
[expert] public @Nullable SirixDeweyID getParent();
[internal] public static String getPrefixes();
[internal] public SirixDeweyID getRecordValueRootID();
[expert] public int hashCode();
[expert] public boolean isAncestorOf(SirixDeweyID);
[internal] public boolean isAncestorOrSelfOf(SirixDeweyID);
[internal] public boolean isAttribute();
[internal] public boolean isAttributeOf(SirixDeweyID);
[internal] public boolean isAttributeRoot();
[expert] public boolean isChildOf(SirixDeweyID);
[expert] public boolean isDescendantOf(SirixDeweyID);
[internal] public boolean isDescendantOrSelfOf(SirixDeweyID);
[internal] public boolean isDocument();
[internal] public boolean isFollowingOf(SirixDeweyID);
[internal] public boolean isFollowingSiblingOf(SirixDeweyID);
[internal] public boolean isLCA(SirixDeweyID);
[expert] public boolean isParentOf(SirixDeweyID);
[internal] public boolean isPrecedingOf(SirixDeweyID);
[internal] public boolean isPrecedingSiblingOf(SirixDeweyID);
[internal] public boolean isPrefixOf(SirixDeweyID);
[internal] public boolean isPrefixOrGreater(SirixDeweyID);
[internal] public boolean isPrefixOrGreater(int, SirixDeweyID);
[internal] public boolean isRecordValue();
[internal] public boolean isRoot();
[internal] public boolean isSelfOf(SirixDeweyID);
[expert] public boolean isSiblingOf(SirixDeweyID);
[internal] public StringBuilder list();
[internal] public static SirixDeweyID newBetween(@Nullable SirixDeweyID, @Nullable SirixDeweyID);
[internal] public static SirixDeweyID newRootID();
[internal] public static void resetDistanceToSibling();
[internal] public static void setDistanceToSibling(int);
[internal] public byte[] toAttributeRootBytes();
[internal] public byte[] toBytes();
[expert] public String toString();
```

### io.sirix.node.interfaces.DeweyIdSerializer

```text
import io.sirix.access.ResourceConfiguration;
import io.sirix.node.BytesIn;
import io.sirix.node.BytesOut;
import io.sirix.node.interfaces.RecordSerializer;
[internal] public interface DeweyIdSerializer extends RecordSerializer
[internal] byte[] deserializeDeweyID(BytesIn<?>, byte[], ResourceConfiguration);
[internal] void serializeDeweyID(BytesOut<?>, byte[], byte[], ResourceConfiguration);
```

### io.sirix.query.ImplicitRevisionResolver

```text
import io.brackit.query.QueryContext;
import io.brackit.query.jdm.Item;
import io.sirix.api.ResourceSession;
[internal] @FunctionalInterface public interface ImplicitRevisionResolver
[internal] static final ImplicitRevisionResolver MOST_RECENT;
[internal] static int forItem(QueryContext, Item);
[internal] int revision(ResourceSession<?, ?>);
```

### io.sirix.query.SirixCompileChain

```text
import io.brackit.query.QueryException;
import io.brackit.query.atomic.QNm;
import io.brackit.query.atomic.Str;
import io.brackit.query.compiler.AST;
import io.brackit.query.compiler.CompileChain;
import io.brackit.query.compiler.optimizer.Optimizer;
import io.brackit.query.compiler.translator.Translator;
import io.brackit.query.module.Module;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.query.compiler.optimizer.mesh.Mesh;
import io.sirix.query.json.JsonDBStore;
import io.sirix.query.node.XmlDBStore;
import java.util.Map;
[stable] public final class SirixCompileChain extends CompileChain implements AutoCloseable
[internal] public SirixCompileChain(XmlDBStore, JsonDBStore);
[internal] public SirixCompileChain(XmlDBStore, JsonDBStore, boolean, boolean);
[internal] public SirixCompileChain(XmlDBStore, JsonDBStore, boolean, boolean, JsonResourceSession);
[internal] public SirixCompileChain(XmlDBStore, JsonDBStore, boolean, boolean, JsonResourceSession, int);
[internal] public static final boolean OPTIMIZE;
[stable] public void close();
[internal] public void collectPendingHistograms();
[stable] public Module compile(String) throws QueryException;
[stable] public static SirixCompileChain create();
[internal] public static SirixCompileChain createParallel(XmlDBStore, JsonDBStore);
[internal] public static SirixCompileChain createParallel(XmlDBStore, JsonDBStore, boolean);
[internal] public static SirixCompileChain createParallelWithMorsel(XmlDBStore, JsonDBStore);
[stable] public static SirixCompileChain createWithJsonStore(JsonDBStore);
[stable] public static SirixCompileChain createWithJsonStore(JsonDBStore, JsonResourceSession);
[internal] public static SirixCompileChain createWithJsonStoreWithoutAutoWiring(JsonDBStore);
[internal] public static SirixCompileChain createWithMorsel(XmlDBStore, JsonDBStore);
[stable] public static SirixCompileChain createWithNodeAndJsonStore(XmlDBStore, JsonDBStore);
[stable] public static SirixCompileChain createWithNodeAndJsonStore(XmlDBStore, JsonDBStore, JsonResourceSession, int);
[stable] public static SirixCompileChain createWithNodeStore(XmlDBStore);
[internal] public Mesh getMesh();
[internal] protected Optimizer getOptimizer(Map<QNm, Str>);
[internal] protected Translator getTranslator(Map<QNm, Str>);
[internal] protected AST parse(String) throws QueryException;
```

### io.sirix.query.SirixQueryContext

```text
import io.brackit.query.QueryContext;
import io.brackit.query.QueryException;
import io.brackit.query.atomic.AnyURI;
import io.brackit.query.atomic.DTD;
import io.brackit.query.atomic.Date;
import io.brackit.query.atomic.DateTime;
import io.brackit.query.atomic.QNm;
import io.brackit.query.atomic.Time;
import io.brackit.query.jdm.Item;
import io.brackit.query.jdm.Sequence;
import io.brackit.query.jdm.json.JsonCollection;
import io.brackit.query.jdm.node.Node;
import io.brackit.query.jdm.node.NodeCollection;
import io.brackit.query.jdm.node.NodeFactory;
import io.brackit.query.jdm.type.ItemType;
import io.brackit.query.update.UpdateList;
import io.brackit.query.update.op.UpdateOp;
import io.sirix.api.StorageEngineReader;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.query.DerivedAggregateCatchUp;
import io.sirix.query.json.JsonDBStore;
import io.sirix.query.json.JsonItemPaths;
import io.sirix.query.node.XmlDBStore;
import java.time.Instant;
import org.jspecify.annotations.Nullable;
[stable] public final class SirixQueryContext implements QueryContext, AutoCloseable
[internal] public void addPendingUpdate(UpdateOp);
[stable] public void applyUpdates();
[undecided] public boolean areEvaluationUpdatesDeferred();
[stable] public void bind(QNm, Sequence);
[internal] public @Nullable DerivedAggregateCatchUp borrowDerivedAggregateCatchUp(StorageEngineReader);
[internal] public @Nullable StorageEngineReader borrowDerivedAggregateReader(StorageEngineReader);
[stable] public void close();
[stable] public static SirixQueryContext create();
[stable] public static SirixQueryContext createWithJsonStore(JsonDBStore);
[stable] public static SirixQueryContext createWithJsonStoreAndCommitStrategy(JsonDBStore, CommitStrategy);
[stable] public static SirixQueryContext createWithJsonStoreAndNodeStoreAndCommitStrategy(XmlDBStore, JsonDBStore, CommitStrategy);
[stable] public static SirixQueryContext createWithJsonStoreAndNodeStoreAndCommitStrategy(XmlDBStore, JsonDBStore, CommitStrategy, String, Instant);
[stable] public static SirixQueryContext createWithNodeStore(XmlDBStore);
[stable] public static SirixQueryContext createWithNodeStoreAndCommitStrategy(XmlDBStore, CommitStrategy);
[undecided] public void deferEvaluationUpdates();
[internal] public void forgetDateTime(); // proposed, for the maintainer to confirm
[stable] public AnyURI getBaseUri();
[stable] public String getCommitMessage();
[stable] public Item getContextItem();
[stable] public Date getDate();
[stable] public DateTime getDateTime();
[stable] public Node<?> getDefaultDocument();
[stable] public JsonCollection<?> getDefaultJsonCollection();
[stable] public NodeCollection<?> getDefaultNodeCollection();
[stable] public DTD getImplicitTimezone();
[stable] public ItemType getItemType();
[stable] public JsonDBStore getJsonItemStore();
[internal] public NodeFactory<?> getNodeFactory();
[stable] public XmlDBStore getNodeStore();
[stable] public Time getTime();
[internal] public UpdateList getUpdateList();
[stable] public boolean isBound(QNm);
[undecided] public JsonItemPaths jsonItemPaths();
[stable] public Sequence resolve(QNm) throws QueryException;
[internal] public int resolveRevision(JsonResourceSession, Instant);
[stable] public void setContextItem(Item);
[stable] public void setDefaultDocument(Node<?>);
[stable] public void setDefaultJsonCollection(JsonCollection<?>);
[stable] public void setDefaultNodeCollection(NodeCollection<?>);
[internal] public void setUpdateList(UpdateList);
```

### io.sirix.query.SirixQueryContext.CommitStrategy

```text
[stable] public enum CommitStrategy
[stable] enum AUTO
[stable] enum EXPLICIT
[stable] public static CommitStrategy valueOf(String);
[stable] public static CommitStrategy[] values();
```

### io.sirix.query.StructuredDBItem

```text
import io.brackit.query.jdm.StructuredItem;
import io.sirix.api.NodeCursor;
import io.sirix.api.NodeReadOnlyTrx;
[stable] public interface StructuredDBItem<R extends NodeReadOnlyTrx & NodeCursor> extends StructuredItem
[stable] long getNodeKey();
[stable] R getTrx();
[undecided] default R getTrxUnpositioned();
```

### io.sirix.query.json.BasicJsonDBStore

```text
import com.fasterxml.jackson.core.JsonParser;
import com.google.gson.stream.JsonReader;
import io.brackit.query.atomic.Str;
import io.brackit.query.jdm.Stream;
import io.brackit.query.jdm.json.Object;
import io.sirix.api.Database;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.query.ImplicitRevisionResolver;
import io.sirix.query.json.JsonDBCollection;
import io.sirix.query.json.JsonDBStore;
import io.sirix.query.json.Options;
import io.sirix.query.json.ProjectionSpec;
import java.io.InputStream;
import java.io.Reader;
import java.nio.file.Path;
import java.util.List;
import java.util.Set;
import org.jspecify.annotations.Nullable;
[stable] public final class BasicJsonDBStore implements JsonDBStore
[internal] public JsonDBStore addDatabase(JsonDBCollection, Database<JsonResourceSession>);
[internal] public JsonNodeTrx beginImportTrx(JsonResourceSession); // proposed, for the maintainer to confirm
[stable] public void close();
[stable] public JsonDBCollection create(String);
[stable] public JsonDBCollection create(String, Path);
[stable] public JsonDBCollection create(String, Path, Object);
[stable] public JsonDBCollection create(String, Set<JsonReader>);
[stable] public JsonDBCollection create(String, Set<JsonReader>, Object);
[stable] public JsonDBCollection create(String, String);
[stable] public JsonDBCollection create(String, String, JsonParser);
[stable] public JsonDBCollection create(String, String, JsonParser, ProjectionSpec);
[stable] public JsonDBCollection create(String, String, JsonParser, ProjectionSpec, boolean);
[stable] public JsonDBCollection create(String, String, JsonParser, boolean);
[stable] public JsonDBCollection create(String, String, JsonReader);
[stable] public JsonDBCollection create(String, String, JsonReader, Object);
[stable] public JsonDBCollection create(String, String, JsonReader, ProjectionSpec);
[stable] public JsonDBCollection create(String, String, Object);
[stable] public JsonDBCollection create(String, String, Path);
[stable] public JsonDBCollection create(String, String, Path, Object);
[stable] public JsonDBCollection create(String, String, String);
[stable] public JsonDBCollection create(String, String, String, Object);
[stable] public JsonDBCollection createFromJsonStrings(String, @Nullable Stream<Str>);
[stable] public JsonDBCollection createFromJsonStrings(String, @Nullable Stream<Str>, Object);
[stable] public JsonDBCollection createFromPaths(String, @Nullable Stream<Path>);
[stable] public JsonDBCollection createFromUris(String, List<String>, Object);
[internal] public JsonDBCollection createParallel(String, String, InputStream);
[internal] public JsonDBCollection createParallel(String, String, InputStream, ProjectionSpec);
[internal] public JsonDBCollection createParallel(String, String, Reader);
[internal] public JsonDBCollection createParallel(String, String, Reader, ProjectionSpec);
[internal] public Path databaseDirectory(String);
[stable] public void drop(String);
[stable] public void drop(String, Path);
[internal] public long getCollectionClassificationCount();
[internal] public Path getLocation();
[internal] public boolean hasOnlyStockCollections();
[internal] public ImplicitRevisionResolver implicitRevisions();
[stable] public JsonDBCollection lookup(String);
[stable] public void makeDir(String);
[stable] public static Builder newBuilder();
[internal] public Options options();
[internal] public void registerWriteSession(JsonResourceSession);
[internal] public JsonDBStore removeDatabase(Database<JsonResourceSession>);
[undecided] public void rollbackWriters(Throwable);
```

### io.sirix.query.json.BasicJsonDBStore.Builder

```text
import io.sirix.access.trx.node.HashType;
import io.sirix.io.StorageType;
import io.sirix.query.ImplicitRevisionResolver;
import io.sirix.settings.VersioningType;
import java.nio.file.Path;
[stable] public static class Builder
[stable] public Builder(); // proposed, for the maintainer to confirm
[stable] public BasicJsonDBStore build();
[stable] public Builder buildPathStatistics(boolean);
[stable] public Builder buildPathSummary(boolean);
[stable] public Builder descendantCounts(boolean); // proposed, for the maintainer to confirm
[stable] public Builder hashType(HashType);
[internal] public Builder implicitRevisions(ImplicitRevisionResolver);
[stable] public Builder location(Path);
[stable] public Builder numberOfNodesBeforeAutoCommit(int);
[stable] public Builder storageType(StorageType);
[stable] public Builder storeDeweyIds(boolean);
[stable] public Builder storeNodeHistory(boolean);
[internal] public Builder useAsyncFlushForImports(boolean);
[stable] public Builder versioningType(VersioningType);
```

### io.sirix.query.json.JsonDBCollection

```text
import com.google.gson.stream.JsonReader;
import io.brackit.query.jdm.Sequence;
import io.brackit.query.jdm.json.Object;
import io.brackit.query.jdm.json.TemporalJsonCollection;
import io.sirix.api.Database;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.query.json.JsonDBItem;
import io.sirix.query.json.JsonDBStore;
import java.time.Instant;
import java.util.List;
import org.jspecify.annotations.Nullable;
[stable] public interface JsonDBCollection extends TemporalJsonCollection<JsonDBItem>, AutoCloseable
[stable] JsonDBItem add(String, JsonReader);
[stable] JsonDBItem add(String, JsonReader, Object);
[internal] void addAll(List<JsonReader>, Object);
[internal] void addAllFromUris(List<String>, Object);
[stable] void close();
[internal] Database<JsonResourceSession> getDatabase();
[internal] int getID();
[internal] JsonDBStore getJsonDBStore();
[stable] void importResource(String, @Nullable JsonReader, Object); // proposed, for the maintainer to confirm
[stable] @Nullable Sequence openRevisions(String, Instant, Instant); // proposed, for the maintainer to confirm
[internal] JsonDBCollection setJsonDBStore(JsonDBStore);
```

### io.sirix.query.json.JsonDBItem

```text
import io.brackit.query.jdm.Sequence;
import io.brackit.query.jdm.json.UpdatableJsonItem;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.query.StructuredDBItem;
import io.sirix.query.json.JsonDBCollection;
[stable] public interface JsonDBItem extends UpdatableJsonItem, StructuredDBItem<JsonNodeReadOnlyTrx>
[stable] default void delete();
[stable] JsonDBCollection getCollection();
[stable] long getNodeKey();
[internal] default JsonNodeTrx getOrCreateWriteTrx();
[stable] JsonResourceSession getResourceSession();
[stable] JsonNodeReadOnlyTrx getTrx();
[stable] default void replaceValue(Sequence);
```

### io.sirix.query.json.JsonDBStore

```text
import com.google.gson.stream.JsonReader;
import io.brackit.query.atomic.Str;
import io.brackit.query.jdm.Stream;
import io.brackit.query.jdm.json.JsonStore;
import io.brackit.query.jdm.json.Object;
import io.sirix.api.Database;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.query.ImplicitRevisionResolver;
import io.sirix.query.json.JsonDBCollection;
import io.sirix.query.json.Options;
import java.nio.file.Path;
import java.util.List;
import java.util.Set;
[stable] public interface JsonDBStore extends JsonStore, AutoCloseable
[internal] JsonDBStore addDatabase(JsonDBCollection, Database<JsonResourceSession>);
[internal] JsonNodeTrx beginImportTrx(JsonResourceSession); // proposed, for the maintainer to confirm
[stable] void close();
[stable] JsonDBCollection create(String);
[stable] JsonDBCollection create(String, Path);
[stable] JsonDBCollection create(String, Path, Object);
[stable] JsonDBCollection create(String, Set<JsonReader>);
[stable] JsonDBCollection create(String, Set<JsonReader>, Object);
[stable] JsonDBCollection create(String, String);
[stable] JsonDBCollection create(String, String, JsonReader);
[stable] JsonDBCollection create(String, String, JsonReader, Object);
[stable] JsonDBCollection create(String, String, Object);
[stable] JsonDBCollection create(String, String, Path);
[stable] JsonDBCollection create(String, String, Path, Object);
[stable] JsonDBCollection create(String, String, String);
[stable] JsonDBCollection create(String, String, String, Object);
[stable] JsonDBCollection createFromJsonStrings(String, Stream<Str>);
[stable] default JsonDBCollection createFromJsonStrings(String, Stream<Str>, Object);
[stable] JsonDBCollection createFromPaths(String, Stream<Path>);
[stable] JsonDBCollection createFromUris(String, List<String>, Object);
[internal] default Path databaseDirectory(String);
[stable] void drop(String);
[stable] void drop(String, Path);
[internal] default ImplicitRevisionResolver implicitRevisions();
[stable] JsonDBCollection lookup(String);
[stable] void makeDir(String);
[internal] Options options();
[internal] void registerWriteSession(JsonResourceSession);
[internal] JsonDBStore removeDatabase(Database<JsonResourceSession>);
[undecided] void rollbackWriters(Throwable);
```

### io.sirix.query.json.ProjectionSpec

```text
import io.sirix.index.IndexDef;
import io.sirix.index.ProjectionSortedSpec;
import java.util.List;
import org.jspecify.annotations.Nullable;
[stable] public record ProjectionSpec(String rootPath, List<String> fieldPaths, List<String> fieldTypes, long expectedRows, @Nullable ProjectionSortedSpec sortedSpec)
[stable] public ProjectionSpec(String, List<String>, List<String>);
[stable] public ProjectionSpec(String, List<String>, List<String>, ProjectionSortedSpec);
[stable] public ProjectionSpec(String, List<String>, List<String>, long);
[stable] public ProjectionSpec(String, List<String>, List<String>, long, @Nullable ProjectionSortedSpec);
[stable] public final boolean equals(Object);
[stable] public long expectedRows();
[stable] public List<String> fieldPaths();
[stable] public List<String> fieldTypes();
[stable] public final int hashCode();
[stable] public String rootPath();
[stable] public @Nullable ProjectionSortedSpec sortedSpec();
[internal] public IndexDef toIndexDef();
[stable] public final String toString();
```

### io.sirix.query.node.BasicXmlDBStore

```text
import io.brackit.query.jdm.Stream;
import io.brackit.query.node.parser.NodeSubtreeParser;
import io.sirix.query.ImplicitRevisionResolver;
import io.sirix.query.node.XmlDBCollection;
import io.sirix.query.node.XmlDBStore;
import io.sirix.query.node.XmlStoreOptions;
import java.nio.file.Path;
import java.time.Instant;
import org.jspecify.annotations.Nullable;
[stable] public final class BasicXmlDBStore implements XmlDBStore
[stable] public void close();
[stable] public XmlDBCollection create(String);
[stable] public XmlDBCollection create(String, NodeSubtreeParser);
[stable] public XmlDBCollection create(String, NodeSubtreeParser, String, Instant);
[stable] public XmlDBCollection create(String, @Nullable Stream<NodeSubtreeParser>);
[stable] public XmlDBCollection create(String, @Nullable Stream<NodeSubtreeParser>, XmlStoreOptions); // proposed, for the maintainer to confirm
[stable] public XmlDBCollection create(String, String, NodeSubtreeParser);
[stable] public XmlDBCollection create(String, @Nullable String, NodeSubtreeParser, @Nullable String, @Nullable Instant);
[stable] public XmlDBCollection create(String, @Nullable String, NodeSubtreeParser, XmlStoreOptions); // proposed, for the maintainer to confirm
[internal] public Path databaseDirectory(String);
[stable] public void drop(String);
[internal] public Path getLocation();
[internal] public ImplicitRevisionResolver implicitRevisions();
[stable] public XmlDBCollection lookup(String);
[stable] public void makeDir(String);
[stable] public static Builder newBuilder();
```

### io.sirix.query.node.BasicXmlDBStore.Builder

```text
import io.sirix.access.trx.node.HashType;
import io.sirix.io.StorageType;
import io.sirix.query.ImplicitRevisionResolver;
import io.sirix.settings.VersioningType;
import java.nio.file.Path;
[stable] public static class Builder
[stable] public Builder(); // proposed, for the maintainer to confirm
[stable] public BasicXmlDBStore build();
[stable] public Builder buildPathStatistics(boolean);
[stable] public Builder buildPathSummary(boolean);
[stable] public Builder descendantCounts(boolean); // proposed, for the maintainer to confirm
[stable] public Builder hashType(HashType);
[internal] public Builder implicitRevisions(ImplicitRevisionResolver);
[stable] public Builder location(Path);
[stable] public Builder numberOfNodesBeforeAutoCommit(int);
[stable] public Builder storageType(StorageType);
[stable] public Builder storeDeweyIds(boolean);
[stable] public Builder storeNodeHistory(boolean);
[stable] public Builder versioningType(VersioningType);
```

### io.sirix.query.node.XmlDBCollection

```text
import io.brackit.query.jdm.Stream;
import io.brackit.query.jdm.node.AbstractTemporalNode;
import io.brackit.query.jdm.node.TemporalNodeCollection;
import io.brackit.query.node.parser.NodeSubtreeParser;
import io.sirix.api.Database;
import io.sirix.api.xml.XmlResourceSession;
import io.sirix.query.node.XmlDBNode;
import io.sirix.query.node.XmlStoreOptions;
import java.time.Instant;
import java.util.List;
[stable] public interface XmlDBCollection extends TemporalNodeCollection<AbstractTemporalNode<XmlDBNode>>, AutoCloseable
[stable] XmlDBNode add(NodeSubtreeParser);
[stable] XmlDBNode add(String, NodeSubtreeParser);
[stable] XmlDBNode add(String, NodeSubtreeParser, String, Instant);
[internal] void addAll(List<NodeSubtreeParser>);
[stable] void addAll(List<NodeSubtreeParser>, XmlStoreOptions); // proposed, for the maintainer to confirm
[stable] void close();
[internal] Database<XmlResourceSession> getDatabase();
[stable] XmlDBNode getDocument();
[stable] XmlDBNode getDocument(Instant);
[stable] XmlDBNode getDocument(String);
[stable] XmlDBNode getDocument(String, Instant);
[stable] XmlDBNode getDocument(String, int);
[stable] XmlDBNode getDocument(int);
[stable] Stream<XmlDBNode> getDocuments();
[internal] int getID();
[stable] void importResource(String, NodeSubtreeParser, String, Instant); // proposed, for the maintainer to confirm
[stable] void importResource(String, NodeSubtreeParser, XmlStoreOptions); // proposed, for the maintainer to confirm
[internal] void releaseResourceSession(String); // proposed, for the maintainer to confirm
```

### io.sirix.query.node.XmlDBNode

```text
import io.brackit.query.atomic.Atomic;
import io.brackit.query.atomic.QNm;
import io.brackit.query.jdm.Axis;
import io.brackit.query.jdm.DocumentException;
import io.brackit.query.jdm.Kind;
import io.brackit.query.jdm.Scope;
import io.brackit.query.jdm.Stream;
import io.brackit.query.jdm.node.AbstractTemporalNode;
import io.brackit.query.jdm.node.Node;
import io.brackit.query.jdm.node.TemporalNode;
import io.brackit.query.jdm.type.NodeType;
import io.brackit.query.node.parser.NodeSubtreeHandler;
import io.brackit.query.node.parser.NodeSubtreeParser;
import io.brackit.query.update.op.UpdateOp;
import io.sirix.api.xml.XmlNodeReadOnlyTrx;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.node.SirixDeweyID;
import io.sirix.query.StructuredDBItem;
import io.sirix.query.node.XmlDBCollection;
import org.jspecify.annotations.Nullable;
[stable] public final class XmlDBNode extends AbstractTemporalNode<XmlDBNode> implements StructuredDBItem<XmlNodeReadOnlyTrx>
[internal] public XmlDBNode(XmlNodeReadOnlyTrx, XmlDBCollection);
[stable] public XmlDBNode append(Kind, QNm, Atomic);
[stable] public XmlDBNode append(Node<?>);
[stable] public XmlDBNode append(NodeSubtreeParser);
[internal] public void applyUpdate(UpdateOp);
[internal] protected int cmpInternal(AbstractTemporalNode<XmlDBNode>);
[stable] public void delete();
[stable] public boolean deleteAttribute(QNm);
[stable] public Stream<AbstractTemporalNode<XmlDBNode>> getAllTime();
[stable] public @Nullable XmlDBNode getAttribute(QNm);
[stable] public Stream<XmlDBNode> getAttributes() throws DocumentException;
[stable] public Stream<XmlDBNode> getChildren();
[stable] public XmlDBCollection getCollection();
[internal] public SirixDeweyID getDeweyID();
[stable] public Stream<AbstractTemporalNode<XmlDBNode>> getEarlier(boolean);
[stable] public XmlDBNode getFirst();
[stable] public XmlDBNode getFirstChild();
[stable] public Stream<AbstractTemporalNode<XmlDBNode>> getFuture(boolean);
[stable] public Kind getKind();
[stable] public XmlDBNode getLast();
[stable] public XmlDBNode getLastChild();
[stable] public QNm getName();
[stable] public XmlDBNode getNext();
[stable] public XmlDBNode getNextSibling();
[internal] public int getNodeClassID();
[stable] public long getNodeKey();
[internal] public long getPCR();
[stable] public XmlDBNode getParent();
[stable] public XmlDBNode getPrevious();
[stable] public XmlDBNode getPreviousSibling();
[internal] public XmlNodeReadOnlyTrx getRtx();
[stable] public @Nullable Scope getScope();
[stable] public int getSiblingPosition();
[stable] public Stream<XmlDBNode> getSubtree();
[stable] public XmlNodeReadOnlyTrx getTrx();
[stable] public Atomic getValue();
[stable] public boolean hasAttributes();
[stable] public boolean hasChildren();
[stable] public int hashCode();
[stable] public XmlDBNode insertAfter(Kind, QNm, Atomic);
[stable] public XmlDBNode insertAfter(Node<?>);
[stable] public XmlDBNode insertAfter(NodeSubtreeParser);
[stable] public XmlDBNode insertBefore(Kind, QNm, Atomic);
[stable] public XmlDBNode insertBefore(Node<?>);
[stable] public XmlDBNode insertBefore(NodeSubtreeParser);
[stable] public boolean isAncestorOf(Node<?>);
[stable] public boolean isAncestorOrSelfOf(Node<?>);
[stable] public boolean isAttributeOf(Node<?>);
[stable] public boolean isChildOf(Node<?>);
[stable] public boolean isDescendantOf(Node<?>);
[stable] public boolean isDescendantOrSelfOf(Node<?>);
[stable] public boolean isDocumentOf(Node<?>);
[stable] public boolean isDocumentRoot();
[stable] public boolean isEarlierOf(TemporalNode<?>);
[stable] public boolean isEarlierOrSelfOf(TemporalNode<?>);
[stable] public boolean isFirstOf(TemporalNode<?>);
[stable] public boolean isFollowingOf(Node<?>);
[stable] public boolean isFollowingSiblingOf(Node<?>);
[stable] public boolean isFutureOf(TemporalNode<?>);
[stable] public boolean isFutureOrSelfOf(TemporalNode<?>);
[stable] public boolean isLastOf(TemporalNode<?>);
[stable] public boolean isNextOf(TemporalNode<?>);
[stable] public boolean isParentOf(Node<?>);
[stable] public boolean isPrecedingOf(Node<?>);
[stable] public boolean isPrecedingSiblingOf(Node<?>);
[stable] public boolean isPreviousOf(TemporalNode<?>);
[stable] public boolean isRoot();
[stable] public boolean isSelfOf(Node<?>);
[stable] public boolean isSiblingOf(Node<?>);
[stable] public void parse(NodeSubtreeHandler);
[stable] public @Nullable Stream<? extends Node<?>> performStep(Axis, NodeType);
[stable] public XmlDBNode prepend(Kind, QNm, Atomic);
[stable] public XmlDBNode prepend(Node<?>);
[stable] public XmlDBNode prepend(NodeSubtreeParser);
[stable] public XmlDBNode replaceWith(Kind, @Nullable QNm, @Nullable Atomic);
[stable] public XmlDBNode replaceWith(Node<?>);
[stable] public XmlDBNode replaceWith(NodeSubtreeParser);
[stable] public XmlDBNode setAttribute(Node<?>);
[stable] public XmlDBNode setAttribute(QNm, Atomic);
[stable] public void setName(QNm) throws DocumentException;
[stable] public void setValue(Atomic) throws DocumentException;
[stable] public String toString();
[internal] public XmlDBNode writerView(XmlNodeTrx);
```

### io.sirix.query.node.XmlDBStore

```text
import io.brackit.query.jdm.Stream;
import io.brackit.query.jdm.node.NodeStore;
import io.brackit.query.node.parser.NodeSubtreeParser;
import io.sirix.query.ImplicitRevisionResolver;
import io.sirix.query.node.XmlDBCollection;
import io.sirix.query.node.XmlStoreOptions;
import java.nio.file.Path;
import java.time.Instant;
import org.jspecify.annotations.Nullable;
[stable] public interface XmlDBStore extends NodeStore, AutoCloseable
[stable] void close();
[stable] XmlDBCollection create(String);
[stable] XmlDBCollection create(String, NodeSubtreeParser);
[stable] XmlDBCollection create(String, NodeSubtreeParser, String, Instant);
[stable] XmlDBCollection create(String, Stream<NodeSubtreeParser>);
[stable] XmlDBCollection create(String, Stream<NodeSubtreeParser>, XmlStoreOptions); // proposed, for the maintainer to confirm
[stable] XmlDBCollection create(String, String, NodeSubtreeParser);
[stable] XmlDBCollection create(String, String, NodeSubtreeParser, String, Instant);
[stable] XmlDBCollection create(String, @Nullable String, NodeSubtreeParser, XmlStoreOptions); // proposed, for the maintainer to confirm
[internal] default Path databaseDirectory(String);
[stable] void drop(String);
[internal] default ImplicitRevisionResolver implicitRevisions();
[stable] XmlDBCollection lookup(String);
[stable] void makeDir(String);
```

### io.sirix.query.node.XmlStoreOptions

```text
import io.brackit.query.jdm.json.Object;
import io.sirix.access.ValidTimeConfig;
import io.sirix.access.trx.node.HashType;
import io.sirix.service.xml.shredder.XmlLoadOptions;
import java.time.Instant;
import org.jspecify.annotations.Nullable;
[stable] public final class XmlStoreOptions
[stable] public @Nullable String commitMessage();
[stable] public @Nullable Instant commitTimestamp();
[stable] public @Nullable Boolean descendantCounts();
[stable] public @Nullable HashType hashType();
[undecided] public XmlLoadOptions loadOptions();
[stable] public static XmlStoreOptions none();
[stable] public static XmlStoreOptions of(Object, String);
[stable] public static XmlStoreOptions ofCommit(@Nullable String, @Nullable Instant);
[undecided] public static XmlStoreOptions ofImport(Object, String);
[undecided] public static XmlStoreOptions ofLoad(Object, String);
[undecided] public static XmlStoreOptions ofLoad(XmlLoadOptions);
[undecided] public static XmlStoreOptions ofReplacement(Object, String);
[stable] public @Nullable ValidTimeConfig validTimeConfig();
```

### io.sirix.service.InsertPosition

```text
[stable] public enum InsertPosition
[stable] enum AS_FIRST_CHILD
[stable] enum AS_LAST_CHILD
[stable] enum AS_LEFT_SIBLING
[stable] enum AS_RIGHT_SIBLING
[stable] public String getName();
[stable] public static InsertPosition ofString(String);
[stable] public static InsertPosition valueOf(String);
[stable] public static InsertPosition[] values();
```

### io.sirix.service.json.BasicJsonDiff

```text
import io.sirix.api.JsonDiff;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.diff.DiffDepth;
import io.sirix.diff.DiffFactory;
import io.sirix.diff.DiffObserver;
import io.sirix.service.json.serialize.DiffReadWork;
[stable] public final class BasicJsonDiff implements DiffObserver, JsonDiff
[stable] public BasicJsonDiff(String);
[internal] public BasicJsonDiff(String, DiffReadWork);
[internal] public void diffDone();
[internal] public void diffListener(DiffFactory.DiffType, long, long, DiffDepth);
[stable] public String generateDiff(JsonResourceSession, int, int);
[stable] public String generateDiff(JsonResourceSession, int, int, long, long);
[stable] public String generateDiff(JsonResourceSession, int, int, long, long, boolean);
[internal] public String generateDiffForReplay(JsonResourceSession, int, int);
```

### io.sirix.service.json.JsonNewVersion

```text
import io.sirix.api.json.JsonResourceSession;
[expert] public final class JsonNewVersion
[expert] public static String store(JsonResourceSession, String);
```

### io.sirix.service.validtime.ValidTimeRange

```text
import java.time.Instant;
import org.jspecify.annotations.Nullable;
[stable] public final class ValidTimeRange
[stable] public static ValidTimeRange between(Instant, Instant);
[stable] public static ValidTimeRange from(Instant);
[stable] public static ValidTimeRange parse(@Nullable String, @Nullable String);
[stable] public String toString();
[stable] public static ValidTimeRange unbounded();
[stable] public static ValidTimeRange until(Instant);
```

### io.sirix.service.validtime.ValidTimeSplitError

```text
[stable] public enum ValidTimeSplitError
[stable] enum VTP0001
[stable] enum VTP0002
[stable] enum VTP0003
[stable] enum VTP0004
[stable] enum VTP0005
[stable] enum VTP0006
[stable] enum VTP0007
[stable] enum VTP0008
[stable] public static ValidTimeSplitError valueOf(String);
[stable] public static ValidTimeSplitError[] values();
```

### io.sirix.service.validtime.ValidTimeSplitException

```text
import io.sirix.exception.SirixRuntimeException;
import io.sirix.service.validtime.ValidTimeSplitError;
[stable] public final class ValidTimeSplitException extends SirixRuntimeException
[stable] public ValidTimeSplitError getCode();
```

### io.sirix.settings.RegionCompressionType

```text
[stable] public enum RegionCompressionType
[stable] enum LZ77
[stable] enum NONE
[internal] public byte getId();
[stable] public static RegionCompressionType valueOf(String);
[stable] public static RegionCompressionType[] values();
```

### io.sirix.settings.StringCompressionType

```text
[stable] public enum StringCompressionType
[stable] enum FSST
[stable] enum NONE
[internal] public static StringCompressionType fromId(byte);
[internal] public byte getId();
[internal] public boolean requiresDecompression();
[stable] public static StringCompressionType valueOf(String);
[stable] public static StringCompressionType[] values();
```

### io.sirix.settings.VersioningType

```text
import io.sirix.api.StorageEngineReader;
import io.sirix.cache.PageContainer;
import io.sirix.cache.TransactionIntentLog;
import io.sirix.index.hot.page.HOTLeafPage;
import io.sirix.node.interfaces.DataRecord;
import io.sirix.page.FsstAwareSlotCopier;
import io.sirix.page.KeyValueLeafPage;
import io.sirix.page.PageReference;
import io.sirix.page.interfaces.KeyValuePage;
import java.util.List;
import org.jspecify.annotations.Nullable;
[stable] public enum VersioningType
[stable] enum DIFFERENTIAL
[stable] enum FULL
[stable] enum INCREMENTAL
[stable] enum SLIDING_SNAPSHOT
[internal] public boolean bumpHOTPageFragmentChain(PageReference, int, int, int);
[internal] public static void carryForwardAgingHOTEntries(List<HOTLeafPage>, HOTLeafPage);
[internal] public static void carryForwardDifferentialDelta(HOTLeafPage, HOTLeafPage);
[internal] public static long carryForwardEntriesReemitted();
[internal] public static long carryForwardRotations();
[internal] public HOTLeafPage combineHOTLeafPages(List<HOTLeafPage>, int, StorageEngineReader);
[internal] public HOTLeafPage combineHOTLeafPagesForModification(HOTLeafPage, int, StorageEngineReader, PageReference);
[internal] public <V extends DataRecord, T extends KeyValuePage<V>> PageContainer combineOwnedRecordPagesForModification(List<T>, int, StorageEngineReader, PageReference, TransactionIntentLog);
[internal] public abstract <V extends DataRecord, T extends KeyValuePage<V>> T combineRecordPages(List<T>, int, StorageEngineReader);
[internal] public abstract <V extends DataRecord, T extends KeyValuePage<V>> PageContainer combineRecordPagesForModification(List<T>, int, StorageEngineReader, PageReference, TransactionIntentLog);
[internal] public static long combineRegionRebuildNanos();
[internal] public static long combineSlotCopyNanos();
[internal] public static long combineSlotsCopied();
[internal] public static long completeDumpShortCircuits();
[internal] public static long completeDumpsWalkedPast();
[internal] protected static void copySlotPreservingMetadata(KeyValueLeafPage, KeyValueLeafPage, int, @Nullable FsstAwareSlotCopier);
[undecided] public static void copySlotsNotTaken(KeyValueLeafPage, KeyValueLeafPage, long[], long[]);
[internal] public static long fragmentsWalked();
[internal] public static VersioningType fromString(String);
[internal] public abstract int[] getRevisionRoots(int, int);
[internal] public static boolean hotMergeDiagEnabled();
[internal] public static boolean hotSlidingSnapshotEvicts(PageReference, int);
[internal] public static long multiFragmentMerges();
[internal] public static long ownedReplaysKeepingFsstBinding();
[internal] public static long pointFragmentsWalked();
[internal] public static long pointLeafReads();
[internal] protected static <V extends DataRecord, T extends KeyValuePage<V>> void propagateFsstSymbolTable(T, T);
[internal] public static void recordHOTPointRead(int);
[undecided] public void requireCompleteChain(List<? extends KeyValuePage<?>>, int);
[undecided] public static void requireWithinRestoreWindow(List<? extends KeyValuePage<?>>, int);
[internal] public static void resetCombineDiag();
[internal] public static void resetFragmentMergeCounters();
[internal] public static long singleFragmentReads();
[stable] public static VersioningType valueOf(String);
[stable] public static VersioningType[] values();
```

### io.sirix.transfer.ExportRefusedException

```text
import io.sirix.exception.SirixRuntimeException;
[expert] public final class ExportRefusedException extends SirixRuntimeException
[expert] public long firstLine();
[expert] public long lastLine();
```

### io.sirix.transfer.HistoryExport

```text
import io.sirix.api.Database;
import io.sirix.api.ResourceSession;
import io.sirix.transfer.TransferredResource;
import java.io.IOException;
import java.io.OutputStream;
import java.util.List;
[expert] public final class HistoryExport
[expert] public HistoryExport(Database<? extends ResourceSession<?, ?>>);
[expert] public HistoryExport allowPlaintext();
[expert] public HistoryExport resource(String);
[expert] public List<TransferredResource> write(OutputStream) throws IOException;
```

### io.sirix.transfer.HistoryImport

```text
import io.sirix.api.Database;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.transfer.TransferredResource;
import java.io.IOException;
import java.io.InputStream;
import java.nio.file.Path;
import java.util.List;
[expert] public final class HistoryImport
[expert] public HistoryImport(InputStream);
[expert] public List<TransferredResource> into(Database<JsonResourceSession>) throws IOException;
[expert] public List<TransferredResource> into(Path) throws IOException;
[expert] public HistoryImport resourceName(String);
```

### io.sirix.transfer.TransferredResource

```text
[expert] public record TransferredResource(String name, int newestRevision)
[expert] public TransferredResource(String, int);
[expert] public final boolean equals(Object);
[expert] public final int hashCode();
[expert] public String name();
[expert] public int newestRevision();
[expert] public final String toString();
```

## Types exposed by the signatures (JAPI-119)

### Engine types in no tier or in a weaker tier than a signature that exposes them

| Type | Its tier | Strongest exposing tier | Exposed by |
|---|---|---|---|
| `io.sirix.api.ChangeBasis` | none | undecided | `io.sirix.api.NodeTrx#basisFor(int, boolean)` |
| `io.sirix.api.ResourceCreation` | none | undecided | `io.sirix.api.Database#beginResourceCreation()` |
| `io.sirix.api.json.JsonNodeTrx.CheckParentNode` | internal | stable | `io.sirix.api.json.JsonNodeTrx#insertSubtreeAsFirstChild(Item, Commit, CheckParentNode)`, `io.sirix.api.json.JsonNodeTrx#insertSubtreeAsFirstChild(Item, Commit, CheckParentNode, SkipRootToken)`, `io.sirix.api.json.JsonNodeTrx#insertSubtreeAsFirstChild(JsonParser, Commit, CheckParentNode)`, `io.sirix.api.json.JsonNodeTrx#insertSubtreeAsFirstChild(JsonParser, Commit, CheckParentNode, SkipRootToken)`, `io.sirix.api.json.JsonNodeTrx#insertSubtreeAsFirstChild(JsonReader, Commit, CheckParentNode)`, `io.sirix.api.json.JsonNodeTrx#insertSubtreeAsFirstChild(JsonReader, Commit, CheckParentNode, SkipRootToken)`, `io.sirix.api.json.JsonNodeTrx#insertSubtreeAsLastChild(Item, Commit, CheckParentNode)`, `io.sirix.api.json.JsonNodeTrx#insertSubtreeAsLastChild(Item, Commit, CheckParentNode, SkipRootToken)`, `io.sirix.api.json.JsonNodeTrx#insertSubtreeAsLastChild(JsonParser, Commit, CheckParentNode)`, `io.sirix.api.json.JsonNodeTrx#insertSubtreeAsLastChild(JsonParser, Commit, CheckParentNode, SkipRootToken)`, `io.sirix.api.json.JsonNodeTrx#insertSubtreeAsLastChild(JsonReader, Commit, CheckParentNode)`, `io.sirix.api.json.JsonNodeTrx#insertSubtreeAsLastChild(JsonReader, Commit, CheckParentNode, SkipRootToken)`, `io.sirix.api.json.JsonNodeTrx#insertSubtreeAsLeftSibling(Item, Commit, CheckParentNode)`, `io.sirix.api.json.JsonNodeTrx#insertSubtreeAsLeftSibling(Item, Commit, CheckParentNode, SkipRootToken)`, `io.sirix.api.json.JsonNodeTrx#insertSubtreeAsLeftSibling(JsonParser, Commit, CheckParentNode)`, `io.sirix.api.json.JsonNodeTrx#insertSubtreeAsLeftSibling(JsonParser, Commit, CheckParentNode, SkipRootToken)`, `io.sirix.api.json.JsonNodeTrx#insertSubtreeAsLeftSibling(JsonReader, Commit, CheckParentNode)`, `io.sirix.api.json.JsonNodeTrx#insertSubtreeAsLeftSibling(JsonReader, Commit, CheckParentNode, SkipRootToken)`, `io.sirix.api.json.JsonNodeTrx#insertSubtreeAsRightSibling(Item, Commit, CheckParentNode)`, `io.sirix.api.json.JsonNodeTrx#insertSubtreeAsRightSibling(Item, Commit, CheckParentNode, SkipRootToken)`, `io.sirix.api.json.JsonNodeTrx#insertSubtreeAsRightSibling(JsonParser, Commit, CheckParentNode)`, `io.sirix.api.json.JsonNodeTrx#insertSubtreeAsRightSibling(JsonParser, Commit, CheckParentNode, SkipRootToken)`, `io.sirix.api.json.JsonNodeTrx#insertSubtreeAsRightSibling(JsonReader, Commit, CheckParentNode)`, `io.sirix.api.json.JsonNodeTrx#insertSubtreeAsRightSibling(JsonReader, Commit, CheckParentNode, SkipRootToken)` |
| `io.sirix.api.json.JsonNodeTrx.Commit` | internal | stable | `io.sirix.api.json.JsonNodeTrx#insertLdjsonAsFirstChild(JsonParser, Commit)`, `io.sirix.api.json.JsonNodeTrx#insertLdjsonAsLastChild(JsonParser, Commit)`, `io.sirix.api.json.JsonNodeTrx#insertSubtreeAsFirstChild(Item, Commit)`, `io.sirix.api.json.JsonNodeTrx#insertSubtreeAsFirstChild(Item, Commit, CheckParentNode)`, `io.sirix.api.json.JsonNodeTrx#insertSubtreeAsFirstChild(Item, Commit, CheckParentNode, SkipRootToken)`, `io.sirix.api.json.JsonNodeTrx#insertSubtreeAsFirstChild(JsonParser, Commit)`, `io.sirix.api.json.JsonNodeTrx#insertSubtreeAsFirstChild(JsonParser, Commit, CheckParentNode)`, `io.sirix.api.json.JsonNodeTrx#insertSubtreeAsFirstChild(JsonParser, Commit, CheckParentNode, SkipRootToken)`, `io.sirix.api.json.JsonNodeTrx#insertSubtreeAsFirstChild(JsonReader, Commit)`, `io.sirix.api.json.JsonNodeTrx#insertSubtreeAsFirstChild(JsonReader, Commit, CheckParentNode)`, `io.sirix.api.json.JsonNodeTrx#insertSubtreeAsFirstChild(JsonReader, Commit, CheckParentNode, SkipRootToken)`, `io.sirix.api.json.JsonNodeTrx#insertSubtreeAsLastChild(Item, Commit)`, `io.sirix.api.json.JsonNodeTrx#insertSubtreeAsLastChild(Item, Commit, CheckParentNode)`, `io.sirix.api.json.JsonNodeTrx#insertSubtreeAsLastChild(Item, Commit, CheckParentNode, SkipRootToken)`, `io.sirix.api.json.JsonNodeTrx#insertSubtreeAsLastChild(JsonParser, Commit)`, `io.sirix.api.json.JsonNodeTrx#insertSubtreeAsLastChild(JsonParser, Commit, CheckParentNode)`, `io.sirix.api.json.JsonNodeTrx#insertSubtreeAsLastChild(JsonParser, Commit, CheckParentNode, SkipRootToken)`, `io.sirix.api.json.JsonNodeTrx#insertSubtreeAsLastChild(JsonReader, Commit)`, `io.sirix.api.json.JsonNodeTrx#insertSubtreeAsLastChild(JsonReader, Commit, CheckParentNode)`, `io.sirix.api.json.JsonNodeTrx#insertSubtreeAsLastChild(JsonReader, Commit, CheckParentNode, SkipRootToken)`, `io.sirix.api.json.JsonNodeTrx#insertSubtreeAsLeftSibling(Item, Commit)`, `io.sirix.api.json.JsonNodeTrx#insertSubtreeAsLeftSibling(Item, Commit, CheckParentNode)`, `io.sirix.api.json.JsonNodeTrx#insertSubtreeAsLeftSibling(Item, Commit, CheckParentNode, SkipRootToken)`, `io.sirix.api.json.JsonNodeTrx#insertSubtreeAsLeftSibling(JsonParser, Commit)`, `io.sirix.api.json.JsonNodeTrx#insertSubtreeAsLeftSibling(JsonParser, Commit, CheckParentNode)`, `io.sirix.api.json.JsonNodeTrx#insertSubtreeAsLeftSibling(JsonParser, Commit, CheckParentNode, SkipRootToken)`, `io.sirix.api.json.JsonNodeTrx#insertSubtreeAsLeftSibling(JsonReader, Commit)`, `io.sirix.api.json.JsonNodeTrx#insertSubtreeAsLeftSibling(JsonReader, Commit, CheckParentNode)`, `io.sirix.api.json.JsonNodeTrx#insertSubtreeAsLeftSibling(JsonReader, Commit, CheckParentNode, SkipRootToken)`, `io.sirix.api.json.JsonNodeTrx#insertSubtreeAsRightSibling(Item, Commit)`, `io.sirix.api.json.JsonNodeTrx#insertSubtreeAsRightSibling(Item, Commit, CheckParentNode)`, `io.sirix.api.json.JsonNodeTrx#insertSubtreeAsRightSibling(Item, Commit, CheckParentNode, SkipRootToken)`, `io.sirix.api.json.JsonNodeTrx#insertSubtreeAsRightSibling(JsonParser, Commit)`, `io.sirix.api.json.JsonNodeTrx#insertSubtreeAsRightSibling(JsonParser, Commit, CheckParentNode)`, `io.sirix.api.json.JsonNodeTrx#insertSubtreeAsRightSibling(JsonParser, Commit, CheckParentNode, SkipRootToken)`, `io.sirix.api.json.JsonNodeTrx#insertSubtreeAsRightSibling(JsonReader, Commit)`, `io.sirix.api.json.JsonNodeTrx#insertSubtreeAsRightSibling(JsonReader, Commit, CheckParentNode)`, `io.sirix.api.json.JsonNodeTrx#insertSubtreeAsRightSibling(JsonReader, Commit, CheckParentNode, SkipRootToken)` |
| `io.sirix.api.json.JsonNodeTrx.LdjsonResult` | internal | stable | `io.sirix.api.json.JsonNodeTrx#insertLdjsonAsFirstChild(JsonParser, Commit)`, `io.sirix.api.json.JsonNodeTrx#insertLdjsonAsLastChild(JsonParser, Commit)` |
| `io.sirix.api.json.JsonNodeTrx.SkipRootToken` | internal | stable | `io.sirix.api.json.JsonNodeTrx#insertSubtreeAsFirstChild(Item, Commit, CheckParentNode, SkipRootToken)`, `io.sirix.api.json.JsonNodeTrx#insertSubtreeAsFirstChild(JsonParser, Commit, CheckParentNode, SkipRootToken)`, `io.sirix.api.json.JsonNodeTrx#insertSubtreeAsFirstChild(JsonReader, Commit, CheckParentNode, SkipRootToken)`, `io.sirix.api.json.JsonNodeTrx#insertSubtreeAsLastChild(Item, Commit, CheckParentNode, SkipRootToken)`, `io.sirix.api.json.JsonNodeTrx#insertSubtreeAsLastChild(JsonParser, Commit, CheckParentNode, SkipRootToken)`, `io.sirix.api.json.JsonNodeTrx#insertSubtreeAsLastChild(JsonReader, Commit, CheckParentNode, SkipRootToken)`, `io.sirix.api.json.JsonNodeTrx#insertSubtreeAsLeftSibling(Item, Commit, CheckParentNode, SkipRootToken)`, `io.sirix.api.json.JsonNodeTrx#insertSubtreeAsLeftSibling(JsonParser, Commit, CheckParentNode, SkipRootToken)`, `io.sirix.api.json.JsonNodeTrx#insertSubtreeAsLeftSibling(JsonReader, Commit, CheckParentNode, SkipRootToken)`, `io.sirix.api.json.JsonNodeTrx#insertSubtreeAsRightSibling(Item, Commit, CheckParentNode, SkipRootToken)`, `io.sirix.api.json.JsonNodeTrx#insertSubtreeAsRightSibling(JsonParser, Commit, CheckParentNode, SkipRootToken)`, `io.sirix.api.json.JsonNodeTrx#insertSubtreeAsRightSibling(JsonReader, Commit, CheckParentNode, SkipRootToken)` |
| `io.sirix.api.visitor.JsonNodeVisitor` | expert | stable | `io.sirix.api.json.JsonNodeReadOnlyTrx#acceptVisitor(JsonNodeVisitor)` |
| `io.sirix.api.visitor.VisitResult` | expert | stable | `io.sirix.api.json.JsonNodeReadOnlyTrx#acceptVisitor(JsonNodeVisitor)`, `io.sirix.api.visitor.JsonNodeVisitor#visit(ImmutableArrayNode)`, `io.sirix.api.visitor.JsonNodeVisitor#visit(ImmutableBooleanNode)`, `io.sirix.api.visitor.JsonNodeVisitor#visit(ImmutableJsonDocumentRootNode)`, `io.sirix.api.visitor.JsonNodeVisitor#visit(ImmutableNullNode)`, `io.sirix.api.visitor.JsonNodeVisitor#visit(ImmutableNumberNode)`, `io.sirix.api.visitor.JsonNodeVisitor#visit(ImmutableObjectNode)`, `io.sirix.api.visitor.JsonNodeVisitor#visit(ImmutableStringNode)`, `io.sirix.api.visitor.JsonNodeVisitor#visit(ObjectNamedArrayNode)`, `io.sirix.api.visitor.JsonNodeVisitor#visit(ObjectNamedBooleanNode)`, `io.sirix.api.visitor.JsonNodeVisitor#visit(ObjectNamedNullNode)`, `io.sirix.api.visitor.JsonNodeVisitor#visit(ObjectNamedNumberNode)`, `io.sirix.api.visitor.JsonNodeVisitor#visit(ObjectNamedObjectNode)`, `io.sirix.api.visitor.JsonNodeVisitor#visit(ObjectNamedStringNode)`, `io.sirix.api.visitor.VisitResultType`, `io.sirix.api.visitor.XmlNodeVisitor#visit(ImmutableAttributeNode)`, `io.sirix.api.visitor.XmlNodeVisitor#visit(ImmutableComment)`, `io.sirix.api.visitor.XmlNodeVisitor#visit(ImmutableElement)`, `io.sirix.api.visitor.XmlNodeVisitor#visit(ImmutableNamespace)`, `io.sirix.api.visitor.XmlNodeVisitor#visit(ImmutablePI)`, `io.sirix.api.visitor.XmlNodeVisitor#visit(ImmutableText)`, `io.sirix.api.visitor.XmlNodeVisitor#visit(ImmutableXmlDocumentRootNode)`, `io.sirix.api.xml.XmlNodeReadOnlyTrx#acceptVisitor(XmlNodeVisitor)` |
| `io.sirix.api.visitor.XmlNodeVisitor` | expert | stable | `io.sirix.api.Axis#foreach(XmlNodeVisitor)`, `io.sirix.api.xml.XmlNodeReadOnlyTrx#acceptVisitor(XmlNodeVisitor)` |
| `io.sirix.api.xml.XmlNodeTrx.Commit` | internal | stable | `io.sirix.api.xml.XmlNodeTrx#insertSubtreeAsFirstChild(XMLEventReader, Commit)`, `io.sirix.api.xml.XmlNodeTrx#insertSubtreeAsLeftSibling(XMLEventReader, Commit)`, `io.sirix.api.xml.XmlNodeTrx#insertSubtreeAsRightSibling(XMLEventReader, Commit)` |
| `io.sirix.axis.IncludeSelf` | none | expert | `io.sirix.api.Axis#includeSelf()` |
| `io.sirix.index.path.summary.PathSummaryReader` | none | expert | `io.sirix.api.Axis#asPathSummary()` |
| `io.sirix.node.SirixDeweyID` | expert | stable | `io.sirix.api.json.JsonNodeReadOnlyTrx#getUpdateOperationsInSubtreeOfNode(SirixDeweyID, long)`, `io.sirix.node.SirixDeweyID`, `io.sirix.node.SirixDeweyID#compareTo(SirixDeweyID)`, `io.sirix.node.SirixDeweyID#equals(SirixDeweyID)`, `io.sirix.node.SirixDeweyID#getParent()`, `io.sirix.node.SirixDeweyID#isAncestorOf(SirixDeweyID)`, `io.sirix.node.SirixDeweyID#isChildOf(SirixDeweyID)`, `io.sirix.node.SirixDeweyID#isDescendantOf(SirixDeweyID)`, `io.sirix.node.SirixDeweyID#isParentOf(SirixDeweyID)`, `io.sirix.node.SirixDeweyID#isSiblingOf(SirixDeweyID)` |
| `io.sirix.node.immutable.json.ImmutableArrayNode` | none | expert | `io.sirix.api.visitor.JsonNodeVisitor#visit(ImmutableArrayNode)` |
| `io.sirix.node.immutable.json.ImmutableBooleanNode` | none | expert | `io.sirix.api.visitor.JsonNodeVisitor#visit(ImmutableBooleanNode)` |
| `io.sirix.node.immutable.json.ImmutableJsonDocumentRootNode` | none | expert | `io.sirix.api.visitor.JsonNodeVisitor#visit(ImmutableJsonDocumentRootNode)` |
| `io.sirix.node.immutable.json.ImmutableNullNode` | none | expert | `io.sirix.api.visitor.JsonNodeVisitor#visit(ImmutableNullNode)` |
| `io.sirix.node.immutable.json.ImmutableNumberNode` | none | expert | `io.sirix.api.visitor.JsonNodeVisitor#visit(ImmutableNumberNode)` |
| `io.sirix.node.immutable.json.ImmutableObjectNode` | none | expert | `io.sirix.api.visitor.JsonNodeVisitor#visit(ImmutableObjectNode)` |
| `io.sirix.node.immutable.json.ImmutableStringNode` | none | expert | `io.sirix.api.visitor.JsonNodeVisitor#visit(ImmutableStringNode)` |
| `io.sirix.node.immutable.xml.ImmutableAttributeNode` | none | expert | `io.sirix.api.visitor.XmlNodeVisitor#visit(ImmutableAttributeNode)` |
| `io.sirix.node.immutable.xml.ImmutableComment` | none | expert | `io.sirix.api.visitor.XmlNodeVisitor#visit(ImmutableComment)` |
| `io.sirix.node.immutable.xml.ImmutableElement` | none | expert | `io.sirix.api.visitor.XmlNodeVisitor#visit(ImmutableElement)` |
| `io.sirix.node.immutable.xml.ImmutableNamespace` | none | expert | `io.sirix.api.visitor.XmlNodeVisitor#visit(ImmutableNamespace)` |
| `io.sirix.node.immutable.xml.ImmutablePI` | none | expert | `io.sirix.api.visitor.XmlNodeVisitor#visit(ImmutablePI)` |
| `io.sirix.node.immutable.xml.ImmutableText` | none | expert | `io.sirix.api.visitor.XmlNodeVisitor#visit(ImmutableText)` |
| `io.sirix.node.immutable.xml.ImmutableXmlDocumentRootNode` | none | expert | `io.sirix.api.visitor.XmlNodeVisitor#visit(ImmutableXmlDocumentRootNode)` |
| `io.sirix.node.interfaces.DataRecord` | none | expert | `io.sirix.api.RecordHistoryVisitor#visit(int, DataRecord)`, `io.sirix.api.RecordRunVisitor#visit(int, int, DataRecord)` |
| `io.sirix.node.interfaces.DeweyIdSerializer` | internal | stable | `io.sirix.node.NodeKind` |
| `io.sirix.node.interfaces.SimpleDeweyID` | none | expert | `io.sirix.node.SirixDeweyID` |
| `io.sirix.node.json.ObjectNamedArrayNode` | none | expert | `io.sirix.api.visitor.JsonNodeVisitor#visit(ObjectNamedArrayNode)` |
| `io.sirix.node.json.ObjectNamedBooleanNode` | none | expert | `io.sirix.api.visitor.JsonNodeVisitor#visit(ObjectNamedBooleanNode)` |
| `io.sirix.node.json.ObjectNamedNullNode` | none | expert | `io.sirix.api.visitor.JsonNodeVisitor#visit(ObjectNamedNullNode)` |
| `io.sirix.node.json.ObjectNamedNumberNode` | none | expert | `io.sirix.api.visitor.JsonNodeVisitor#visit(ObjectNamedNumberNode)` |
| `io.sirix.node.json.ObjectNamedObjectNode` | none | expert | `io.sirix.api.visitor.JsonNodeVisitor#visit(ObjectNamedObjectNode)` |
| `io.sirix.node.json.ObjectNamedStringNode` | none | expert | `io.sirix.api.visitor.JsonNodeVisitor#visit(ObjectNamedStringNode)` |
| `io.sirix.page.KeyValueLeafPage` | none | undecided | `io.sirix.settings.VersioningType#copySlotsNotTaken(KeyValueLeafPage, KeyValueLeafPage, long[], long[])` |
| `io.sirix.page.interfaces.KeyValuePage` | none | undecided | `io.sirix.settings.VersioningType#requireCompleteChain(List, int)`, `io.sirix.settings.VersioningType#requireWithinRestoreWindow(List, int)` |
| `io.sirix.query.json.JsonItemPaths` | none | undecided | `io.sirix.query.SirixQueryContext#jsonItemPaths()` |
| `io.sirix.service.xml.shredder.XmlLoadOptions` | none | undecided | `io.sirix.query.node.XmlStoreOptions#loadOptions()`, `io.sirix.query.node.XmlStoreOptions#ofLoad(XmlLoadOptions)` |

### Library types

- `com.fasterxml.jackson.core.JsonParser`
- `com.google.gson.JsonObject`
- `com.google.gson.stream.JsonReader`
- `io.brackit.query.QueryContext`
- `io.brackit.query.QueryException`
- `io.brackit.query.atomic.AnyURI`
- `io.brackit.query.atomic.Atomic`
- `io.brackit.query.atomic.DTD`
- `io.brackit.query.atomic.Date`
- `io.brackit.query.atomic.DateTime`
- `io.brackit.query.atomic.QNm`
- `io.brackit.query.atomic.Str`
- `io.brackit.query.atomic.Time`
- `io.brackit.query.compiler.CompileChain`
- `io.brackit.query.jdm.Axis`
- `io.brackit.query.jdm.DocumentException`
- `io.brackit.query.jdm.Item`
- `io.brackit.query.jdm.Kind`
- `io.brackit.query.jdm.Scope`
- `io.brackit.query.jdm.Sequence`
- `io.brackit.query.jdm.Stream`
- `io.brackit.query.jdm.StructuredItem`
- `io.brackit.query.jdm.Type`
- `io.brackit.query.jdm.json.JsonCollection`
- `io.brackit.query.jdm.json.JsonStore`
- `io.brackit.query.jdm.json.Object`
- `io.brackit.query.jdm.json.TemporalJsonCollection`
- `io.brackit.query.jdm.json.UpdatableJsonItem`
- `io.brackit.query.jdm.node.AbstractTemporalNode`
- `io.brackit.query.jdm.node.Node`
- `io.brackit.query.jdm.node.NodeCollection`
- `io.brackit.query.jdm.node.NodeStore`
- `io.brackit.query.jdm.node.TemporalNode`
- `io.brackit.query.jdm.node.TemporalNodeCollection`
- `io.brackit.query.jdm.type.ItemType`
- `io.brackit.query.jdm.type.NodeType`
- `io.brackit.query.module.Module`
- `io.brackit.query.node.parser.NodeSubtreeHandler`
- `io.brackit.query.node.parser.NodeSubtreeParser`
- `io.brackit.query.util.path.Path`
- `it.unimi.dsi.fastutil.longs.LongIterable`
- `it.unimi.dsi.fastutil.longs.LongIterator`
- `javax.xml.stream.XMLEventReader`

### JDK types

- `java.io.IOException`
- `java.io.InputStream`
- `java.io.OutputStream`
- `java.io.Serializable`
- `java.lang.AutoCloseable`
- `java.lang.Boolean`
- `java.lang.Comparable`
- `java.lang.Integer`
- `java.lang.Long`
- `java.lang.Number`
- `java.lang.Object`
- `java.lang.Runnable`
- `java.lang.RuntimeException`
- `java.lang.String`
- `java.lang.StringBuilder`
- `java.lang.Throwable`
- `java.lang.UnsupportedOperationException`
- `java.lang.Void`
- `java.nio.file.Path`
- `java.time.Instant`
- `java.util.List`
- `java.util.Optional`
- `java.util.Set`
- `java.util.UUID`
- `java.util.concurrent.TimeUnit`

## Public types in no tier (JAPI-119)

### Package io.sirix.access

Import package: holds a listed type.

- `io.sirix.access.BackupPins`
- `io.sirix.access.BackupPins.Listing`
- `io.sirix.access.CommitsInProgress`
- `io.sirix.access.DatabaseManager`
- `io.sirix.access.DatabaseManagerFactory`
- `io.sirix.access.DatabaseNotifications`
- `io.sirix.access.DatabaseNotifications.Retirement`
- `io.sirix.access.DatabaseNotifications.RetirementInProgressException`
- `io.sirix.access.DatabasesInternals`
- `io.sirix.access.EmptyBufferManager`
- `io.sirix.access.InMemoryResources`
- `io.sirix.access.LocalDatabase`
- `io.sirix.access.LocalDatabaseFactory`
- `io.sirix.access.MutationGate`
- `io.sirix.access.MutationGate.Handle`
- `io.sirix.access.PathBasedPool`
- `io.sirix.access.PrivateStagingDatabase`
- `io.sirix.access.ReadTransactionScope`
- `io.sirix.access.ReadTransactionScope.Participant`
- `io.sirix.access.ReplacementNames`
- `io.sirix.access.ResourceAccessScope`
- `io.sirix.access.ResourceAccessScope.Policy`
- `io.sirix.access.ResourceSessionFactory`
- `io.sirix.access.ResourceStore`
- `io.sirix.access.ResourceStoreImpl`
- `io.sirix.access.RuntimeRequirements`
- `io.sirix.access.Utils`
- `io.sirix.access.WriteLocksRegistry`
- `io.sirix.access.XmlValidTimePath`
- `io.sirix.access.XmlValidTimePaths`

### Package io.sirix.access.trx.node

Import package: holds a listed type.

- `io.sirix.access.trx.node.AbstractDeweyIDManager`
- `io.sirix.access.trx.node.AbstractForwardingNodeCursor`
- `io.sirix.access.trx.node.AbstractIndexController`
- `io.sirix.access.trx.node.AbstractNodeHashing`
- `io.sirix.access.trx.node.AbstractNodeReadOnlyTrx`
- `io.sirix.access.trx.node.AbstractNodeTrxImpl`
- `io.sirix.access.trx.node.AbstractNodeTrxImpl.PrePublicationCommitFailure`
- `io.sirix.access.trx.node.AbstractResourceSession`
- `io.sirix.access.trx.node.CommittedWriter`
- `io.sirix.access.trx.node.DescendantCountDiagnostics`
- `io.sirix.access.trx.node.DescendantCountMaintenance`
- `io.sirix.access.trx.node.DescendantCountMaintenance.Listener`
- `io.sirix.access.trx.node.DescendantCountSupport`
- `io.sirix.access.trx.node.ForwardingNodeReadOnlyTrx`
- `io.sirix.access.trx.node.ImportedCommit`
- `io.sirix.access.trx.node.IndexController`
- `io.sirix.access.trx.node.IndexController.ChangeType`
- `io.sirix.access.trx.node.InternalNodeReadOnlyTrx`
- `io.sirix.access.trx.node.InternalNodeTrx`
- `io.sirix.access.trx.node.InternalResourceSession`
- `io.sirix.access.trx.node.InternalResourceSession.Abort`
- `io.sirix.access.trx.node.InternalResourceSession.RevisionRemoval`
- `io.sirix.access.trx.node.NodeFactory`
- `io.sirix.access.trx.node.NodeRevisions`
- `io.sirix.access.trx.node.PotentialLock`
- `io.sirix.access.trx.node.RecordToRevisionsIndex`
- `io.sirix.access.trx.node.Restore`
- `io.sirix.access.trx.node.SharedTrxKey`
- `io.sirix.access.trx.node.TransactionExecutionLock`

### Package io.sirix.api

Import package: holds a listed type.

- `io.sirix.api.ChangeBasis`
- `io.sirix.api.ResourceCreation`

### Package io.sirix.axis

Import package: QueryXmlResourceWithConcurrentAxis in sirix-examples.

- `io.sirix.axis.AbstractAxis`
- `io.sirix.axis.AbstractTemporalAxis`
- `io.sirix.axis.AncestorAxis`
- `io.sirix.axis.AttributeAxis`
- `io.sirix.axis.BatchDescendantAxis`
- `io.sirix.axis.ChildAxis`
- `io.sirix.axis.DescendantAxis`
- `io.sirix.axis.FieldValueAxis`
- `io.sirix.axis.FollowingAxis`
- `io.sirix.axis.FollowingSiblingAxis`
- `io.sirix.axis.ForAxis`
- `io.sirix.axis.IncludeSelf`
- `io.sirix.axis.JsonDescendantAxis`
- `io.sirix.axis.JsonLimitedDescendantAxis`
- `io.sirix.axis.JsonLimitedDescendantAxis.Builder`
- `io.sirix.axis.LevelOrderAxis`
- `io.sirix.axis.LevelOrderAxis.Builder`
- `io.sirix.axis.NestedAxis`
- `io.sirix.axis.NonStructuralWrapperAxis`
- `io.sirix.axis.ParentAxis`
- `io.sirix.axis.PostOrderAxis`
- `io.sirix.axis.PrecedingAxis`
- `io.sirix.axis.PrecedingSiblingAxis`
- `io.sirix.axis.SelfAxis`

### Package io.sirix.axis.concurrent

Import package: QueryXmlResourceWithConcurrentAxis in sirix-examples.

- `io.sirix.axis.concurrent.ConcurrentAxis`
- `io.sirix.axis.concurrent.ConcurrentAxisHelper`
- `io.sirix.axis.concurrent.ConcurrentExceptAxis`
- `io.sirix.axis.concurrent.ConcurrentIntersectAxis`
- `io.sirix.axis.concurrent.ConcurrentUnionAxis`
- `io.sirix.axis.concurrent.Util`

### Package io.sirix.axis.filter

Import package: QueryXmlResourceWithConcurrentAxis in sirix-examples.

- `io.sirix.axis.filter.AbstractFilter`
- `io.sirix.axis.filter.FilterAxis`
- `io.sirix.axis.filter.NestedFilter`
- `io.sirix.axis.filter.PathKindFilter`
- `io.sirix.axis.filter.PathLevelFilter`
- `io.sirix.axis.filter.PathNameFilter`
- `io.sirix.axis.filter.PredicateFilterAxis`

### Package io.sirix.axis.filter.xml

Import package: QueryXmlResourceWithConcurrentAxis in sirix-examples.

- `io.sirix.axis.filter.xml.AttributeFilter`
- `io.sirix.axis.filter.xml.CommentFilter`
- `io.sirix.axis.filter.xml.DocumentRootNodeFilter`
- `io.sirix.axis.filter.xml.ElementFilter`
- `io.sirix.axis.filter.xml.ItemFilter`
- `io.sirix.axis.filter.xml.NamespaceFilter`
- `io.sirix.axis.filter.xml.NodeFilter`
- `io.sirix.axis.filter.xml.PIFilter`
- `io.sirix.axis.filter.xml.TemporalXmlNodeReadFilterAxis`
- `io.sirix.axis.filter.xml.TextFilter`
- `io.sirix.axis.filter.xml.TypeFilter`
- `io.sirix.axis.filter.xml.ValueFilter`
- `io.sirix.axis.filter.xml.WildcardFilter`
- `io.sirix.axis.filter.xml.WildcardFilter.EType`
- `io.sirix.axis.filter.xml.XmlNameFilter`

### Package io.sirix.axis.temporal

Import package: CreateVersionedXmlResourceAndQuery in sirix-examples.

- `io.sirix.axis.temporal.AllTimeAxis`
- `io.sirix.axis.temporal.FirstAxis`
- `io.sirix.axis.temporal.FutureAxis`
- `io.sirix.axis.temporal.HistoryWalk`
- `io.sirix.axis.temporal.LastAxis`
- `io.sirix.axis.temporal.NextAxis`
- `io.sirix.axis.temporal.PastAxis`
- `io.sirix.axis.temporal.PrefetchedAllTimeAxis`
- `io.sirix.axis.temporal.PrefetchedFutureAxis`
- `io.sirix.axis.temporal.PrefetchedPastAxis`
- `io.sirix.axis.temporal.PreviousAxis`
- `io.sirix.axis.temporal.RecordRevisionsLookup`
- `io.sirix.axis.temporal.RevertLineage`

### Package io.sirix.axis.visitor

Import package: CreateVersionedXmlResourceAndQuery in sirix-examples.

- `io.sirix.axis.visitor.ModificationVisitor`
- `io.sirix.axis.visitor.VisitorDescendantAxis`
- `io.sirix.axis.visitor.VisitorDescendantAxis.Builder`

### Package io.sirix.diff

Import package: holds a listed type.

- `io.sirix.diff.DiagnosticDiffMap`
- `io.sirix.diff.DiffTuple`
- `io.sirix.diff.JsonDiffIntegrity`
- `io.sirix.diff.JsonDiffSerializer`
- `io.sirix.diff.JsonDiffSerializer.OperationSerializer`
- `io.sirix.diff.JsonDiffSidecar`

### Package io.sirix.exception

Import package: holds a listed type.

- `io.sirix.exception.SecondRootElementException`
- `io.sirix.exception.SirixCorruptionException`
- `io.sirix.exception.SirixDatabaseLockException`
- `io.sirix.exception.SirixLeafRetiredException`
- `io.sirix.exception.SirixThreadedException`
- `io.sirix.exception.SirixXPathException`
- `io.sirix.exception.TransactionCommitException`
- `io.sirix.exception.TransactionCommitException.Outcome`
- `io.sirix.exception.UnstorableTextException`
- `io.sirix.exception.UnstorableValueException`
- `io.sirix.exception.UnsupportedFormatVersionException`
- `io.sirix.exception.XmlNameConflictException`

### Package io.sirix.index

Import package: QueryUsage in sirix-examples.

- `io.sirix.index.AtomicUtil`
- `io.sirix.index.ChangeListener`
- `io.sirix.index.IndexBuildFinalizer`
- `io.sirix.index.IndexBuilder`
- `io.sirix.index.IndexDef`
- `io.sirix.index.IndexDef.DbType`
- `io.sirix.index.IndexDefs`
- `io.sirix.index.IndexType`
- `io.sirix.index.Indexes`
- `io.sirix.index.InstantKeyCodec`
- `io.sirix.index.Materializable`
- `io.sirix.index.PathNodeKeyChangeListener`
- `io.sirix.index.SearchMode`
- `io.sirix.index.XmlPathDependentIndexListener`

### Package io.sirix.io

Import package: holds a listed type.

- `io.sirix.io.AbstractForwardingReader`
- `io.sirix.io.AbstractReader`
- `io.sirix.io.DurabilityFence`
- `io.sirix.io.DurabilityFence.BarrierRefusedException`
- `io.sirix.io.DurableFiles`
- `io.sirix.io.DurableFiles.BarrierObserver`
- `io.sirix.io.DurableFiles.Observation`
- `io.sirix.io.HashAccesses`
- `io.sirix.io.IOStorage`
- `io.sirix.io.InterruptedFirstCommitRecovery`
- `io.sirix.io.InterruptedFirstCommitRecovery.ReaderAndUberPage`
- `io.sirix.io.InterruptedFirstCommitRecovery.StorageAndUberPage`
- `io.sirix.io.Key`
- `io.sirix.io.PageHasher`
- `io.sirix.io.PerResourceRevisionFileDataCache`
- `io.sirix.io.Reader`
- `io.sirix.io.RecoveryMarker`
- `io.sirix.io.ResourceFormatCompatibility`
- `io.sirix.io.ResourceFormatCompatibility.Proof`
- `io.sirix.io.RevisionFileData`
- `io.sirix.io.RevisionFileDataCacheKey`
- `io.sirix.io.RevisionIndex`
- `io.sirix.io.RevisionIndexHolder`
- `io.sirix.io.RevisionRecordDurability`
- `io.sirix.io.SharedArenas`
- `io.sirix.io.SharedArenas.Strategy`
- `io.sirix.io.StorageChannels`
- `io.sirix.io.StorageChannels.Decorator`
- `io.sirix.io.StorageProvider`
- `io.sirix.io.StorageProviders`
- `io.sirix.io.Superblock`
- `io.sirix.io.SuperblockValidator`
- `io.sirix.io.TextFileChecksum`
- `io.sirix.io.Writer`

### Package io.sirix.node

Import package: holds a listed type.

- `io.sirix.node.AbstractDocumentRootNode`
- `io.sirix.node.AbstractFlyweightNode`
- `io.sirix.node.AbstractForwardingNode`
- `io.sirix.node.AbstractTrailingCountFlyweightNode`
- `io.sirix.node.ByteArrayBytesIn`
- `io.sirix.node.Bytes`
- `io.sirix.node.BytesIn`
- `io.sirix.node.BytesOut`
- `io.sirix.node.DeletedNode`
- `io.sirix.node.DeltaVarIntCodec`
- `io.sirix.node.DeltaVarIntCodec.FieldEncoder`
- `io.sirix.node.DescendantCountCodec`
- `io.sirix.node.DeweyIDEncoder`
- `io.sirix.node.DeweyIDMappingNode`
- `io.sirix.node.DeweyIDNode`
- `io.sirix.node.FsstSymbolTableNode`
- `io.sirix.node.GrowingMemorySegment`
- `io.sirix.node.HashCountEntryNode`
- `io.sirix.node.HashEntryNode`
- `io.sirix.node.LE`
- `io.sirix.node.MemorySegmentBytesIn`
- `io.sirix.node.MemorySegmentBytesOut`
- `io.sirix.node.MemorySegmentUtils`
- `io.sirix.node.MemorySegmentUtils.MemorySegmentOffset`
- `io.sirix.node.MemorySegmentUtils.VarLongResult`
- `io.sirix.node.NodeLayout`
- `io.sirix.node.NodeLayout.ObjectNodeLayout`
- `io.sirix.node.NodeLayout.RevisionData`
- `io.sirix.node.NodeSerializerImpl`
- `io.sirix.node.NullNode`
- `io.sirix.node.NumberTypeTag`
- `io.sirix.node.PooledBytesOut`
- `io.sirix.node.PooledBytesOut.IdentityCachePolicy`
- `io.sirix.node.PooledGrowingSegment`
- `io.sirix.node.RevisionListCodec`
- `io.sirix.node.RevisionReferencesNode`
- `io.sirix.node.SegmentAccess`
- `io.sirix.node.SegmentDictionaryDirectoryNode`
- `io.sirix.node.SegmentDictionaryDirectoryNode.SlotTable`
- `io.sirix.node.StructuralKeyColumnCodec`
- `io.sirix.node.Utils`
- `io.sirix.node.ValueDictionaryBlockIndexNode`
- `io.sirix.node.ValueDictionaryCollisionNode`
- `io.sirix.node.ValueDictionaryDirectoryNode`
- `io.sirix.node.ValueDictionaryEntryNode`
- `io.sirix.node.ValueDictionaryHashBucketNode`
- `io.sirix.node.ValueDictionaryHeaderNode`
- `io.sirix.node.ValueDictionaryRadixNode`
- `io.sirix.node.ValueDictionaryRankTableNode`
- `io.sirix.node.ValueDictionarySegmentNode`
- `io.sirix.node.ValueDictionaryValueBlockNode`
- `io.sirix.node.ValueDictionaryValueBucketNode`

### Package io.sirix.node.immutable.xml

Import package: CreateVersionedXmlResourceAndQuery in sirix-examples.

- `io.sirix.node.immutable.xml.ImmutableAttributeNode`
- `io.sirix.node.immutable.xml.ImmutableComment`
- `io.sirix.node.immutable.xml.ImmutableElement`
- `io.sirix.node.immutable.xml.ImmutableNamespace`
- `io.sirix.node.immutable.xml.ImmutablePI`
- `io.sirix.node.immutable.xml.ImmutableText`
- `io.sirix.node.immutable.xml.ImmutableXmlDocumentRootNode`

### Package io.sirix.query

Import package: holds a listed type.

- `io.sirix.query.ColumnarRecordSequence`
- `io.sirix.query.ColumnarRecordSequence.Builder`
- `io.sirix.query.ColumnarRecordSequence.Column`
- `io.sirix.query.ContentOnlyStore`
- `io.sirix.query.CreationRollback`
- `io.sirix.query.DerivedAggregateCatchUp`
- `io.sirix.query.DocumentFailures`
- `io.sirix.query.FailedLookupCleanup`
- `io.sirix.query.JsonDBSerializer`
- `io.sirix.query.Main`
- `io.sirix.query.MutationAuthorization`
- `io.sirix.query.MutationAuthorizer`
- `io.sirix.query.NestedQueryContext`
- `io.sirix.query.NewDatabase`
- `io.sirix.query.PartialCommitException`
- `io.sirix.query.PartialCommitException.CommittedResource`
- `io.sirix.query.ResourceAdditions`
- `io.sirix.query.ResourceId`
- `io.sirix.query.RevisionConflictException`
- `io.sirix.query.RevisionOrigin`
- `io.sirix.query.SirixStringSerializer`
- `io.sirix.query.StoreDatabasePaths`
- `io.sirix.query.TakenDatabasePath`
- `io.sirix.query.WriterAdmission`
- `io.sirix.query.WriterRelease`
- `io.sirix.query.XmlDBSerializer`

### Package io.sirix.query.json

Import package: holds a listed type.

- `io.sirix.query.json.AbstractJsonDBArray`
- `io.sirix.query.json.AtomicBooleanJsonDBItem`
- `io.sirix.query.json.AtomicNullJsonDBItem`
- `io.sirix.query.json.AtomicStrJsonDBItem`
- `io.sirix.query.json.ComputedStrJsonItem`
- `io.sirix.query.json.CreationIndexes`
- `io.sirix.query.json.DblNumericJsonDBItem`
- `io.sirix.query.json.DecNumericJsonDBItem`
- `io.sirix.query.json.FieldNameJsonDBItem`
- `io.sirix.query.json.FltNumericJsonDBItem`
- `io.sirix.query.json.IntNumericJsonDBItem`
- `io.sirix.query.json.JsonDBArray`
- `io.sirix.query.json.JsonDBArraySlice`
- `io.sirix.query.json.JsonDBCollectionImpl`
- `io.sirix.query.json.JsonDBDocument`
- `io.sirix.query.json.JsonDBObject`
- `io.sirix.query.json.JsonItemFactory`
- `io.sirix.query.json.JsonItemIterator`
- `io.sirix.query.json.JsonItemPaths`
- `io.sirix.query.json.JsonObjectKeyDBArray`
- `io.sirix.query.json.JsonObjectValueDBArray`
- `io.sirix.query.json.JsonScanAxisFactory`
- `io.sirix.query.json.JsonScanAxisFactory.Factory`
- `io.sirix.query.json.NameIndexes`
- `io.sirix.query.json.NumericJsonDBItem`
- `io.sirix.query.json.Options`
- `io.sirix.query.json.PrefetchingChildAxis`
- `io.sirix.query.json.StoredDateTimeParser`
- `io.sirix.query.json.TemporalJsonDBCollection`
- `io.sirix.query.json.TemporalJsonDBItem`
- `io.sirix.query.json.ThreadSafeJsonReadOnlyTrx`
- `io.sirix.query.json.ThreadSafeJsonReadOnlyTrx.DetachedCursorProvider`
- `io.sirix.query.json.ValidTimeIndexes`

### Package io.sirix.query.node

Import package: holds a listed type.

- `io.sirix.query.node.SirixScope`
- `io.sirix.query.node.SubtreeBuilder`
- `io.sirix.query.node.SubtreeProcessor`
- `io.sirix.query.node.ThreadSafeXmlReadOnlyTrx`
- `io.sirix.query.node.XmlDBCollectionImpl`
- `io.sirix.query.node.XmlDocumentParser`
- `io.sirix.query.node.XmlNodeFactory`

### Package io.sirix.service

Import package: XmlDocumentCreator in sirix-examples.

- `io.sirix.service.AbstractSerializer`
- `io.sirix.service.FailedLoad`
- `io.sirix.service.ShredderCommit`
- `io.sirix.service.ShredderTarget`
- `io.sirix.service.ShredderTarget.Load`

### Package io.sirix.service.json

Import package: holds a listed type.

- `io.sirix.service.json.JsonNumber`
- `io.sirix.service.json.JsonText`

### Package io.sirix.service.json.serialize

Import package: docs/AGENT_QUICKSTART.md and SerializeVersionedJsonResource in sirix-examples.

- `io.sirix.service.json.serialize.BufferedAppendable`
- `io.sirix.service.json.serialize.DiffReadCancelledException`
- `io.sirix.service.json.serialize.DiffReadCandidates`
- `io.sirix.service.json.serialize.DiffReadSerializer`
- `io.sirix.service.json.serialize.DiffReadWork`
- `io.sirix.service.json.serialize.DiffReadWork.Observer`
- `io.sirix.service.json.serialize.DiffReadWork.Purpose`
- `io.sirix.service.json.serialize.JsonLimitedSerializer`
- `io.sirix.service.json.serialize.JsonLimitedSerializer.Builder`
- `io.sirix.service.json.serialize.JsonMaxLevelMaxNodesMaxChildNodesVisitor`
- `io.sirix.service.json.serialize.JsonRecordSerializer`
- `io.sirix.service.json.serialize.JsonRecordSerializer.Builder`
- `io.sirix.service.json.serialize.JsonSerializer`
- `io.sirix.service.json.serialize.JsonSerializer.Builder`
- `io.sirix.service.json.serialize.JsonSerializerProperties`
- `io.sirix.service.json.serialize.StringValue`

### Package io.sirix.service.json.shredder

Import package: docs/AGENT_QUICKSTART.md and CreateJsonDatabase in sirix-examples.

- `io.sirix.service.json.shredder.JacksonJsonShredder`
- `io.sirix.service.json.shredder.JacksonJsonShredder.Builder`
- `io.sirix.service.json.shredder.JsonItemIterator`
- `io.sirix.service.json.shredder.JsonItemShredder`
- `io.sirix.service.json.shredder.JsonItemShredder.Builder`
- `io.sirix.service.json.shredder.JsonPartitioner`
- `io.sirix.service.json.shredder.JsonPartitioner.Format`
- `io.sirix.service.json.shredder.JsonPartitioner.Partition`
- `io.sirix.service.json.shredder.JsonPartitioner.Plan`
- `io.sirix.service.json.shredder.JsonResourceCopy`
- `io.sirix.service.json.shredder.JsonResourceCopy.Builder`
- `io.sirix.service.json.shredder.JsonShredder`
- `io.sirix.service.json.shredder.JsonShredder.Builder`
- `io.sirix.service.json.shredder.ParallelJsonShredder`
- `io.sirix.service.json.shredder.WaitingJsonReader`

### Package io.sirix.service.xml.serialize

Import package: ResourceTransactionUsage in sirix-examples.

- `io.sirix.service.xml.serialize.AbstractSerializer`
- `io.sirix.service.xml.serialize.SAXSerializer`
- `io.sirix.service.xml.serialize.StAXSerializer`
- `io.sirix.service.xml.serialize.XmlMaxLevelVisitor`
- `io.sirix.service.xml.serialize.XmlSerializer`
- `io.sirix.service.xml.serialize.XmlSerializer.XmlSerializerBuilder`
- `io.sirix.service.xml.serialize.XmlSerializerProperties`

### Package io.sirix.service.xml.shredder

Import package: ResourceTransactionUsage in sirix-examples.

- `io.sirix.service.xml.shredder.AbstractShredder`
- `io.sirix.service.xml.shredder.Import`
- `io.sirix.service.xml.shredder.QueueEventReader`
- `io.sirix.service.xml.shredder.Shredder`
- `io.sirix.service.xml.shredder.WhitespaceOnlyTextFilter`
- `io.sirix.service.xml.shredder.WikipediaImport`
- `io.sirix.service.xml.shredder.WikipediaImport.DateBy`
- `io.sirix.service.xml.shredder.XMLUpdateShredder`
- `io.sirix.service.xml.shredder.XmlDocumentReaders`
- `io.sirix.service.xml.shredder.XmlLoadOptions`
- `io.sirix.service.xml.shredder.XmlShredder`
- `io.sirix.service.xml.shredder.XmlShredder.Builder`

### Package io.sirix.settings

Import package: holds a listed type.

- `io.sirix.settings.CharsForSerializing`
- `io.sirix.settings.Constants`
- `io.sirix.settings.DiagnosticSettings`
- `io.sirix.settings.Fixed`

<!-- END GENERATED -->

## Required API additions not present at this baseline

JAPI-106 requires a normal revision-N success receipt. It is a decided behavior
requirement, not an existing compiled declaration. The unknown outcome and its
resolution are declared above (`CommitOutcomeUnknownException`, `CommitOutcome`,
`ResourceSession.resolveCommitOutcome`; TXN-705). Listener
resume/replay APIs are deferred under [TXN-805](TXN-transactions-durability.md#txn-805--revision-token-replay-and-bounded-queue). The
current writer-returning commit signatures above must be reconciled with the receipt
contract before freezing. Its exact fields/method descriptors remain implementation work.
FMT-402/VER-205 also require queryable original timestamp metadata for adjusted imported
revisions; the exact metadata field/accessor is pending and belongs to stable history APIs.
JAPI-111/TXN-311's conditional-write check is recorded above: `NodeTrx.checkPrecondition`, the
value type `WritePrecondition` with its target kinds and insertion sides, and
`SirixPreconditionFailedException` with its failing kind. All three belong to the stable transaction core.
VTP-601 requires one stable service that splits records of a caller's writer, its compiled patch and its
result type. Only the range, the error codes and the exception of that interface exist at this baseline.
The new commit-outcome API belongs to the stable transaction core; listener registration
and callback signatures belong to the labelled expert extension tier.

## Proposed tiers (JAPI-109)

The declarations that the hand-kept list had missed carry a proposal since 30 December 2026. The
maintainer has not decided them. In [JAPI-api-tiers.txt](JAPI-api-tiers.txt) the reason of such a type
begins with "Proposed", and the line of such a member ends with "proposed". To confirm one, delete that
remark; to refuse one, change its tier.

| Declarations | Proposal | Price of the other choice |
|---|---|---|
| `Databases.shutdown`, `Database.beginResourceReplacement` with `ResourceReplacement`, `openRevisions`, both `importResource` and the `XmlStoreOptions` overloads with that type, `descendantCounts`, both `Builder()` | stable: programs need them to open, load and close, and nothing else in the stable core does the same | internal: a program that uses them gets no promise, and the documented way to replace a resource is none |
| Both `deserializeForTool(Path)`, `HASH_TYPE_PROPERTY`, `DEFAULT_HASH_TYPE`, both `beginImportTrx`, `releaseResourceSession`, `forgetDateTime`, `concat` | internal: the offline checker, the importers, the shell and the engine itself use them | stable: file layout, import procedure, the clock of a query session and a string helper could not change before 2.0 |
| `Axis.close` | expert, as the type is | none: a member cannot be stronger than its type |
| `NodeKind` | stable for the 20 kinds a cursor returns, internal for the kinds of the page layer and every serialization method | stable as a whole: each stored record kind becomes a promise. Expert: `getKind`, which every reader calls, returns a type without a promise |
| `SirixDeweyID` | expert: comparison and kinship only; the arithmetic is internal | stable: the label encoding of the engine is fixed through its constructors |
| `JsonDBItem`, `XmlDBNode`, `StructuredDBItem` | stable without the constructor and the methods the engine calls | expert: what the stable collections return has no promise |
| `ObjectRecordValue` and the values `ArrayValue`, `BooleanValue`, `NullValue`, `NumberValue`, `ObjectValue`, `StringValue` | stable; `ByteStringValue` and `PrimitiveNumberValue` internal | expert: the stable insert of an object member cannot be called with a promise |
| `ValidTimeConfig`, `CommitCredentials`, `ProjectionSpec`, `ProjectionSortedSpec`, `InsertPosition`, `SirixRuntimeException` | stable without the helpers of the engine | expert: a stable signature takes or returns them |
| `HashAlgorithm`, `RegionCompressionType`, `StringCompressionType` | stable for the constants, internal for the methods | expert: the setting of a resource can lose a value in 1.x |
| `BackupManager`, `HistoryExport`, `HistoryImport` with the types they return | expert: the command line is the supported way, and both are new | stable: their form is fixed before anyone has used it |

Five nested types are internal and still the argument or result of stable methods:
`JsonNodeTrx.Commit`, `CheckParentNode` and `SkipRootToken`, `XmlNodeTrx.Commit` and
`JsonNodeTrx.LdjsonResult`. That was decided before the list was generated and stays. A program that
passes one of them depends on a type that may change in any release; the comparison does not report it.

## Freeze completion and verification (JAPI-101, JAPI-110)

- Confirm or change the [proposed tiers](#proposed-tiers-japi-109). No declaration is `undecided` now,
  so the command below does not refuse any more: it freezes the proposals as they stand. Do not
  silently promote storage or serialization methods or entire packages.
- Reconcile the final hook signatures with the decided dispatcher/read-only-view design.
- Freeze the release: `./gradlew :sirix-api-manifest:freezeApiBaseline -PapiBaseline=1.0.0`, and
  commit `spec/api-baseline/1.0.0`. The command refuses while one of the first two steps is
  open. The comparison is part of default CI and starts with that commit.
- Compile and run an external client covering JSON/XML create/read/mutate/history,
  time travel, diff, query entry points and configuration against release candidates.
- Specify the expert tier's exact support/deprecation window; the three-tier policy,
  internal freedom to change, CI requirement and no-JPMS-lockdown scope are decided.

Acceptance mappings: JAPI-101 → JavaApiCompatibilityConformance (planned), JAPI-109 →
JavaApiTierConformance (planned), JAPI-110 → `CompatibilityGateTest` and, for the external client,
JavaApiSignatureGateConformance (planned). A signature check does not prove unchanged behaviour.
