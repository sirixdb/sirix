# JAPI — Classified Java API manifest

Target: 1.0.0. **Draft declaration inventory with the decided three-tier boundary**,
governed by JAPI-101, JAPI-109 and JAPI-110. The declarations between the two markers are
generated from the compiled classes of `sirix-core` and `sirix-query`
([JAPI-115](JAPI-java-api.md#japi-115--the-inventory-is-generated-from-the-compiled-classes)): do
not edit them. The tier, the reason and the notes come from
[JAPI-api-tiers.txt](JAPI-api-tiers.txt), which people write. After a change to either side run
`./gradlew :sirix-api-manifest:updateApiManifest`; default CI fails and names the member when this
file differs from the code. After a merge conflict in the generated part, take either side and run it
again.

A tier is an intention until the 1.0 baseline is frozen
([JAPI-116](JAPI-java-api.md#japi-116--freezing-a-release-and-comparing-later-ones-with-it)).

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

From 1.0 default CI compares every build with the frozen releases (JAPI-110, JAPI-116). **No JPMS export lockdown is
required for 1.0**; module visibility is not the compatibility classification.

<!-- BEGIN GENERATED: ./gradlew :sirix-api-manifest:updateApiManifest -->

## Undecided declarations (JAPI-109)

- `io.sirix.access.DatabaseConfiguration#deserializeForTool(Path)`
- `io.sirix.access.Databases#shutdown()`
- `io.sirix.access.ResourceConfiguration#DEFAULT_HASH_TYPE`
- `io.sirix.access.ResourceConfiguration#HASH_TYPE_PROPERTY`
- `io.sirix.access.ResourceConfiguration#deserializeForTool(Path)`
- `io.sirix.api.Axis#close()`
- `io.sirix.api.Database#beginResourceReplacement(String)`
- `io.sirix.exception.SirixIOException#concat(String[])`
- `io.sirix.exception.SirixPreconditionFailedException#concat(String[])`
- `io.sirix.exception.SirixRevisionPrunedException#concat(String[])`
- `io.sirix.exception.SirixUsageException#concat(String[])`
- `io.sirix.query.json.BasicJsonDBStore#beginImportTrx(JsonResourceSession)`
- `io.sirix.query.json.BasicJsonDBStore.Builder#Builder()`
- `io.sirix.query.json.BasicJsonDBStore.Builder#descendantCounts(boolean)`
- `io.sirix.query.json.JsonDBCollection#importResource(String, JsonReader, Object)`
- `io.sirix.query.json.JsonDBCollection#openRevisions(String, Instant, Instant)`
- `io.sirix.query.json.JsonDBStore#beginImportTrx(JsonResourceSession)`
- `io.sirix.query.node.BasicXmlDBStore#create(String, Stream, XmlStoreOptions)`
- `io.sirix.query.node.BasicXmlDBStore#create(String, String, NodeSubtreeParser, XmlStoreOptions)`
- `io.sirix.query.node.BasicXmlDBStore.Builder#Builder()`
- `io.sirix.query.node.BasicXmlDBStore.Builder#descendantCounts(boolean)`
- `io.sirix.query.node.XmlDBCollection#addAll(List, XmlStoreOptions)`
- `io.sirix.query.node.XmlDBCollection#importResource(String, NodeSubtreeParser, String, Instant)`
- `io.sirix.query.node.XmlDBCollection#importResource(String, NodeSubtreeParser, XmlStoreOptions)`
- `io.sirix.query.node.XmlDBCollection#releaseResourceSession(String)`
- `io.sirix.query.node.XmlDBStore#create(String, Stream, XmlStoreOptions)`
- `io.sirix.query.node.XmlDBStore#create(String, String, NodeSubtreeParser, XmlStoreOptions)`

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
| `io.sirix.access.trx.node.AfterCommitState` | stable | [AfterCommitState.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/node/AfterCommitState.java) | Support type of ResourceSession.beginNodeTrx |
| `io.sirix.access.trx.node.HashType` | stable | [HashType.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/node/HashType.java) | Configuration core: the node hashes of a resource (JAPI-113) |
| `io.sirix.api.Axis` | expert | [Axis.java](../bundles/sirix-core/src/main/java/io/sirix/api/Axis.java) | Extension point: a traversal that users can write themselves |
| `io.sirix.api.Builder` | stable | [Builder.java](../bundles/sirix-core/src/main/java/io/sirix/api/Builder.java) | Configuration core: what every configuration builder implements |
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
| `io.sirix.diff.DiffDepth` | stable | [DiffDepth.java](../bundles/sirix-core/src/main/java/io/sirix/diff/DiffDepth.java) | Support type of DiffObserver |
| `io.sirix.diff.DiffFactory` | stable | [DiffFactory.java](../bundles/sirix-core/src/main/java/io/sirix/diff/DiffFactory.java) | Diff core: compares two revisions node by node |
| `io.sirix.diff.DiffFactory.Builder` | stable | [DiffFactory.java](../bundles/sirix-core/src/main/java/io/sirix/diff/DiffFactory.java) | Diff core: the settings of a comparison |
| `io.sirix.diff.DiffFactory.DiffOptimized` | stable | [DiffFactory.java](../bundles/sirix-core/src/main/java/io/sirix/diff/DiffFactory.java) | Support type of DiffFactory: whether hashes prune the comparison |
| `io.sirix.diff.DiffFactory.DiffType` | stable | [DiffFactory.java](../bundles/sirix-core/src/main/java/io/sirix/diff/DiffFactory.java) | Support type of DiffFactory: what happened to a node |
| `io.sirix.diff.DiffObserver` | stable | [DiffObserver.java](../bundles/sirix-core/src/main/java/io/sirix/diff/DiffObserver.java) | Diff core: the callback users implement for a comparison |
| `io.sirix.exception.SirixException` | stable | [SirixException.java](../bundles/sirix-core/src/main/java/io/sirix/exception/SirixException.java) | Error contract (JAPI-106) |
| `io.sirix.exception.SirixIOException` | stable | [SirixIOException.java](../bundles/sirix-core/src/main/java/io/sirix/exception/SirixIOException.java) | Error contract (JAPI-106): input or output failed |
| `io.sirix.exception.SirixPreconditionFailedException` | stable | [SirixPreconditionFailedException.java](../bundles/sirix-core/src/main/java/io/sirix/exception/SirixPreconditionFailedException.java) | Error contract (JAPI-111): a conditional write that was refused |
| `io.sirix.exception.SirixPreconditionFailedException.Failure` | stable | [SirixPreconditionFailedException.java](../bundles/sirix-core/src/main/java/io/sirix/exception/SirixPreconditionFailedException.java) | Support type of SirixPreconditionFailedException |
| `io.sirix.exception.SirixRevisionPrunedException` | stable | [SirixRevisionPrunedException.java](../bundles/sirix-core/src/main/java/io/sirix/exception/SirixRevisionPrunedException.java) | Error contract (JAPI-106): a revision that retention removed |
| `io.sirix.exception.SirixUsageException` | stable | [SirixUsageException.java](../bundles/sirix-core/src/main/java/io/sirix/exception/SirixUsageException.java) | Error contract (JAPI-106): wrong use |
| `io.sirix.exception.UnsupportedStoreFeatureException` | stable | [UnsupportedStoreFeatureException.java](../bundles/sirix-core/src/main/java/io/sirix/exception/UnsupportedStoreFeatureException.java) | Error contract (JAPI-106): a store that needs an unknown feature |
| `io.sirix.io.StorageType` | stable | [StorageType.java](../bundles/sirix-core/src/main/java/io/sirix/io/StorageType.java) | Configuration core: the storage backend of a resource |
| `io.sirix.query.ImplicitRevisionResolver` | internal | [ImplicitRevisionResolver.java](../bundles/sirix-query/src/main/java/io/sirix/query/ImplicitRevisionResolver.java) | How a paged query pins the revisions it does not name (QRY-801) |
| `io.sirix.query.SirixCompileChain` | stable | [SirixCompileChain.java](../bundles/sirix-query/src/main/java/io/sirix/query/SirixCompileChain.java) | Query core: compiles a query against the stores |
| `io.sirix.query.SirixQueryContext` | stable | [SirixQueryContext.java](../bundles/sirix-query/src/main/java/io/sirix/query/SirixQueryContext.java) | Query core: the context a query runs in |
| `io.sirix.query.SirixQueryContext.CommitStrategy` | stable | [SirixQueryContext.java](../bundles/sirix-query/src/main/java/io/sirix/query/SirixQueryContext.java) | Support type of SirixQueryContext |
| `io.sirix.query.json.BasicJsonDBStore` | stable | [BasicJsonDBStore.java](../bundles/sirix-query/src/main/java/io/sirix/query/json/BasicJsonDBStore.java) | Query core: the JSON store users build |
| `io.sirix.query.json.BasicJsonDBStore.Builder` | stable | [BasicJsonDBStore.java](../bundles/sirix-query/src/main/java/io/sirix/query/json/BasicJsonDBStore.java) | Query core: the settings of the JSON store |
| `io.sirix.query.json.JsonDBCollection` | stable | [JsonDBCollection.java](../bundles/sirix-query/src/main/java/io/sirix/query/json/JsonDBCollection.java) | Query core: one JSON database as a collection |
| `io.sirix.query.json.JsonDBStore` | stable | [JsonDBStore.java](../bundles/sirix-query/src/main/java/io/sirix/query/json/JsonDBStore.java) | Query core: the databases a JSON query sees |
| `io.sirix.query.node.BasicXmlDBStore` | stable | [BasicXmlDBStore.java](../bundles/sirix-query/src/main/java/io/sirix/query/node/BasicXmlDBStore.java) | Query core: the XML store users build |
| `io.sirix.query.node.BasicXmlDBStore.Builder` | stable | [BasicXmlDBStore.java](../bundles/sirix-query/src/main/java/io/sirix/query/node/BasicXmlDBStore.java) | Query core: the settings of the XML store |
| `io.sirix.query.node.XmlDBCollection` | stable | [XmlDBCollection.java](../bundles/sirix-query/src/main/java/io/sirix/query/node/XmlDBCollection.java) | Query core: one XML database as a collection |
| `io.sirix.query.node.XmlDBStore` | stable | [XmlDBStore.java](../bundles/sirix-query/src/main/java/io/sirix/query/node/XmlDBStore.java) | Query core: the databases an XML query sees |
| `io.sirix.service.json.BasicJsonDiff` | stable | [BasicJsonDiff.java](../bundles/sirix-core/src/main/java/io/sirix/service/json/BasicJsonDiff.java) | Diff core: the JsonDiff users create |
| `io.sirix.settings.VersioningType` | stable | [VersioningType.java](../bundles/sirix-core/src/main/java/io/sirix/settings/VersioningType.java) | Configuration core: the versioning strategy of a resource |

## Declared API signatures (JAPI-115)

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
[undecided] public static DatabaseConfiguration deserializeForTool(Path);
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
[undecided] public static void shutdown();
```

### io.sirix.access.ResourceConfiguration

```text
import io.sirix.BinaryEncodingVersion;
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
[undecided] public static final HashType DEFAULT_HASH_TYPE;
[undecided] public static final String HASH_TYPE_PROPERTY = "sirix.hashType";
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
[undecided] public static ResourceConfiguration deserializeForTool(Path);
[stable] public boolean equals(Object);
[internal] public static String formatIncarnationId(long);
[internal] public BinaryEncodingVersion getBinaryEncodingVersion();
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
[internal] public static void requireSupportedBinaryEncoding(Path);
[stable] public boolean requiresPreconditions();
[internal] public static void serialize(ResourceConfiguration) throws SirixIOException;
[internal] public ResourceConfiguration setID(long);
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

### io.sirix.access.trx.node.HashType

```text
[stable] public enum HashType
[stable] enum NONE
[stable] enum ROLLING
[stable] public static HashType fromString(String);
[stable] public static HashType valueOf(String);
[stable] public static HashType[] values();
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
[undecided] default void close();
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

### io.sirix.api.Database

```text
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.NodeReadOnlyTrx;
import io.sirix.api.NodeTrx;
import io.sirix.api.ResourceReplacement;
import io.sirix.api.ResourceSession;
import io.sirix.api.Transaction;
import java.nio.file.Path;
import java.util.List;
[stable] public interface Database<T extends ResourceSession<? extends NodeReadOnlyTrx, ? extends NodeTrx>> extends AutoCloseable
[undecided] ResourceReplacement beginResourceReplacement(String);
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
[internal] int keyForName(String);
[stable] boolean moveTo(long);
[internal] String nameForKey(int);
[internal] boolean storeDeweyIDs();
[stable] default boolean valueEquals(byte[]);
```

### io.sirix.api.NodeTrx

```text
import io.sirix.access.User;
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

### io.sirix.api.ResourceSession

```text
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.User;
import io.sirix.access.trx.node.AfterCommitState;
import io.sirix.access.trx.node.IndexController;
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
import io.sirix.page.VectorPage;
import io.sirix.page.interfaces.KeyValuePage;
import io.sirix.page.interfaces.Page;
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
[internal] int getNameCount(int, NodeKind);
[internal] NamePage getNamePage(RevisionRootPage);
[internal] PathPage getPathPage(RevisionRootPage);
[internal] PathSummaryPage getPathSummaryPage(RevisionRootPage);
[internal] ProjectionIndexPage getProjectionIndexPage(RevisionRootPage);
[internal] byte[] getRawName(int, NodeKind);
[internal] Reader getReader();
[internal] <V extends DataRecord> V getRecord(long, IndexType, int);
[internal] NodeStorageEngineReader.PageReferenceToPage getRecordPage(IndexLogKey);
[internal] default RegionsOnlyPage @Nullable [] getRecordPageFragmentRegions(IndexLogKey, int);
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
[internal] VectorPage getVectorPage(RevisionRootPage);
[internal] boolean hasTrxIntentLog();
[internal] boolean isClosed();
[internal] List<HOTLeafPage> loadHOTLeafFragments(PageReference);
[internal] @Nullable Page loadHOTPage(PageReference);
[internal] @Nullable Page loadHOTPageAndGuard(PageReference);
[internal] RevisionRootPage loadRevRoot(int);
[internal] long pageKey(long, IndexType);
[internal] default void prefetchPageSpans(PageReference[], int);
[internal] default void prefetchRecordPages(long[], int, IndexType);
[internal] RecordPageGuard preserveRecordPageGuard();
[internal] default @Nullable HOTLeafEntry readHOTProjectionEntry(PageReference, byte[], long);
[internal] default @Nullable HOTLeafEntry readHOTProjectionEntry(PageReference, byte[], long, HOTReadIntent);
[internal] default @Nullable HOTLeafEntry readHOTProjectionEntry(PageReference, byte[], long, HOTReadIntent, @Nullable HOTMiniPageCache.ReadScope);
[internal] default @Nullable OverflowPage readSideOverflowPage(PageReference);
[internal] default OverflowPage @Nullable [] readSideOverflowPageBatch(long[]);
[internal] static int recordPageOffset(long);
[internal] default int recordPagePrefetchBatch();
[internal] void releaseHOTLeafFragments(List<HOTLeafPage>, @Nullable HOTLeafPage);
```

### io.sirix.api.StorageEngineReader.RecordPageGuard

```text
[internal] public interface RecordPageGuard extends AutoCloseable
[internal] void close();
```

### io.sirix.api.StorageEngineWriter

```text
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
import io.sirix.page.UberPage;
import io.sirix.page.interfaces.Page;
import io.sirix.page.pax.GlobalStringDictionaries;
import java.time.Instant;
import java.util.function.LongConsumer;
import java.util.function.LongFunction;
import org.jspecify.annotations.Nullable;
[internal] public interface StorageEngineWriter extends StorageEngineReader
[internal] PageGuard acquireGuardForNode(long);
[internal] default void addNameCount(int, int, NodeKind);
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
[internal] default UberPage commitWritePages(@Nullable String, @Nullable Instant, boolean);
[internal] int createNameKey(String, NodeKind);
[internal] <V extends DataRecord> V createRecord(V, IndexType, int);
[internal] PageContainer dereferenceRecordPageForModification(PageReference);
[internal] default byte[] encodeStringValueForInsert(KeyValueLeafPage, byte[], int, int);
[internal] default KeyValueLeafPage getAllocKvl();
[internal] default long getAllocNodeKey();
[internal] default int getAllocSlotOffset();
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
[internal] default void recordAsyncFlushForegroundNanos(long);
[internal] default void releasePageForRead(@Nullable KeyValueLeafPage);
[internal] void removeRecord(long, IndexType, int);
[internal] UberPage rollback();
[internal] default void setStorageEpochSpilling(boolean);
[internal] default void setWriteSingletonBinder(WriteSingletonBinder);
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
[internal] int getNameCount(String, NodeKind);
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
[undecided] public static StringBuilder concat(String...); // from io.sirix.exception.SirixRuntimeException
```

### io.sirix.exception.SirixPreconditionFailedException

```text
import io.sirix.api.WritePrecondition;
import io.sirix.exception.SirixRuntimeException;
[stable] public final class SirixPreconditionFailedException extends SirixRuntimeException
[stable] public SirixPreconditionFailedException(WritePrecondition, Failure, long, int);
[undecided] public static StringBuilder concat(String...); // from io.sirix.exception.SirixRuntimeException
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

### io.sirix.exception.SirixRevisionPrunedException

```text
import io.sirix.exception.SirixRuntimeException;
import java.time.Instant;
[stable] public final class SirixRevisionPrunedException extends SirixRuntimeException
[stable] public SirixRevisionPrunedException(int, Instant);
[undecided] public static StringBuilder concat(String...); // from io.sirix.exception.SirixRuntimeException
[stable] public int getRevision();
[stable] public Instant getTimestamp();
```

### io.sirix.exception.SirixUsageException

```text
import io.sirix.exception.SirixRuntimeException;
[stable] public class SirixUsageException extends SirixRuntimeException
[stable] public SirixUsageException(String...);
[undecided] public static StringBuilder concat(String...); // from io.sirix.exception.SirixRuntimeException
```

### io.sirix.exception.UnsupportedStoreFeatureException

```text
[stable] public class UnsupportedStoreFeatureException extends UnsupportedOperationException
[stable] public UnsupportedStoreFeatureException(String);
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
import io.sirix.query.node.XmlDBStore;
import java.time.Instant;
import org.jspecify.annotations.Nullable;
[stable] public final class SirixQueryContext implements QueryContext, AutoCloseable
[internal] public void addPendingUpdate(UpdateOp);
[stable] public void applyUpdates();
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
[undecided] public JsonNodeTrx beginImportTrx(JsonResourceSession);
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
```

### io.sirix.query.json.BasicJsonDBStore.Builder

```text
import io.sirix.access.trx.node.HashType;
import io.sirix.io.StorageType;
import io.sirix.query.ImplicitRevisionResolver;
import io.sirix.settings.VersioningType;
import java.nio.file.Path;
[stable] public static class Builder
[undecided] public Builder();
[stable] public BasicJsonDBStore build();
[stable] public Builder buildPathStatistics(boolean);
[stable] public Builder buildPathSummary(boolean);
[undecided] public Builder descendantCounts(boolean);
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
[undecided] void importResource(String, @Nullable JsonReader, Object);
[undecided] @Nullable Sequence openRevisions(String, Instant, Instant);
[internal] JsonDBCollection setJsonDBStore(JsonDBStore);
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
[undecided] JsonNodeTrx beginImportTrx(JsonResourceSession);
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
[undecided] public XmlDBCollection create(String, @Nullable Stream<NodeSubtreeParser>, XmlStoreOptions);
[stable] public XmlDBCollection create(String, String, NodeSubtreeParser);
[stable] public XmlDBCollection create(String, @Nullable String, NodeSubtreeParser, @Nullable String, @Nullable Instant);
[undecided] public XmlDBCollection create(String, @Nullable String, NodeSubtreeParser, XmlStoreOptions);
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
[undecided] public Builder();
[stable] public BasicXmlDBStore build();
[stable] public Builder buildPathStatistics(boolean);
[stable] public Builder buildPathSummary(boolean);
[undecided] public Builder descendantCounts(boolean);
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
[undecided] void addAll(List<NodeSubtreeParser>, XmlStoreOptions);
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
[undecided] void importResource(String, NodeSubtreeParser, String, Instant);
[undecided] void importResource(String, NodeSubtreeParser, XmlStoreOptions);
[undecided] void releaseResourceSession(String);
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
[undecided] XmlDBCollection create(String, Stream<NodeSubtreeParser>, XmlStoreOptions);
[stable] XmlDBCollection create(String, String, NodeSubtreeParser);
[stable] XmlDBCollection create(String, String, NodeSubtreeParser, String, Instant);
[undecided] XmlDBCollection create(String, @Nullable String, NodeSubtreeParser, XmlStoreOptions);
[internal] default Path databaseDirectory(String);
[stable] void drop(String);
[internal] default ImplicitRevisionResolver implicitRevisions();
[stable] XmlDBCollection lookup(String);
[stable] void makeDir(String);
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
[internal] public boolean bumpHOTPageFragmentChain(PageReference, int, int, int, long, long);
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
[internal] protected static void copySlotPreservingMetadata(KeyValueLeafPage, KeyValueLeafPage, int, int, @Nullable FsstAwareSlotCopier);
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
[internal] public static void resetCombineDiag();
[internal] public static void resetFragmentMergeCounters();
[internal] public static long singleFragmentReads();
[stable] public static VersioningType valueOf(String);
[stable] public static VersioningType[] values();
```

## Types exposed by the signatures (JAPI-115)

### Engine types in no tier or in a weaker tier than a signature that exposes them

| Type | Its tier | Strongest exposing tier | Exposed by |
|---|---|---|---|
| `io.sirix.access.ValidTimeConfig` | none | stable | `io.sirix.access.ResourceConfiguration#getValidTimeConfig()`, `io.sirix.access.ResourceConfiguration.Builder#validTimeConfig(ValidTimeConfig)` |
| `io.sirix.access.trx.node.CommitCredentials` | none | stable | `io.sirix.api.NodeReadOnlyTrx#getCommitCredentials()` |
| `io.sirix.access.trx.node.json.objectvalue.ObjectRecordValue` | none | stable | `io.sirix.api.json.JsonNodeTrx#insertObjectRecordAsFirstChild(String, ObjectRecordValue)`, `io.sirix.api.json.JsonNodeTrx#insertObjectRecordAsLastChild(String, ObjectRecordValue)`, `io.sirix.api.json.JsonNodeTrx#insertObjectRecordAsLeftSibling(String, ObjectRecordValue)`, `io.sirix.api.json.JsonNodeTrx#insertObjectRecordAsRightSibling(String, ObjectRecordValue)`, `io.sirix.api.json.JsonNodeTrx#insertObjectRecordWithPrimitiveAsFirstChild(String, ObjectRecordValue)`, `io.sirix.api.json.JsonNodeTrx#insertObjectRecordWithPrimitiveAsRightSibling(String, ObjectRecordValue)`, `io.sirix.api.json.JsonNodeTrx#replaceObjectRecordValue(ObjectRecordValue)` |
| `io.sirix.api.ResourceReplacement` | none | undecided | `io.sirix.api.Database#beginResourceReplacement(String)` |
| `io.sirix.api.json.JsonNodeTrx.CheckParentNode` | internal | stable | `io.sirix.api.json.JsonNodeTrx#insertSubtreeAsFirstChild(Item, Commit, CheckParentNode)`, `io.sirix.api.json.JsonNodeTrx#insertSubtreeAsFirstChild(Item, Commit, CheckParentNode, SkipRootToken)`, `io.sirix.api.json.JsonNodeTrx#insertSubtreeAsFirstChild(JsonParser, Commit, CheckParentNode)`, `io.sirix.api.json.JsonNodeTrx#insertSubtreeAsFirstChild(JsonParser, Commit, CheckParentNode, SkipRootToken)`, `io.sirix.api.json.JsonNodeTrx#insertSubtreeAsFirstChild(JsonReader, Commit, CheckParentNode)`, `io.sirix.api.json.JsonNodeTrx#insertSubtreeAsFirstChild(JsonReader, Commit, CheckParentNode, SkipRootToken)`, `io.sirix.api.json.JsonNodeTrx#insertSubtreeAsLastChild(Item, Commit, CheckParentNode)`, `io.sirix.api.json.JsonNodeTrx#insertSubtreeAsLastChild(Item, Commit, CheckParentNode, SkipRootToken)`, `io.sirix.api.json.JsonNodeTrx#insertSubtreeAsLastChild(JsonParser, Commit, CheckParentNode)`, `io.sirix.api.json.JsonNodeTrx#insertSubtreeAsLastChild(JsonParser, Commit, CheckParentNode, SkipRootToken)`, `io.sirix.api.json.JsonNodeTrx#insertSubtreeAsLastChild(JsonReader, Commit, CheckParentNode)`, `io.sirix.api.json.JsonNodeTrx#insertSubtreeAsLastChild(JsonReader, Commit, CheckParentNode, SkipRootToken)`, `io.sirix.api.json.JsonNodeTrx#insertSubtreeAsLeftSibling(Item, Commit, CheckParentNode)`, `io.sirix.api.json.JsonNodeTrx#insertSubtreeAsLeftSibling(Item, Commit, CheckParentNode, SkipRootToken)`, `io.sirix.api.json.JsonNodeTrx#insertSubtreeAsLeftSibling(JsonParser, Commit, CheckParentNode)`, `io.sirix.api.json.JsonNodeTrx#insertSubtreeAsLeftSibling(JsonParser, Commit, CheckParentNode, SkipRootToken)`, `io.sirix.api.json.JsonNodeTrx#insertSubtreeAsLeftSibling(JsonReader, Commit, CheckParentNode)`, `io.sirix.api.json.JsonNodeTrx#insertSubtreeAsLeftSibling(JsonReader, Commit, CheckParentNode, SkipRootToken)`, `io.sirix.api.json.JsonNodeTrx#insertSubtreeAsRightSibling(Item, Commit, CheckParentNode)`, `io.sirix.api.json.JsonNodeTrx#insertSubtreeAsRightSibling(Item, Commit, CheckParentNode, SkipRootToken)`, `io.sirix.api.json.JsonNodeTrx#insertSubtreeAsRightSibling(JsonParser, Commit, CheckParentNode)`, `io.sirix.api.json.JsonNodeTrx#insertSubtreeAsRightSibling(JsonParser, Commit, CheckParentNode, SkipRootToken)`, `io.sirix.api.json.JsonNodeTrx#insertSubtreeAsRightSibling(JsonReader, Commit, CheckParentNode)`, `io.sirix.api.json.JsonNodeTrx#insertSubtreeAsRightSibling(JsonReader, Commit, CheckParentNode, SkipRootToken)` |
| `io.sirix.api.json.JsonNodeTrx.Commit` | internal | stable | `io.sirix.api.json.JsonNodeTrx#insertLdjsonAsFirstChild(JsonParser, Commit)`, `io.sirix.api.json.JsonNodeTrx#insertLdjsonAsLastChild(JsonParser, Commit)`, `io.sirix.api.json.JsonNodeTrx#insertSubtreeAsFirstChild(Item, Commit)`, `io.sirix.api.json.JsonNodeTrx#insertSubtreeAsFirstChild(Item, Commit, CheckParentNode)`, `io.sirix.api.json.JsonNodeTrx#insertSubtreeAsFirstChild(Item, Commit, CheckParentNode, SkipRootToken)`, `io.sirix.api.json.JsonNodeTrx#insertSubtreeAsFirstChild(JsonParser, Commit)`, `io.sirix.api.json.JsonNodeTrx#insertSubtreeAsFirstChild(JsonParser, Commit, CheckParentNode)`, `io.sirix.api.json.JsonNodeTrx#insertSubtreeAsFirstChild(JsonParser, Commit, CheckParentNode, SkipRootToken)`, `io.sirix.api.json.JsonNodeTrx#insertSubtreeAsFirstChild(JsonReader, Commit)`, `io.sirix.api.json.JsonNodeTrx#insertSubtreeAsFirstChild(JsonReader, Commit, CheckParentNode)`, `io.sirix.api.json.JsonNodeTrx#insertSubtreeAsFirstChild(JsonReader, Commit, CheckParentNode, SkipRootToken)`, `io.sirix.api.json.JsonNodeTrx#insertSubtreeAsLastChild(Item, Commit)`, `io.sirix.api.json.JsonNodeTrx#insertSubtreeAsLastChild(Item, Commit, CheckParentNode)`, `io.sirix.api.json.JsonNodeTrx#insertSubtreeAsLastChild(Item, Commit, CheckParentNode, SkipRootToken)`, `io.sirix.api.json.JsonNodeTrx#insertSubtreeAsLastChild(JsonParser, Commit)`, `io.sirix.api.json.JsonNodeTrx#insertSubtreeAsLastChild(JsonParser, Commit, CheckParentNode)`, `io.sirix.api.json.JsonNodeTrx#insertSubtreeAsLastChild(JsonParser, Commit, CheckParentNode, SkipRootToken)`, `io.sirix.api.json.JsonNodeTrx#insertSubtreeAsLastChild(JsonReader, Commit)`, `io.sirix.api.json.JsonNodeTrx#insertSubtreeAsLastChild(JsonReader, Commit, CheckParentNode)`, `io.sirix.api.json.JsonNodeTrx#insertSubtreeAsLastChild(JsonReader, Commit, CheckParentNode, SkipRootToken)`, `io.sirix.api.json.JsonNodeTrx#insertSubtreeAsLeftSibling(Item, Commit)`, `io.sirix.api.json.JsonNodeTrx#insertSubtreeAsLeftSibling(Item, Commit, CheckParentNode)`, `io.sirix.api.json.JsonNodeTrx#insertSubtreeAsLeftSibling(Item, Commit, CheckParentNode, SkipRootToken)`, `io.sirix.api.json.JsonNodeTrx#insertSubtreeAsLeftSibling(JsonParser, Commit)`, `io.sirix.api.json.JsonNodeTrx#insertSubtreeAsLeftSibling(JsonParser, Commit, CheckParentNode)`, `io.sirix.api.json.JsonNodeTrx#insertSubtreeAsLeftSibling(JsonParser, Commit, CheckParentNode, SkipRootToken)`, `io.sirix.api.json.JsonNodeTrx#insertSubtreeAsLeftSibling(JsonReader, Commit)`, `io.sirix.api.json.JsonNodeTrx#insertSubtreeAsLeftSibling(JsonReader, Commit, CheckParentNode)`, `io.sirix.api.json.JsonNodeTrx#insertSubtreeAsLeftSibling(JsonReader, Commit, CheckParentNode, SkipRootToken)`, `io.sirix.api.json.JsonNodeTrx#insertSubtreeAsRightSibling(Item, Commit)`, `io.sirix.api.json.JsonNodeTrx#insertSubtreeAsRightSibling(Item, Commit, CheckParentNode)`, `io.sirix.api.json.JsonNodeTrx#insertSubtreeAsRightSibling(Item, Commit, CheckParentNode, SkipRootToken)`, `io.sirix.api.json.JsonNodeTrx#insertSubtreeAsRightSibling(JsonParser, Commit)`, `io.sirix.api.json.JsonNodeTrx#insertSubtreeAsRightSibling(JsonParser, Commit, CheckParentNode)`, `io.sirix.api.json.JsonNodeTrx#insertSubtreeAsRightSibling(JsonParser, Commit, CheckParentNode, SkipRootToken)`, `io.sirix.api.json.JsonNodeTrx#insertSubtreeAsRightSibling(JsonReader, Commit)`, `io.sirix.api.json.JsonNodeTrx#insertSubtreeAsRightSibling(JsonReader, Commit, CheckParentNode)`, `io.sirix.api.json.JsonNodeTrx#insertSubtreeAsRightSibling(JsonReader, Commit, CheckParentNode, SkipRootToken)` |
| `io.sirix.api.json.JsonNodeTrx.LdjsonResult` | internal | stable | `io.sirix.api.json.JsonNodeTrx#insertLdjsonAsFirstChild(JsonParser, Commit)`, `io.sirix.api.json.JsonNodeTrx#insertLdjsonAsLastChild(JsonParser, Commit)` |
| `io.sirix.api.json.JsonNodeTrx.SkipRootToken` | internal | stable | `io.sirix.api.json.JsonNodeTrx#insertSubtreeAsFirstChild(Item, Commit, CheckParentNode, SkipRootToken)`, `io.sirix.api.json.JsonNodeTrx#insertSubtreeAsFirstChild(JsonParser, Commit, CheckParentNode, SkipRootToken)`, `io.sirix.api.json.JsonNodeTrx#insertSubtreeAsFirstChild(JsonReader, Commit, CheckParentNode, SkipRootToken)`, `io.sirix.api.json.JsonNodeTrx#insertSubtreeAsLastChild(Item, Commit, CheckParentNode, SkipRootToken)`, `io.sirix.api.json.JsonNodeTrx#insertSubtreeAsLastChild(JsonParser, Commit, CheckParentNode, SkipRootToken)`, `io.sirix.api.json.JsonNodeTrx#insertSubtreeAsLastChild(JsonReader, Commit, CheckParentNode, SkipRootToken)`, `io.sirix.api.json.JsonNodeTrx#insertSubtreeAsLeftSibling(Item, Commit, CheckParentNode, SkipRootToken)`, `io.sirix.api.json.JsonNodeTrx#insertSubtreeAsLeftSibling(JsonParser, Commit, CheckParentNode, SkipRootToken)`, `io.sirix.api.json.JsonNodeTrx#insertSubtreeAsLeftSibling(JsonReader, Commit, CheckParentNode, SkipRootToken)`, `io.sirix.api.json.JsonNodeTrx#insertSubtreeAsRightSibling(Item, Commit, CheckParentNode, SkipRootToken)`, `io.sirix.api.json.JsonNodeTrx#insertSubtreeAsRightSibling(JsonParser, Commit, CheckParentNode, SkipRootToken)`, `io.sirix.api.json.JsonNodeTrx#insertSubtreeAsRightSibling(JsonReader, Commit, CheckParentNode, SkipRootToken)` |
| `io.sirix.api.visitor.JsonNodeVisitor` | expert | stable | `io.sirix.api.json.JsonNodeReadOnlyTrx#acceptVisitor(JsonNodeVisitor)` |
| `io.sirix.api.visitor.VisitResult` | expert | stable | `io.sirix.api.json.JsonNodeReadOnlyTrx#acceptVisitor(JsonNodeVisitor)`, `io.sirix.api.visitor.JsonNodeVisitor#visit(ImmutableArrayNode)`, `io.sirix.api.visitor.JsonNodeVisitor#visit(ImmutableBooleanNode)`, `io.sirix.api.visitor.JsonNodeVisitor#visit(ImmutableJsonDocumentRootNode)`, `io.sirix.api.visitor.JsonNodeVisitor#visit(ImmutableNullNode)`, `io.sirix.api.visitor.JsonNodeVisitor#visit(ImmutableNumberNode)`, `io.sirix.api.visitor.JsonNodeVisitor#visit(ImmutableObjectNode)`, `io.sirix.api.visitor.JsonNodeVisitor#visit(ImmutableStringNode)`, `io.sirix.api.visitor.JsonNodeVisitor#visit(ObjectNamedArrayNode)`, `io.sirix.api.visitor.JsonNodeVisitor#visit(ObjectNamedBooleanNode)`, `io.sirix.api.visitor.JsonNodeVisitor#visit(ObjectNamedNullNode)`, `io.sirix.api.visitor.JsonNodeVisitor#visit(ObjectNamedNumberNode)`, `io.sirix.api.visitor.JsonNodeVisitor#visit(ObjectNamedObjectNode)`, `io.sirix.api.visitor.JsonNodeVisitor#visit(ObjectNamedStringNode)`, `io.sirix.api.visitor.VisitResultType`, `io.sirix.api.visitor.XmlNodeVisitor#visit(ImmutableAttributeNode)`, `io.sirix.api.visitor.XmlNodeVisitor#visit(ImmutableComment)`, `io.sirix.api.visitor.XmlNodeVisitor#visit(ImmutableElement)`, `io.sirix.api.visitor.XmlNodeVisitor#visit(ImmutableNamespace)`, `io.sirix.api.visitor.XmlNodeVisitor#visit(ImmutablePI)`, `io.sirix.api.visitor.XmlNodeVisitor#visit(ImmutableText)`, `io.sirix.api.visitor.XmlNodeVisitor#visit(ImmutableXmlDocumentRootNode)`, `io.sirix.api.xml.XmlNodeReadOnlyTrx#acceptVisitor(XmlNodeVisitor)` |
| `io.sirix.api.visitor.XmlNodeVisitor` | expert | stable | `io.sirix.api.Axis#foreach(XmlNodeVisitor)`, `io.sirix.api.xml.XmlNodeReadOnlyTrx#acceptVisitor(XmlNodeVisitor)` |
| `io.sirix.api.xml.XmlNodeTrx.Commit` | internal | stable | `io.sirix.api.xml.XmlNodeTrx#insertSubtreeAsFirstChild(XMLEventReader, Commit)`, `io.sirix.api.xml.XmlNodeTrx#insertSubtreeAsLeftSibling(XMLEventReader, Commit)`, `io.sirix.api.xml.XmlNodeTrx#insertSubtreeAsRightSibling(XMLEventReader, Commit)` |
| `io.sirix.axis.IncludeSelf` | none | expert | `io.sirix.api.Axis#includeSelf()` |
| `io.sirix.exception.SirixRuntimeException` | none | stable | `io.sirix.exception.SirixIOException`, `io.sirix.exception.SirixPreconditionFailedException`, `io.sirix.exception.SirixRevisionPrunedException`, `io.sirix.exception.SirixUsageException` |
| `io.sirix.index.path.summary.PathSummaryReader` | none | expert | `io.sirix.api.Axis#asPathSummary()` |
| `io.sirix.io.HashAlgorithm` | none | stable | `io.sirix.access.ResourceConfiguration.Builder#hashAlgorithm(HashAlgorithm)` |
| `io.sirix.node.NodeKind` | none | stable | `io.sirix.api.NodeCursor#getFirstChildKind()`, `io.sirix.api.NodeCursor#getKind()`, `io.sirix.api.NodeCursor#getLastChildKind()`, `io.sirix.api.NodeCursor#getLeftSiblingKind()`, `io.sirix.api.NodeCursor#getParentKind()`, `io.sirix.api.NodeCursor#getRightSiblingKind()` |
| `io.sirix.node.SirixDeweyID` | none | stable | `io.sirix.api.json.JsonNodeReadOnlyTrx#getUpdateOperationsInSubtreeOfNode(SirixDeweyID, long)` |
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
| `io.sirix.node.json.ObjectNamedArrayNode` | none | expert | `io.sirix.api.visitor.JsonNodeVisitor#visit(ObjectNamedArrayNode)` |
| `io.sirix.node.json.ObjectNamedBooleanNode` | none | expert | `io.sirix.api.visitor.JsonNodeVisitor#visit(ObjectNamedBooleanNode)` |
| `io.sirix.node.json.ObjectNamedNullNode` | none | expert | `io.sirix.api.visitor.JsonNodeVisitor#visit(ObjectNamedNullNode)` |
| `io.sirix.node.json.ObjectNamedNumberNode` | none | expert | `io.sirix.api.visitor.JsonNodeVisitor#visit(ObjectNamedNumberNode)` |
| `io.sirix.node.json.ObjectNamedObjectNode` | none | expert | `io.sirix.api.visitor.JsonNodeVisitor#visit(ObjectNamedObjectNode)` |
| `io.sirix.node.json.ObjectNamedStringNode` | none | expert | `io.sirix.api.visitor.JsonNodeVisitor#visit(ObjectNamedStringNode)` |
| `io.sirix.query.json.JsonDBItem` | none | stable | `io.sirix.query.json.JsonDBCollection`, `io.sirix.query.json.JsonDBCollection#add(String, JsonReader)`, `io.sirix.query.json.JsonDBCollection#add(String, JsonReader, Object)` |
| `io.sirix.query.json.ProjectionSpec` | none | stable | `io.sirix.query.json.BasicJsonDBStore#create(String, String, JsonParser, ProjectionSpec)`, `io.sirix.query.json.BasicJsonDBStore#create(String, String, JsonParser, ProjectionSpec, boolean)`, `io.sirix.query.json.BasicJsonDBStore#create(String, String, JsonReader, ProjectionSpec)` |
| `io.sirix.query.node.XmlDBNode` | none | stable | `io.sirix.query.node.XmlDBCollection`, `io.sirix.query.node.XmlDBCollection#add(NodeSubtreeParser)`, `io.sirix.query.node.XmlDBCollection#add(String, NodeSubtreeParser)`, `io.sirix.query.node.XmlDBCollection#add(String, NodeSubtreeParser, String, Instant)`, `io.sirix.query.node.XmlDBCollection#getDocument()`, `io.sirix.query.node.XmlDBCollection#getDocument(Instant)`, `io.sirix.query.node.XmlDBCollection#getDocument(String)`, `io.sirix.query.node.XmlDBCollection#getDocument(String, Instant)`, `io.sirix.query.node.XmlDBCollection#getDocument(String, int)`, `io.sirix.query.node.XmlDBCollection#getDocument(int)`, `io.sirix.query.node.XmlDBCollection#getDocuments()` |
| `io.sirix.query.node.XmlStoreOptions` | none | undecided | `io.sirix.query.node.BasicXmlDBStore#create(String, Stream, XmlStoreOptions)`, `io.sirix.query.node.BasicXmlDBStore#create(String, String, NodeSubtreeParser, XmlStoreOptions)`, `io.sirix.query.node.XmlDBCollection#addAll(List, XmlStoreOptions)`, `io.sirix.query.node.XmlDBCollection#importResource(String, NodeSubtreeParser, XmlStoreOptions)`, `io.sirix.query.node.XmlDBStore#create(String, Stream, XmlStoreOptions)`, `io.sirix.query.node.XmlDBStore#create(String, String, NodeSubtreeParser, XmlStoreOptions)` |
| `io.sirix.service.InsertPosition` | none | stable | `io.sirix.api.json.JsonNodeTrx#copyNodeWithKey(JsonNodeReadOnlyTrx, InsertPosition)` |
| `io.sirix.settings.RegionCompressionType` | none | stable | `io.sirix.access.ResourceConfiguration.Builder#regionCompressionType(RegionCompressionType)` |
| `io.sirix.settings.StringCompressionType` | none | stable | `io.sirix.access.ResourceConfiguration.Builder#stringCompressionType(StringCompressionType)` |

### Library types

- `com.fasterxml.jackson.core.JsonParser`
- `com.google.gson.JsonObject`
- `com.google.gson.stream.JsonReader`
- `io.brackit.query.QueryContext`
- `io.brackit.query.QueryException`
- `io.brackit.query.atomic.AnyURI`
- `io.brackit.query.atomic.DTD`
- `io.brackit.query.atomic.Date`
- `io.brackit.query.atomic.DateTime`
- `io.brackit.query.atomic.QNm`
- `io.brackit.query.atomic.Str`
- `io.brackit.query.atomic.Time`
- `io.brackit.query.compiler.CompileChain`
- `io.brackit.query.jdm.Item`
- `io.brackit.query.jdm.Sequence`
- `io.brackit.query.jdm.Stream`
- `io.brackit.query.jdm.json.JsonCollection`
- `io.brackit.query.jdm.json.JsonStore`
- `io.brackit.query.jdm.json.Object`
- `io.brackit.query.jdm.json.TemporalJsonCollection`
- `io.brackit.query.jdm.node.AbstractTemporalNode`
- `io.brackit.query.jdm.node.Node`
- `io.brackit.query.jdm.node.NodeCollection`
- `io.brackit.query.jdm.node.NodeStore`
- `io.brackit.query.jdm.node.TemporalNodeCollection`
- `io.brackit.query.jdm.type.ItemType`
- `io.brackit.query.module.Module`
- `io.brackit.query.node.parser.NodeSubtreeParser`
- `it.unimi.dsi.fastutil.longs.LongIterable`
- `it.unimi.dsi.fastutil.longs.LongIterator`
- `javax.xml.stream.XMLEventReader`

### JDK types

- `java.io.Serializable`
- `java.lang.AutoCloseable`
- `java.lang.Long`
- `java.lang.Number`
- `java.lang.Object`
- `java.lang.Runnable`
- `java.lang.RuntimeException`
- `java.lang.String`
- `java.lang.StringBuilder`
- `java.lang.Throwable`
- `java.lang.UnsupportedOperationException`
- `java.nio.file.Path`
- `java.time.Instant`
- `java.util.List`
- `java.util.Optional`
- `java.util.Set`
- `java.util.UUID`
- `java.util.concurrent.TimeUnit`

## Public types in no tier (JAPI-115)

### Package io.sirix.access

Import package: holds a listed type.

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
- `io.sirix.access.ReadTransactionScope`
- `io.sirix.access.ReadTransactionScope.Participant`
- `io.sirix.access.ReplacementNames`
- `io.sirix.access.ResourceAccessScope`
- `io.sirix.access.ResourceAccessScope.Policy`
- `io.sirix.access.ResourceSessionFactory`
- `io.sirix.access.ResourceStore`
- `io.sirix.access.ResourceStoreImpl`
- `io.sirix.access.Utils`
- `io.sirix.access.ValidTimeConfig`
- `io.sirix.access.WriteLocksRegistry`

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
- `io.sirix.access.trx.node.CommitCredentials`
- `io.sirix.access.trx.node.DescendantCountDiagnostics`
- `io.sirix.access.trx.node.DescendantCountMaintenance`
- `io.sirix.access.trx.node.DescendantCountMaintenance.Listener`
- `io.sirix.access.trx.node.DescendantCountSupport`
- `io.sirix.access.trx.node.ForwardingNodeReadOnlyTrx`
- `io.sirix.access.trx.node.IndexController`
- `io.sirix.access.trx.node.IndexController.ChangeType`
- `io.sirix.access.trx.node.InternalNodeReadOnlyTrx`
- `io.sirix.access.trx.node.InternalNodeTrx`
- `io.sirix.access.trx.node.InternalResourceSession`
- `io.sirix.access.trx.node.InternalResourceSession.Abort`
- `io.sirix.access.trx.node.NodeFactory`
- `io.sirix.access.trx.node.NodeRevisions`
- `io.sirix.access.trx.node.PotentialLock`
- `io.sirix.access.trx.node.RecordToRevisionsIndex`
- `io.sirix.access.trx.node.Restore`
- `io.sirix.access.trx.node.SharedTrxKey`
- `io.sirix.access.trx.node.TransactionExecutionLock`

### Package io.sirix.access.trx.node.json.objectvalue

Import package: CreateVersionedJsonResource and JsonDocumentCreator in sirix-examples.

- `io.sirix.access.trx.node.json.objectvalue.ArrayValue`
- `io.sirix.access.trx.node.json.objectvalue.BooleanValue`
- `io.sirix.access.trx.node.json.objectvalue.ByteStringValue`
- `io.sirix.access.trx.node.json.objectvalue.NullValue`
- `io.sirix.access.trx.node.json.objectvalue.NumberValue`
- `io.sirix.access.trx.node.json.objectvalue.ObjectRecordValue`
- `io.sirix.access.trx.node.json.objectvalue.ObjectValue`
- `io.sirix.access.trx.node.json.objectvalue.PrimitiveNumberValue`
- `io.sirix.access.trx.node.json.objectvalue.StringValue`

### Package io.sirix.api

Import package: holds a listed type.

- `io.sirix.api.ResourceReplacement`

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
- `io.sirix.axis.temporal.LastAxis`
- `io.sirix.axis.temporal.NextAxis`
- `io.sirix.axis.temporal.PastAxis`
- `io.sirix.axis.temporal.PrefetchedAllTimeAxis`
- `io.sirix.axis.temporal.PrefetchedFutureAxis`
- `io.sirix.axis.temporal.PrefetchedPastAxis`
- `io.sirix.axis.temporal.PreviousAxis`
- `io.sirix.axis.temporal.RecordRevisionsLookup`

### Package io.sirix.axis.visitor

Import package: CreateVersionedXmlResourceAndQuery in sirix-examples.

- `io.sirix.axis.visitor.DeleteFMSEVisitor`
- `io.sirix.axis.visitor.DeleteJsonFMSEVisitor`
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

- `io.sirix.exception.SirixCorruptionException`
- `io.sirix.exception.SirixDatabaseLockException`
- `io.sirix.exception.SirixLeafRetiredException`
- `io.sirix.exception.SirixRuntimeException`
- `io.sirix.exception.SirixThreadedException`
- `io.sirix.exception.SirixXPathException`
- `io.sirix.exception.TransactionCommitException`
- `io.sirix.exception.TransactionCommitException.Outcome`
- `io.sirix.exception.UnsupportedFormatVersionException`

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
- `io.sirix.index.ProjectionSortedSpec`
- `io.sirix.index.SearchMode`

### Package io.sirix.io

Import package: holds a listed type.

- `io.sirix.io.AbstractForwardingReader`
- `io.sirix.io.AbstractReader`
- `io.sirix.io.DurableFiles`
- `io.sirix.io.DurableFiles.BarrierObserver`
- `io.sirix.io.DurableFiles.Observation`
- `io.sirix.io.HashAccesses`
- `io.sirix.io.HashAlgorithm`
- `io.sirix.io.IOStorage`
- `io.sirix.io.InterruptedFirstCommitRecovery`
- `io.sirix.io.InterruptedFirstCommitRecovery.ReaderAndUberPage`
- `io.sirix.io.InterruptedFirstCommitRecovery.StorageAndUberPage`
- `io.sirix.io.Key`
- `io.sirix.io.PageHasher`
- `io.sirix.io.PerResourceRevisionFileDataCache`
- `io.sirix.io.Reader`
- `io.sirix.io.ResourceFormatCompatibility`
- `io.sirix.io.ResourceFormatCompatibility.Proof`
- `io.sirix.io.RevisionFileData`
- `io.sirix.io.RevisionFileDataCacheKey`
- `io.sirix.io.RevisionIndex`
- `io.sirix.io.RevisionIndexHolder`
- `io.sirix.io.RevisionRecordDurability`
- `io.sirix.io.SharedArenas`
- `io.sirix.io.SharedArenas.Strategy`
- `io.sirix.io.StorageProvider`
- `io.sirix.io.StorageProviders`
- `io.sirix.io.Superblock`
- `io.sirix.io.SuperblockValidator`
- `io.sirix.io.Writer`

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
- `io.sirix.query.DerivedAggregateCatchUp`
- `io.sirix.query.FailedLookupCleanup`
- `io.sirix.query.JsonDBSerializer`
- `io.sirix.query.Main`
- `io.sirix.query.MutationAuthorization`
- `io.sirix.query.MutationAuthorizer`
- `io.sirix.query.SirixStringSerializer`
- `io.sirix.query.StoreDatabasePaths`
- `io.sirix.query.StructuredDBItem`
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
- `io.sirix.query.json.JsonDBItem`
- `io.sirix.query.json.JsonDBObject`
- `io.sirix.query.json.JsonItemFactory`
- `io.sirix.query.json.JsonItemIterator`
- `io.sirix.query.json.JsonObjectKeyDBArray`
- `io.sirix.query.json.JsonObjectValueDBArray`
- `io.sirix.query.json.JsonScanAxisFactory`
- `io.sirix.query.json.JsonScanAxisFactory.Factory`
- `io.sirix.query.json.NameIndexes`
- `io.sirix.query.json.NumericJsonDBItem`
- `io.sirix.query.json.Options`
- `io.sirix.query.json.PrefetchingChildAxis`
- `io.sirix.query.json.ProjectionSpec`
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
- `io.sirix.query.node.XmlDBNode`
- `io.sirix.query.node.XmlStoreOptions`

### Package io.sirix.service

Import package: XmlDocumentCreator in sirix-examples.

- `io.sirix.service.AbstractSerializer`
- `io.sirix.service.InsertPosition`
- `io.sirix.service.ShredderCommit`

### Package io.sirix.service.json

Import package: holds a listed type.

- `io.sirix.service.json.JsonNumber`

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
- `io.sirix.service.xml.shredder.WikipediaImport`
- `io.sirix.service.xml.shredder.WikipediaImport.DateBy`
- `io.sirix.service.xml.shredder.XMLUpdateShredder`
- `io.sirix.service.xml.shredder.XmlShredder`
- `io.sirix.service.xml.shredder.XmlShredder.Builder`

### Package io.sirix.settings

Import package: holds a listed type.

- `io.sirix.settings.CharsForSerializing`
- `io.sirix.settings.Constants`
- `io.sirix.settings.DiagnosticSettings`
- `io.sirix.settings.Fixed`
- `io.sirix.settings.RegionCompressionType`
- `io.sirix.settings.StringCompressionType`

<!-- END GENERATED -->

## Required API additions not present at this baseline

JAPI-106 requires a normal revision-N success receipt, CommitOutcomeUnknownException
for uncertain durability, and the recovered N-present/N-absent result. These
are decided behavior/name requirements, not existing compiled declarations. Listener
resume/replay APIs are deferred under [TXN-805](TXN-transactions-durability.md#txn-805--revision-token-replay-and-bounded-queue). The
current writer-returning commit signatures above must be reconciled with the receipt
contract before freezing. Exact fields/method descriptors remain implementation work.
FMT-402/VER-205 also require queryable original timestamp metadata for adjusted imported
revisions; the exact metadata field/accessor is pending and belongs to stable history APIs.
JAPI-111/TXN-311's conditional-write check is recorded above: `NodeTrx.checkPrecondition`, the
value type `WritePrecondition` with its target kinds and insertion sides, and
`SirixPreconditionFailedException` with its failing kind. All three belong to the stable transaction core.
The new commit-outcome API belongs to the stable transaction core; listener registration
and callback signatures belong to the labelled expert extension tier.

## Freeze completion and verification (JAPI-101, JAPI-110)

- Give every `undecided` declaration a tier, and every engine type that a stable signature
  exposes, both listed above. Do not silently promote storage or serialization methods or
  entire packages.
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
