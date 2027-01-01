package io.sirix.query.json;

import com.fasterxml.jackson.core.JsonParser;
import com.google.gson.stream.JsonReader;
import io.brackit.query.atomic.QNm;
import io.brackit.query.atomic.Str;
import io.brackit.query.jdm.DocumentException;
import io.brackit.query.jdm.Sequence;
import io.brackit.query.jdm.Stream;
import io.brackit.query.jdm.json.Object;
import io.brackit.query.jsonitem.object.ArrayObject;
import io.brackit.query.util.io.URIHandler;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.ResourceAccessScope;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.ReplacementNames;
import io.sirix.query.CreationRollback;
import io.sirix.query.DocumentFailures;
import io.sirix.query.ImplicitRevisionResolver;
import io.sirix.query.MutationAuthorization;
import io.sirix.query.NewDatabase;
import io.sirix.query.ResourceAdditions;
import io.sirix.query.WriterRelease;
import io.sirix.access.Databases;
import io.sirix.access.MutationGate;
import io.sirix.access.trx.node.AfterCommitState;
import io.sirix.access.trx.node.DescendantCountSupport;
import io.sirix.access.trx.node.HashType;
import io.sirix.access.trx.node.json.JsonIndexController;
import io.sirix.access.trx.node.json.ParallelBulkJsonImporter;
import io.sirix.api.Database;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.exception.CommitOutcomeUnknownException;
import io.sirix.exception.SirixException;
import io.sirix.exception.SirixRuntimeException;
import io.sirix.index.IndexDef;
import io.sirix.index.projection.ProjectionBulkLoad;
import io.sirix.io.StorageType;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.service.json.shredder.WaitingJsonReader;
import io.sirix.service.json.shredder.ParallelJsonShredder;
import io.sirix.query.compiler.optimizer.stats.StatisticsCatalog;
import io.sirix.settings.VersioningType;
import io.sirix.utils.OS;
import io.sirix.utils.Utf8;
import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.io.InputStream;
import java.io.Reader;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.Callable;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Predicate;
import java.util.function.Supplier;

import static java.util.Objects.requireNonNull;
import static io.sirix.query.StoreDatabasePaths.directoryOf;
import static io.sirix.query.StoreDatabasePaths.resolveForCreate;

/**
 * Database storage.
 *
 * @author Johannes Lichtenberger
 */
public final class BasicJsonDBStore implements JsonDBStore {

  @FunctionalInterface
  private interface InitialJsonLoader {
    void load(JsonNodeTrx wtx);
  }

  private static final Logger LOGGER = LoggerFactory.getLogger(BasicJsonDBStore.class);

  /**
   * User home directory.
   */
  private static final String USER_HOME = System.getProperty("user.home");

  /**
   * Storage for databases: Sirix data in home directory.
   */
  private static final Path LOCATION = Paths.get(USER_HOME, "sirix-data");

  /**
   * {@link Set} of databases.
   */
  private final Set<Database<JsonResourceSession>> databases;

  /**
   * Mapping sirix databases to collections.
   */
  private final ConcurrentMap<Database<JsonResourceSession>, JsonDBCollection> collections;

  private static final boolean REGISTRY_DIAGNOSTICS = Boolean.getBoolean("sirix.json.registryDiag");
  private final AtomicInteger nonStockCollections = new AtomicInteger();
  // Non-null exactly when REGISTRY_DIAGNOSTICS is enabled; both counter users check that gate.
  private final @Nullable AtomicLong collectionClassifications = REGISTRY_DIAGNOSTICS
      ? new AtomicLong()
      : null;

  private record CollectionPath(String name, Path path) {
  }

  private final Set<CollectionPath> collectionPaths;

  /**
   * Tracks resource sessions that have been used for write operations. These sessions may have open
   * write transactions that need to be closed.
   */
  private final Set<JsonResourceSession> sessionsWithWriteTrx;

  /**
   * {@link StorageType} instance.
   */
  private final StorageType storageType;

  /**
   * Use the asynchronous background pre-flush ({@link AfterCommitState#KEEP_OPEN_ASYNC_FLUSH}) for
   * bulk imports instead of synchronous intermediate auto-commits. Default {@code true}: imports
   * produce ONE semantically meaningful revision ("dataset imported") instead of parser-progress
   * checkpoint revisions, with the leaf I/O overlapped with parsing and memory still bounded by the
   * flush threshold. Applies with the FILE_CHANNEL and MEMORY_MAPPED backends (both append through
   * the same file-channel writer); any other backend falls back to synchronous auto-commits.
   */
  private final boolean useAsyncFlushForImports;

  /**
   * The location to store created collections/databases.
   */
  private final Path location;

  /**
   * Determines if a path summary should be built for resources.
   */
  private final boolean buildPathSummary;

  /**
   * Determines if per-path value statistics (count, sum, min, max, HLL) should be maintained on
   * PathSummary nodes for this store's resources. Requires {@link #buildPathSummary} to be
   * {@code true}.
   */
  private final boolean buildPathStatistics;

  /**
   * Determines if DeweyIDs should be generated for resources.
   */
  private final boolean useDeweyIDs;

  /**
   * Determines the hash type to use; see {@link ResourceConfiguration#DEFAULT_HASH_TYPE} for the
   * default.
   */
  private final HashType hashType;

  /** Whether resources this store creates store descendant counts (CONF-110). */
  private final boolean descendantCounts;

  /**
   * Determines the versioning type.
   */
  private final VersioningType versioningType;

  /** QRY-801: the revision a selection reads when the query names none. */
  private final ImplicitRevisionResolver implicitRevisions;

  /**
   * Number of nodes before an auto-commit is issued during an import of an XML document.
   */
  private final int numberOfNodesBeforeAutoCommit;

  /**
   * Whether the record-to-revisions index should be maintained. Off by default on this builder — it
   * writes one index entry per insert and is only needed for cross-revision record history lookups.
   */
  private final boolean storeNodeHistory;

  /**
   * Get a new builder instance.
   */
  public static Builder newBuilder() {
    return new Builder();
  }

  /**
   * Builder setting up the store.
   */
  @SuppressWarnings("unused")
  public static class Builder {
    /**
     * Storage type.
     */
    private ImplicitRevisionResolver implicitRevisions = ImplicitRevisionResolver.MOST_RECENT;

    private StorageType storageType = System.getProperty("storageType") != null
        ? StorageType.fromString(System.getProperty("storageType"))
        : OS.isWindows()
            ? StorageType.FILE_CHANNEL
            : OS.is64Bit()
                ? StorageType.MEMORY_MAPPED
                : StorageType.FILE_CHANNEL;

    /**
     * The location to store created collections/databases.
     */
    private Path location = System.getProperty("dbLocation") != null
        ? Path.of(System.getProperty("dbLocation"))
        : LOCATION;

    /**
     * Determines if a path summary should be build for resources.
     */
    private boolean buildPathSummary =
        System.getProperty("buildPathSummary") == null || Boolean.parseBoolean(System.getProperty("buildPathSummary"));

    /**
     * Determines if per-path value statistics (count, sum, min, max, HLL) should be maintained on
     * PathSummary nodes. Requires {@link #buildPathSummary} to be {@code true}, which it is by default.
     *
     * <p>
     * ON by default. Query-serving restrictions are documented in {@code docs/KNOWN_LIMITATIONS.md},
     * under "Vectorized executor (analytical fast paths)".
     *
     * <p>
     * Turn off with {@code -DbuildPathStatistics=false} on write-dominated workloads, where the
     * per-insert maintenance is not repaid.
     */
    private boolean buildPathStatistics = System.getProperty("buildPathStatistics") == null
        || Boolean.parseBoolean(System.getProperty("buildPathStatistics"));

    /**
     * Whether a caller actually ASKED for path statistics, as opposed to inheriting the default above.
     * Statistics cannot exist without a path summary — {@code ResourceConfiguration.Builder} rejects
     * that combination — so a defaulted {@code true} has to follow {@link #buildPathSummary} down
     * rather than turn {@code buildPathSummary(false)} into an {@code IllegalStateException} on every
     * resource creation. An EXPLICIT {@code buildPathStatistics(true)} still reaches that check and
     * still throws, because there the caller asked for something impossible and should be told.
     */
    private boolean pathStatisticsRequested;

    /**
     * Determines if DeweyIDs should be generated for resources.
     */
    private boolean useDeweyIDs =
        System.getProperty("useDeweyIDs") != null && Boolean.parseBoolean(System.getProperty("useDeweyIDs"));

    /**
     * Determines the hash type to use for resources this store creates. Defaults to
     * {@link ResourceConfiguration#DEFAULT_HASH_TYPE} ({@link HashType#NONE} unless overridden with
     * {@code -Dsirix.hashType}), so node hashing is an explicit choice here as well — see that field
     * for why hashes are off by default. The {@code -DhashType} property keeps overriding it for this
     * store only. Both properties accept only NONE and ROLLING (CONF-111): an unsupported value in
     * either one fails the builder, even where the other property would have decided the kind.
     */
    private HashType hashType = processHashType();

    /**
     * The hash kind the process properties select. The engine default is read first, so an unsupported
     * {@code sirix.hashType} is refused here, before this store creates a database, instead of when the
     * first resource configuration is built.
     */
    private static HashType processHashType() {
      final HashType engineDefault = ResourceConfiguration.DEFAULT_HASH_TYPE;
      final String override = System.getProperty("hashType");
      return override == null
          ? engineDefault
          : HashType.fromString(override);
    }

    /**
     * Whether resources this store creates store descendant counts (CONF-110). The default is true and
     * no process property selects another value.
     */
    private boolean descendantCounts = true;

    /**
     * Determines the versioning type.
     */
    private VersioningType versioningType = System.getProperty("versioningType") != null
        ? VersioningType.fromString(System.getProperty("versioningType"))
        : VersioningType.SLIDING_SNAPSHOT;

    /**
     * Number of nodes before an auto-commit is issued during an import of an XML document.
     */
    private int numberOfNodesBeforeAutoCommit = System.getProperty("numberOfNodesBeforeAutoCommit") != null
        ? Integer.parseInt(System.getProperty("numberOfNodesBeforeAutoCommit"))
        : 262_144 << 2;

    /** See {@link BasicJsonDBStore#useAsyncFlushForImports}. */
    private boolean useAsyncFlushForImports = System.getProperty("sirix.import.asyncFlush") == null
        || Boolean.parseBoolean(System.getProperty("sirix.import.asyncFlush"));

    /**
     * Whether the record-to-revisions index is maintained on insert. Default matches
     * ResourceConfiguration's default ({@code true}) but is overridable via
     * {@code -DstoreNodeHistory=false} for write-heavy, single-revision workloads that don't need
     * cross-revision record history lookups.
     */
    private boolean storeNodeHistory =
        System.getProperty("storeNodeHistory") == null || Boolean.parseBoolean(System.getProperty("storeNodeHistory"));

    /**
     * Toggle the record-to-revisions index. Default true.
     *
     * @param storeNodeHistory {@code true} to enable, {@code false} to skip the per-insert index entry
     * @return this builder instance
     */
    public Builder storeNodeHistory(final boolean storeNodeHistory) {
      this.storeNodeHistory = storeNodeHistory;
      return this;
    }

    /**
     * Set the storage type (default: file backend).
     *
     * @param storageType storage type
     * @return this builder instance
     */
    public Builder storageType(final StorageType storageType) {
      this.storageType = requireNonNull(storageType);
      return this;
    }

    /**
     * Set if path summaries should be build for resources.
     *
     * @param buildPathSummary {@code true} if path summaries should be build, {@code false} otherwise
     * @return this builder instance
     */
    public Builder buildPathSummary(final boolean buildPathSummary) {
      this.buildPathSummary = buildPathSummary;
      return this;
    }

    /**
     * Set whether per-path value statistics should be maintained on PathSummary nodes, at the cost of
     * some write-path overhead. Requires {@link #buildPathSummary(boolean)} to be {@code true}.
     *
     * @param buildPathStatistics {@code true} to enable per-path statistics
     * @return this builder instance
     */
    public Builder buildPathStatistics(final boolean buildPathStatistics) {
      this.buildPathStatistics = buildPathStatistics;
      this.pathStatisticsRequested = buildPathStatistics;
      return this;
    }

    /**
     * The effective statistics setting: what was asked for, clamped by what the path summary makes
     * possible. Only a DEFAULTED {@code true} is clamped.
     */
    private boolean effectiveBuildPathStatistics() {
      return buildPathStatistics && (buildPathSummary || pathStatisticsRequested);
    }

    /**
     * Determines Dewey-IDs should be generated for resources.
     *
     * @param storeDeweyIDs {@code true} if dewey-IDs should be generated, {@code false} otherwise
     * @return this builder instance
     */
    public Builder storeDeweyIds(final boolean storeDeweyIDs) {
      this.useDeweyIDs = storeDeweyIDs;
      return this;
    }

    /**
     * Set the location where to store the created databases/collections.
     *
     * @param location the location
     * @return this builder instance
     */
    public Builder location(final Path location) {
      this.location = requireNonNull(location);
      return this;
    }

    /**
     * Determines the hash type to use; see {@link ResourceConfiguration#DEFAULT_HASH_TYPE} for the
     * default.
     *
     * @param hashType the hash type
     * @return this builder instance
     */
    public Builder hashType(final HashType hashType) {
      this.hashType = requireNonNull(hashType);
      return this;
    }

    /**
     * Sets whether resources this store creates store descendant counts (CONF-110). The default is
     * true. Node hashes require counts: {@link #build()} refuses {@code false} together with
     * {@link HashType#ROLLING}.
     *
     * @param descendantCounts {@code true} to store descendant counts
     * @return this builder instance
     */
    public Builder descendantCounts(final boolean descendantCounts) {
      this.descendantCounts = descendantCounts;
      return this;
    }

    /**
     * Sets the versioning type of the storage.
     *
     * @param versioningType the versioning type to set
     * @return this builder instance
     */
    public Builder versioningType(final VersioningType versioningType) {
      this.versioningType = versioningType;
      return this;
    }

    /**
     * Number of nodes, before the write trx is internally committed during an import of a file.
     *
     * @param numberOfNodesBeforeAutoCommit number of nodes to insert before an auto-commit is issued
     * @return this builder instance
     */
    public Builder numberOfNodesBeforeAutoCommit(final int numberOfNodesBeforeAutoCommit) {
      if (numberOfNodesBeforeAutoCommit <= 0) {
        throw new IllegalArgumentException("Must be > 0!");
      }
      this.numberOfNodesBeforeAutoCommit = numberOfNodesBeforeAutoCommit;
      return this;
    }

    /**
     * Whether bulk imports use the asynchronous background pre-flush (default) or synchronous
     * intermediate auto-commits (one revision per threshold crossing). Synchronous auto-commits give
     * durable checkpoints during the import at the cost of commit barriers on the import path and
     * parser-progress revisions in the history. An import into a resource that exists publishes one
     * revision either way ({@code spec: TXN-407} clause 3).
     *
     * @param useAsyncFlushForImports {@code false} to restore synchronous intermediate commits
     * @return this builder instance
     */
    public Builder useAsyncFlushForImports(final boolean useAsyncFlushForImports) {
      this.useAsyncFlushForImports = useAsyncFlushForImports;
      return this;
    }

    /**
     * The revision a selection reads when the query names none (QRY-801). Default: the most recent
     * revision.
     *
     * @param implicitRevisions the resolver every implicit selection of this store's queries asks
     * @return this builder instance
     */
    public Builder implicitRevisions(final ImplicitRevisionResolver implicitRevisions) {
      this.implicitRevisions = requireNonNull(implicitRevisions);
      return this;
    }

    /**
     * Create a new {@link BasicJsonDBStore} instance
     *
     * @return new {@link BasicJsonDBStore} instance
     */
    public BasicJsonDBStore build() {
      // CONF-110: refused here, before this store can create anything.
      DescendantCountSupport.requireCountsWithHashes(hashType, descendantCounts);
      return new BasicJsonDBStore(this);
    }
  }

  /**
   * Private constructor.
   *
   * @param builder builder instance
   */
  private BasicJsonDBStore(final Builder builder) {
    databases = Collections.synchronizedSet(new HashSet<>());
    collections = new ConcurrentHashMap<>();
    collectionPaths = ConcurrentHashMap.newKeySet();
    sessionsWithWriteTrx = Collections.synchronizedSet(new HashSet<>());
    storageType = builder.storageType;
    location = builder.location;
    buildPathSummary = builder.buildPathSummary;
    buildPathStatistics = builder.effectiveBuildPathStatistics();
    useDeweyIDs = builder.useDeweyIDs;
    hashType = builder.hashType;
    descendantCounts = builder.descendantCounts;
    versioningType = builder.versioningType;
    numberOfNodesBeforeAutoCommit = builder.numberOfNodesBeforeAutoCommit;
    storeNodeHistory = builder.storeNodeHistory;
    useAsyncFlushForImports = builder.useAsyncFlushForImports;
    implicitRevisions = builder.implicitRevisions;
  }

  @Override
  public ImplicitRevisionResolver implicitRevisions() {
    return implicitRevisions;
  }

  /**
   * Get the location of the generated collections/databases.
   */
  public Path getLocation() {
    return location;
  }

  public boolean hasOnlyStockCollections() {
    return nonStockCollections.get() == 0;
  }

  @SuppressWarnings("NullAway")
  public long getCollectionClassificationCount() {
    if (!REGISTRY_DIAGNOSTICS) {
      throw new IllegalStateException("Collection classification diagnostics require sirix.json.registryDiag");
    }
    return collectionClassifications.get();
  }

  @SuppressWarnings("NullAway")
  private boolean stockCollection(final JsonDBCollection collection) {
    if (REGISTRY_DIAGNOSTICS) {
      collectionClassifications.incrementAndGet();
    }
    return collection instanceof JsonDBCollectionImpl;
  }

  /**
   * Begin the write transaction for an ordinary bulk import: asynchronous background pre-flush when
   * enabled and supported (FILE_CHANNEL or MEMORY_MAPPED — see the guard in {@code beginNodeTrx}),
   * otherwise classic synchronous intermediate auto-commits. Both bound memory by
   * {@code numberOfNodesBeforeAutoCommit}; the async variant overlaps leaf I/O with parsing and
   * produces a single import revision instead of parser-progress checkpoints.
   *
   * <p>
   * The decision reads the RESOURCE's configured storage type, not this store's default — per-call
   * options may override the backend, and the fallback contract is "unsupported backend → synchronous
   * auto-commits", never a failed import.
   * </p>
   *
   * <p>
   * Staged replacements follow
   * {@code docs/STORE_LOAD_FUNCTIONS_SPEC.md#replace-replace-resource-and-replace-resource-from}
   * instead, to avoid publishing parser-progress revisions as part of the new history.
   * </p>
   */
  @Override
  public JsonNodeTrx beginImportTrx(final JsonResourceSession resourceSession) {
    if (ReplacementNames.isStagedName(resourceSession.getResourceConfig().getName())) {
      return resourceSession.beginNodeTrx();
    }
    if (useAsyncFlushForImports
        && ResourceAdditions.hasStorageEpochs(resourceSession.getResourceConfig().getStorageType())) {
      return resourceSession.beginNodeTrx(numberOfNodesBeforeAutoCommit, AfterCommitState.KEEP_OPEN_ASYNC_FLUSH);
    }
    return resourceSession.beginNodeTrx(numberOfNodesBeforeAutoCommit);
  }

  @Override
  public Options options() {
    return new Options(null, null, false, buildPathSummary, buildPathStatistics, storageType, useDeweyIDs, hashType,
        descendantCounts, versioningType, numberOfNodesBeforeAutoCommit, storeNodeHistory, null, true, List.of());
  }

  @Override
  public JsonDBCollection lookup(final String name) {
    final Path dbPath = databasePath(name);
    if (Databases.existsDatabase(dbPath)) {
      try {
        for (final var collection : collections.values()) {
          final var database = collection.getDatabase();
          if (collection.getName().equals(name) && database.isOpen() && databases.contains(database)
              && database.getDatabaseConfig().getDatabaseFile().equals(dbPath)) {
            return collection;
          }
        }

        final var database = Databases.openJsonDatabase(dbPath);
        databases.add(database);
        final JsonDBCollection collection = new JsonDBCollectionImpl(name, database, this);
        addDatabase(collection, database);
        return collection;
      } catch (final SirixRuntimeException e) {
        // The failure itself is the cause: its words name the owner of a held database, and a commit
        // whose outcome is unknown stays visible (spec: TXN-705).
        throw new DocumentException(e, "%s", e.getMessage());
      }
    }
    return null;
  }

  @Override
  public JsonDBCollection create(final String name) {
    final DatabaseConfiguration dbConf = new DatabaseConfiguration(resolveForCreate(directoryOf(location, name)));
    try (var gate = MutationGate.acquireDatabase(dbConf.getDatabaseFile());
        final var created = createNew(name, dbConf, new CreationRollback(name))) {
      final JsonDBCollection collection = new JsonDBCollectionImpl(name, created.database(), this);
      addDatabase(collection, created.database());
      return created.keep(collection);
    } catch (final SirixRuntimeException e) {
      throw new DocumentException(e, "Could not create document with name %s", name);
    }
  }

  @Override
  public JsonDBCollection create(final String collName, final Path path) {
    return create(collName, null, path);
  }

  @Override
  public JsonDBCollection create(String collName, Path path, Object options) {
    return createCollectionWithLoader(collName, null, fileLoader(path), options, null);
  }

  @Override
  public JsonDBCollection create(String collName, String json) {
    return create(collName, null, json);
  }

  @Override
  public JsonDBCollection create(String collName, String json, Object options) {
    if (json == null) {
      return createCollection(collName, null, null, options);
    }
    return createCollection(collName, null, JsonShredder.createStringReader(json), options);
  }

  @Override
  public JsonDBCollection create(String collName, String optResName, String json) {
    final var options = new ArrayObject(new QNm[0], new Sequence[0]);
    if (json == null) {
      return createCollection(collName, optResName, null, options);
    }
    return createCollection(collName, optResName, JsonShredder.createStringReader(json), options);
  }

  @Override
  public JsonDBCollection create(String collName, String optResName, String json, Object options) {
    if (json == null) {
      return createCollection(collName, optResName, null, options);
    }
    return createCollection(collName, optResName, JsonShredder.createStringReader(json), options);
  }

  @Override
  public JsonDBCollection create(final String collName, final String optResName, final Path path) {
    final var options = new ArrayObject(new QNm[0], new Sequence[0]);
    return createCollectionWithLoader(collName, optResName, fileLoader(path), options, null);
  }

  @Override
  public JsonDBCollection create(final String collName, final String optResName, final Path path, Object options) {
    return createCollectionWithLoader(collName, optResName, fileLoader(path), options, null);
  }

  /** Loads a file, which it opens only once the database is this call's to fill. */
  private static InitialJsonLoader fileLoader(final Path path) {
    requireNonNull(path);
    return wtx -> {
      try (final JsonReader reader = JsonShredder.createFileReader(path)) {
        wtx.insertSubtreeAsFirstChild(reader, JsonNodeTrx.Commit.NO);
      } catch (final IOException e) {
        throw new UncheckedIOException(e);
      }
    };
  }

  @Override
  public JsonDBCollection create(String collName, String resourceName, JsonReader jsonReader) {
    final var options = new ArrayObject(new QNm[0], new Sequence[0]);
    return createCollection(collName, resourceName, jsonReader, options);
  }

  @Override
  public JsonDBCollection create(String collName, String resourceName, JsonReader reader, Object options) {
    return createCollection(collName, resourceName, reader, options);
  }

  /**
   * Create a resource and shred {@code reader} into it with {@code projection} maintained by the load
   * itself — a ONE-PASS load.
   *
   * <p>
   * The alternative is to shred first and then run {@code jn:create-projection-index}, which walks
   * the whole finished resource a second time; at real corpus sizes that second pass costs about as
   * much as the load. Here the definition is catalogued on the still-empty resource, and the shred's
   * own change notifications feed the projection builder, so the index is complete when the load
   * commits.
   *
   * <p>
   * The projection is only readable after that final commit: until then its metadata slot holds the
   * stale tombstone, so an interrupted load leaves a resource whose queries fall back to the generic
   * pipeline rather than one whose queries answer from an index missing most of its rows.
   */
  public JsonDBCollection create(final String collName, final String resourceName, final JsonReader reader,
      final ProjectionSpec projection) {
    return createCollection(collName, resourceName, reader, new ArrayObject(new QNm[0], new Sequence[0]),
        requireNonNull(projection));
  }

  /**
   * High-throughput one-pass creation path backed by Jackson's token-forwarding shredder. Field names
   * are canonicalized by the parser and string values are UTF-8 encoded into a reusable buffer,
   * avoiding Gson's per-token byte-array churn on analytical imports.
   */
  public JsonDBCollection create(final String collName, final String resourceName, final JsonParser parser,
      final ProjectionSpec projection) {
    return createWithJackson(collName, resourceName, parser, requireNonNull(projection), false);
  }

  /** High-throughput Jackson creation path with explicit JSON-array versus LDJSON framing. */
  public JsonDBCollection create(final String collName, final String resourceName, final JsonParser parser,
      final ProjectionSpec projection, final boolean ldjson) {
    return createWithJackson(collName, resourceName, parser, requireNonNull(projection), ldjson);
  }

  /** High-throughput Jackson creation path without a load-time projection. */
  public JsonDBCollection create(final String collName, final String resourceName, final JsonParser parser) {
    return createWithJackson(collName, resourceName, parser, null, false);
  }

  /** High-throughput Jackson creation path without a projection and with explicit framing. */
  public JsonDBCollection create(final String collName, final String resourceName, final JsonParser parser,
      final boolean ldjson) {
    return createWithJackson(collName, resourceName, parser, null, ldjson);
  }

  /**
   * Create a resource through the general parallel bulk importer, maintaining {@code projection} in
   * the same pass. The caller owns and closes {@code input}.
   */
  public JsonDBCollection createParallel(final String collName, final String resourceName, final InputStream input,
      final ProjectionSpec projection) {
    requireNonNull(input);
    return createCollectionWithLoader(collName, resourceName, wtx -> ParallelBulkJsonImporter.assemble(wtx, input),
        new ArrayObject(new QNm[0], new Sequence[0]), requireNonNull(projection));
  }

  /** Parallel bulk creation without a projection. The caller owns and closes {@code input}. */
  public JsonDBCollection createParallel(final String collName, final String resourceName, final InputStream input) {
    requireNonNull(input);
    return createCollectionWithLoader(collName, resourceName, wtx -> ParallelBulkJsonImporter.assemble(wtx, input),
        new ArrayObject(new QNm[0], new Sequence[0]), null);
  }

  /** Reader twin of {@link #createParallel(String, String, InputStream, ProjectionSpec)}. */
  public JsonDBCollection createParallel(final String collName, final String resourceName, final Reader input,
      final ProjectionSpec projection) {
    requireNonNull(input);
    return createCollectionWithLoader(collName, resourceName, wtx -> ParallelBulkJsonImporter.assemble(wtx, input),
        new ArrayObject(new QNm[0], new Sequence[0]), requireNonNull(projection));
  }

  /** Parallel reader creation without a projection. The caller owns and closes {@code input}. */
  public JsonDBCollection createParallel(final String collName, final String resourceName, final Reader input) {
    requireNonNull(input);
    return createCollectionWithLoader(collName, resourceName, wtx -> ParallelBulkJsonImporter.assemble(wtx, input),
        new ArrayObject(new QNm[0], new Sequence[0]), null);
  }

  private JsonDBCollection createWithJackson(final String collName, final String resourceName, final JsonParser parser,
      final @Nullable ProjectionSpec projection, final boolean ldjson) {
    requireNonNull(parser);
    return createCollectionWithLoader(collName, resourceName, wtx -> {
      if (ldjson) {
        wtx.insertLdjsonAsFirstChild(parser, JsonNodeTrx.Commit.NO);
      } else {
        wtx.insertSubtreeAsFirstChild(parser, JsonNodeTrx.Commit.NO);
      }
    }, new ArrayObject(new QNm[0], new Sequence[0]), projection);
  }

  private JsonDBCollection createCollection(final String collName, final @Nullable String optionalResourceName,
      final JsonReader reader, final Object options) {
    return createCollection(collName, optionalResourceName, reader, options, null);
  }

  private JsonDBCollection createCollection(final String collName, final @Nullable String optionalResourceName,
      final JsonReader reader, final Object options, final @Nullable ProjectionSpec projection) {
    final InitialJsonLoader loader = reader == null
        ? null
        : wtx -> wtx.insertSubtreeAsFirstChild(reader, JsonNodeTrx.Commit.NO);
    return createCollectionWithLoader(collName, optionalResourceName, loader, options, projection);
  }

  private JsonDBCollection createCollectionWithLoader(final String collName,
      final @Nullable String optionalResourceName, final @Nullable InitialJsonLoader loader, final Object options,
      final @Nullable ProjectionSpec projection) {
    // Resolve the options before the first side effect: a refused option creates nothing (CONF-111).
    final Options resourceOptions = OptionsFactory.createOptions(options, options());
    final Path dbPath = resolveForCreate(directoryOf(location, collName));
    final DatabaseConfiguration dbConf = new DatabaseConfiguration(dbPath);
    final var rollback = new CreationRollback(collName);
    try (var gate = MutationGate.acquireDatabase(dbPath); final var created = createNew(collName, dbConf, rollback)) {
      final var database = created.database();
      final String resourceName = optionalResourceName != null
          ? optionalResourceName
          : "resource1";
      created.createResource(ResourceConfigurations.create(resourceName, resourceOptions));

      final JsonDBCollection collection = new JsonDBCollectionImpl(collName, database, this);
      addDatabase(collection, database);

      if (loader == null) {
        // Even without initial data, persist the valid-time and name index definitions so their
        // change listeners maintain the indexes for all subsequent insertions.
        if (resourceOptions.createsIndexes()) {
          createIndexesInOwnRevision(database, resourceName, collName, resourceOptions);
        }
        return created.keep(collection);
      }

      // Pass numberOfNodesBeforeAutoCommit so the shred commits incrementally.
      // Without this, large imports hold every distinct offheap segment they
      // ever touch inside a single transaction — the allocator's physical
      // memory counter is monotonic within a trx (only decrements on commit
      // via page release), and a multi-GB shred exhausts the budget long
      // before the single final commit fires.
      final IndexDef projectionDef = projection == null
          ? null
          : projection.toIndexDef();
      final long projectionExpectedRows = projection == null
          ? -1L
          : projection.expectedRows();
      ProjectionBulkLoad projectionBulkLoad = null;
      try {
        try (final JsonResourceSession resourceSession = database.beginResourceSession(resourceName);
            final JsonNodeTrx wtx = beginImportTrx(resourceSession)) {
          if (projectionDef != null) {
            // BEFORE the shred: the definition has to be catalogued and its listener bound while the
            // record set is still empty, or the load has nothing to feed and the index would have to be
            // derived by a second full walk afterwards. Retain the exact build we armed: a failed parser
            // must retire that owner even though the write transaction subsequently rolls back.
            final JsonIndexController indexController = resourceSession.getWtxIndexController(wtx.getRevisionNumber());
            projectionBulkLoad =
                indexController.createProjectionIndexAtLoadStart(projectionDef, wtx, projectionExpectedRows);
          }
          loader.load(wtx);
          CreationIndexes.createBeforeCommit(resourceOptions, resourceSession, wtx, collName);
          // The FINAL commit closes the load-time projection build: it writes the dictionaries,
          // fingerprint blocks, fences and metadata that replace the tombstone.
          wtx.commit(resourceOptions.commitMessage(), resourceOptions.commitTimestamp());
        }
      } catch (final Throwable loadFailure) {
        abortProjectionBulkLoad(projectionBulkLoad, loadFailure);
        if (loadFailure instanceof SirixException) {
          // The outer store boundary historically translates SirixException to DocumentException by
          // wrapping only e.getCause(). Doing that here would discard THIS exact primary object and
          // every cleanup failure suppressed onto it above. Preserve it as the cause instead; failures
          // before the load boundary retain the existing outer translation.
          throw new DocumentException(loadFailure);
        }
        throw BasicJsonDBStore.<RuntimeException>rethrowUnchecked(loadFailure);
      }
      return created.keep(collection);
    } catch (final CommitOutcomeUnknownException | DocumentException e) {
      throw rollback.keep(e);
    } catch (final SirixException e) {
      throw rollback.translate(e);
    }
  }

  /**
   * Retire exactly the load owned by this create call. A controller-side partial-arm failure cleans
   * up the exact {@code begin} results before throwing, so this method must never recover an owner
   * from the process-global ACTIVE map: that entry could belong to a concurrent/earlier caller.
   */
  private static void abortProjectionBulkLoad(final @Nullable ProjectionBulkLoad ownedLoad,
      final Throwable primaryFailure) {
    try {
      if (ownedLoad != null) {
        ownedLoad.abort();
      }
    } catch (final Throwable cleanupFailure) {
      if (cleanupFailure != primaryFailure) {
        primaryFailure.addSuppressed(cleanupFailure);
      }
    }
  }

  /** Rethrow a load failure without replacing its type, identity, cause, or suppressed cleanup. */
  @SuppressWarnings("unchecked")
  private static <T extends Throwable> T rethrowUnchecked(final Throwable failure) throws T {
    throw (T) failure;
  }

  /**
   * Create the valid-time interval index for an already-committed resource in a follow-up revision:
   * used when the data commit is out of the caller's hands (parallel shredder) — the definition is
   * persisted so the change listener maintains the index for subsequent insertions.
   */
  private void createValidTimeIndexInOwnRevision(final Database<JsonResourceSession> database,
      final String resourceName, final String collName, final Options resourceOptions) {
    try (final JsonResourceSession resourceSession = database.beginResourceSession(resourceName);
        final JsonNodeTrx wtx = resourceSession.beginNodeTrx()) {
      ValidTimeIndexes.createValidTimeIndexesIfConfigured(resourceSession, wtx, collName);
      wtx.commit(resourceOptions.commitMessage(), resourceOptions.commitTimestamp());
    }
  }

  /**
   * Create every index the options ask for on a resource created without data: its first revision
   * holds the definitions, so their change listeners maintain the indexes for later insertions.
   */
  private void createIndexesInOwnRevision(final Database<JsonResourceSession> database, final String resourceName,
      final String collName, final Options resourceOptions) {
    try (final JsonResourceSession resourceSession = database.beginResourceSession(resourceName);
        final JsonNodeTrx wtx = resourceSession.beginNodeTrx()) {
      CreationIndexes.createBeforeCommit(resourceOptions, resourceSession, wtx, collName);
      wtx.commit(resourceOptions.commitMessage(), resourceOptions.commitTimestamp());
    }
  }

  @Override
  public JsonDBCollection create(String collName, Set<JsonReader> jsonReaders, Object options) {
    final var partitions = new ArrayList<Callable<JsonReader>>(jsonReaders.size());
    for (final JsonReader reader : jsonReaders) {
      partitions.add(() -> reader);
    }
    return createCollection(collName, () -> partitions, options);
  }

  @Override
  public JsonDBCollection createFromUris(final String collName, final List<String> uris, final Object options) {
    requireNonNull(collName);
    requireNonNull(uris);
    requireNonNull(options);
    final var partitions = new ArrayList<AcquiredJsonReader>(uris.size());
    try {
      return createCollection(collName, () -> {
        try {
          for (final String uri : uris) {
            requireNonNull(uri);
            partitions.add(new AcquiredJsonReader(new WaitingJsonReader(Utf8.reader(URIHandler.getInputStream(uri)))));
          }
        } catch (final IOException failure) {
          throw new UncheckedIOException(failure);
        }
        return partitions;
      }, options);
    } finally {
      for (final AcquiredJsonReader partition : partitions) {
        partition.close();
      }
    }
  }

  private static final class AcquiredJsonReader implements Callable<JsonReader>, AutoCloseable {
    private final AtomicReference<JsonReader> reader;

    private AcquiredJsonReader(final JsonReader reader) {
      this.reader = new AtomicReference<>(reader);
    }

    @Override
    public JsonReader call() {
      // Taking ownership is atomic with caller cleanup, even if a cancelled worker is still live.
      return requireNonNull(reader.getAndSet(null));
    }

    @Override
    public void close() {
      final JsonReader unclaimed = reader.getAndSet(null);
      if (unclaimed != null) {
        try {
          unclaimed.close();
        } catch (final IOException failure) {
          LOGGER.debug("closing unclaimed load input failed", failure);
        }
      }
    }
  }

  private JsonDBCollection createCollection(final String collName,
      final Supplier<? extends List<? extends Callable<JsonReader>>> acquirePartitions, final Object options) {
    // Resolve the options before the first side effect: a refused option creates nothing (CONF-111).
    final Options resourceOptions = OptionsFactory.createOptions(options, options());
    final Path dbPath = resolveForCreate(directoryOf(location, collName));
    final DatabaseConfiguration dbConf = new DatabaseConfiguration(dbPath);
    final var rollback = new CreationRollback(collName);
    try (var gate = MutationGate.acquireDatabase(dbPath); final var created = createNew(collName, dbConf, rollback)) {
      final var partitions = acquirePartitions.get();
      final var database = created.database();
      final var resourceNames = new ArrayList<String>(partitions.size());
      for (int i = 1; i <= partitions.size(); i++) {
        resourceNames.add("resource" + i);
      }
      // Hardened concurrent fan-out: all-or-nothing rollback + fail-fast collision check + bounded
      // pool, shared with the single-resource parallel shredder. Replaces a raw CompletableFuture
      // join that left a half-created database on any partition failure.
      // Requested name indexes are built in each shard's transaction before its final commit, so a
      // resource's content and its name indexes land in one revision.
      created.expectResources(resourceNames);
      ParallelJsonShredder.shred(database, resourceNames, partitions,
          name -> ResourceConfigurations.create(name, resourceOptions), numberOfNodesBeforeAutoCommit, 0,
          AfterCommitState.KEEP_OPEN, wtx -> CreationIndexes.createBeforeCommit(wtx.getResourceSession(), wtx, collName,
              false, resourceOptions.nameIndexes()));
      // The parallel shredder commits internally, so the valid-time interval index is created in a
      // follow-up revision per resource (builder pass over the shredded data + change listener).
      if (resourceOptions.shouldAutoCreateValidTimeIndex()) {
        for (final String resourceName : resourceNames) {
          createValidTimeIndexInOwnRevision(database, resourceName, collName, resourceOptions);
        }
      }
      final JsonDBCollection collection = new JsonDBCollectionImpl(collName, database, this);
      addDatabase(collection, database);
      return created.keep(collection);
    } catch (final CommitOutcomeUnknownException | DocumentException e) {
      throw rollback.keep(e);
    } catch (final SirixRuntimeException | SirixException e) {
      throw rollback.translate(e);
    }
  }

  @Override
  public JsonDBCollection create(String collName, Set<JsonReader> jsonReaders) {
    return create(collName, jsonReaders, new ArrayObject(new QNm[0], new Sequence[0]));
  }

  @Override
  public JsonDBStore addDatabase(JsonDBCollection jsonDBCollection, Database<JsonResourceSession> database) {
    requireNonNull(jsonDBCollection);
    requireNonNull(database);
    final var collectionPath =
        new CollectionPath(jsonDBCollection.getName(), database.getDatabaseConfig().getDatabaseFile());
    discardClosedDatabases();
    databases.add(database);
    final boolean nonStock = !stockCollection(jsonDBCollection);
    if (nonStock) {
      nonStockCollections.incrementAndGet();
    }
    final JsonDBCollection previous;
    try {
      previous = collections.put(database, jsonDBCollection);
    } catch (final RuntimeException | Error exception) {
      if (nonStock) {
        nonStockCollections.decrementAndGet();
      }
      throw exception;
    }
    if (previous != null && !stockCollection(previous)) {
      nonStockCollections.decrementAndGet();
    }
    collectionPaths.add(collectionPath);
    return this;
  }

  @Override
  public JsonDBStore removeDatabase(final Database<JsonResourceSession> database) {
    databases.remove(database);
    removeCollection(database);
    return this;
  }

  private void discardClosedDatabases() {
    databases.removeIf(database -> !database.isOpen());
    removeCollections(database -> !database.isOpen());
  }

  private void removeCollection(final Database<JsonResourceSession> database) {
    final JsonDBCollection removed = collections.remove(database);
    if (removed != null && !stockCollection(removed)) {
      nonStockCollections.decrementAndGet();
    }
  }

  private void removeCollections(final Predicate<Database<JsonResourceSession>> predicate) {
    for (final Database<JsonResourceSession> database : collections.keySet()) {
      if (predicate.test(database)) {
        removeCollection(database);
      }
    }
  }

  @Override
  public JsonDBCollection createFromJsonStrings(String collName, final @Nullable Stream<Str> jsonStrings) {
    return createFromJsonStrings(collName, jsonStrings, new ArrayObject(new QNm[0], new Sequence[0]));
  }

  @Override
  public JsonDBCollection createFromJsonStrings(String collName, final @Nullable Stream<Str> jsonStrings,
      final Object options) {
    if (jsonStrings == null) {
      return null;
    }

    // Resolve the options ONCE for all resources of this call, and before the first side effect:
    // a refused option creates nothing (CONF-111).
    final Options resourceOptions = OptionsFactory.createOptions(options, options());
    final Path dbPath = resolveForCreate(directoryOf(location, collName));
    final DatabaseConfiguration dbConf = new DatabaseConfiguration(dbPath);
    final var rollback = new CreationRollback(collName);
    try (var gate = MutationGate.acquireDatabase(dbPath); final var created = createNew(collName, dbConf, rollback)) {
      final var database = created.database();
      final JsonDBCollection collection = new JsonDBCollectionImpl(collName, database, this);
      addDatabase(collection, database);
      int i = 1;
      try (jsonStrings) {
        Str string;
        while ((string = jsonStrings.next()) != null) {
          final String currentString = string.stringValue();
          if (currentString == null || currentString.isEmpty()) {
            continue;
          }
          final String resourceName = "resource" + i;
          createResource(collName, created, JsonShredder.createStringReader(currentString), resourceName,
              resourceOptions);
          i++;
        }
      }
      return created.keep(collection);
    } catch (final CommitOutcomeUnknownException | DocumentException e) {
      throw rollback.keep(e);
    } catch (final SirixRuntimeException e) {
      throw rollback.translate(e);
    }
  }

  private void createResource(String collName, final NewDatabase<JsonResourceSession> created, final JsonReader reader,
      final String resourceName, final Options resourceOptions) {
    created.createResource(ResourceConfigurations.create(resourceName, resourceOptions));
    try (final JsonResourceSession resourceSession = created.database().beginResourceSession(resourceName);
        final JsonNodeTrx wtx = beginImportTrx(resourceSession)) {
      wtx.insertSubtreeAsFirstChild(reader, JsonNodeTrx.Commit.NO);
      CreationIndexes.createBeforeCommit(resourceOptions, resourceSession, wtx, collName);
      wtx.commit(resourceOptions.commitMessage(), resourceOptions.commitTimestamp());
    }
  }

  @Override
  public JsonDBCollection createFromPaths(final String collName, final @Nullable Stream<Path> paths) {
    if (paths == null) {
      return null;
    }

    final Path dbPath = resolveForCreate(directoryOf(location, collName));
    final DatabaseConfiguration dbConf = new DatabaseConfiguration(dbPath);
    final var rollback = new CreationRollback(collName);
    try (var gate = MutationGate.acquireDatabase(dbPath); final var created = createNew(collName, dbConf, rollback)) {
      final var database = created.database();
      final var resourceNames = new ArrayList<String>();
      final var partitions = new ArrayList<Callable<JsonReader>>();
      try (paths) {
        Path path;
        while ((path = paths.next()) != null) {
          final Path currentPath = path;
          resourceNames.add("resource" + (resourceNames.size() + 1));
          // Reader opened lazily on the worker thread and closed by the shredder.
          partitions.add(() -> JsonShredder.createFileReader(currentPath));
        }
      }
      // Hardened concurrent fan-out: all-or-nothing rollback + bounded pool, shared with the
      // single-resource parallel shredder. Replaces a raw CompletableFuture join that left a
      // half-created database on any partition failure (and never closed the file readers).
      final Options resourceOptions = options();
      created.expectResources(resourceNames);
      ParallelJsonShredder.shred(database, resourceNames, partitions,
          name -> ResourceConfigurations.create(name, resourceOptions), numberOfNodesBeforeAutoCommit, 0);
      final JsonDBCollection collection = new JsonDBCollectionImpl(collName, database, this);
      addDatabase(collection, database);
      return created.keep(collection);
    } catch (final CommitOutcomeUnknownException | DocumentException e) {
      throw rollback.keep(e);
    } catch (final SirixRuntimeException | SirixException e) {
      throw rollback.translate(e);
    }
  }

  @Override
  public Path databaseDirectory(final String name) {
    return databasePath(name);
  }

  private Path databasePath(final String name) {
    return databasePath(directoryOf(location, name));
  }

  private Path databasePath(final Path dbPath) {
    requireNonNull(dbPath);
    ResourceAccessScope.checkDatabase(dbPath, false);
    try {
      return Files.exists(dbPath)
          ? dbPath.toRealPath()
          : dbPath;
    } catch (final IOException e) {
      throw new DocumentException(e);
    }
  }

  @Override
  public void drop(final String name) {
    drop(name, directoryOf(location, name));
  }

  @Override
  public void drop(final String name, final Path databasePath) {
    requireNonNull(name);
    final Path dbPath = databasePath(databasePath);
    final DatabaseConfiguration dbConfig = new DatabaseConfiguration(dbPath);
    if (!removeIfExisting(name, dbConfig)) {
      throw new DocumentException("No collection with the specified name found!");
    }
  }

  /**
   * Create the database {@code name}, which removes itself on close unless the caller keeps it
   * (JAPI-311).
   */
  private NewDatabase<JsonResourceSession> createNew(final String name, final DatabaseConfiguration configuration,
      final CreationRollback rollback) {
    final NewDatabase<JsonResourceSession> created = NewDatabase.create(name, configuration,
        Databases::createAndOpenJsonDatabase, () -> removeDatabase(name, configuration), rollback);
    databases.add(created.database());
    return created;
  }

  private boolean removeIfExisting(final String name, final DatabaseConfiguration dbConfig) {
    try (var gate = MutationGate.acquireDatabase(dbConfig.getDatabaseFile())) {
      if (Databases.existsDatabase(dbConfig.getDatabaseFile())) {
        MutationAuthorization.requireDelete(name);
        removeDatabase(name, dbConfig);
        return true;
      }

      return false;
    }
  }

  private void removeDatabase(final String name, final DatabaseConfiguration dbConfig) {
    try {
      final var statisticsCatalog = StatisticsCatalog.getInstance();
      statisticsCatalog.invalidateDatabase(name);
      collectionPaths.removeIf(collectionPath -> {
        if (collectionPath.path().equals(dbConfig.getDatabaseFile())) {
          statisticsCatalog.invalidateDatabase(collectionPath.name());
          return true;
        }
        return false;
      });

      final Predicate<Database<JsonResourceSession>> databasePredicate = currDatabase -> !currDatabase.isOpen()
          || currDatabase.getDatabaseConfig().getDatabaseFile().equals(dbConfig.getDatabaseFile());

      databases.removeIf(databasePredicate);
      removeCollections(databasePredicate);
      Databases.removeDatabase(dbConfig.getDatabaseFile());
    } catch (final SirixRuntimeException e) {
      throw new DocumentException(e);
    }
  }

  @Override
  public void makeDir(final String path) {
    ResourceAccessScope.checkServerFile();
    try {
      Files.createDirectory(Paths.get(path));
    } catch (final IOException e) {
      throw DocumentFailures.of(e);
    }
  }

  /**
   * Registers a resource session that has an open write transaction. This allows proper cleanup when
   * the store is closed.
   *
   * @param session the resource session with an open write transaction
   */
  @Override
  public void registerWriteSession(final JsonResourceSession session) {
    sessionsWithWriteTrx.add(requireNonNull(session));
  }

  @Override
  public void rollbackWriters(final Throwable failure) {
    requireNonNull(failure);
    // Forget the sessions first: whatever fails below, the close no longer commits their writers.
    final JsonResourceSession[] sessions = sessionsWithWriteTrx.toArray(new JsonResourceSession[0]);
    sessionsWithWriteTrx.clear();
    for (final JsonResourceSession session : sessions) {
      try {
        if (!session.isClosed()) {
          session.getNodeTrx().ifPresent(writer -> WriterRelease.rollbackAndClose(writer, failure));
        }
      } catch (final RuntimeException releaseFailure) {
        failure.addSuppressed(releaseFailure);
      }
    }
  }

  @Override
  public void close() {
    // spec: TXN-705 -- the close commits what the queries left open. A commit whose outcome is
    // unknown is not a failure to log and forget: everything is still released, and then the caller
    // learns it.
    final CommitOutcomeUnknownException[] unknown = new CommitOutcomeUnknownException[1];
    try {
      // First, commit and close any open write transactions on tracked sessions
      // These are sessions where getReadWriteTrx() was called
      for (final var session : sessionsWithWriteTrx) {
        try {
          if (!session.isClosed()) {
            session.getNodeTrx().ifPresent(wtx -> {
              try {
                wtx.commit();
              } catch (Exception e) {
                LOGGER.warn("Failed to commit write transaction during store close", e);
                if (unknown[0] == null) {
                  unknown[0] = CommitOutcomeUnknownException.findIn(e);
                }
                try {
                  // After an unknown outcome the engine refuses the rollback: nothing is written.
                  wtx.rollback();
                } catch (Exception rollbackEx) {
                  LOGGER.warn("Failed to rollback write transaction during store close", rollbackEx);
                }
              } finally {
                try {
                  wtx.close();
                } catch (Exception closeEx) {
                  LOGGER.warn("Failed to close write transaction during store close", closeEx);
                }
              }
            });
          }
        } catch (Exception e) {
          LOGGER.warn("Failed to close session during store close", e);
        }
      }
      sessionsWithWriteTrx.clear();

      // Now close all databases (which also closes all remaining transactions)
      for (final var database : databases) {
        try {
          if (database.isOpen()) {
            database.close();
          }
        } catch (Exception e) {
          LOGGER.warn("Failed to close database during store close", e);
        }
      }
    } catch (final SirixException e) {
      throw DocumentFailures.of(e);
    } finally {
      discardClosedDatabases();
    }
    if (unknown[0] != null) {
      throw unknown[0];
    }
  }
}
