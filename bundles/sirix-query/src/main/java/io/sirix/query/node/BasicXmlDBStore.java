package io.sirix.query.node;

import io.brackit.query.jdm.DocumentException;
import io.brackit.query.jdm.Stream;
import io.brackit.query.node.parser.NodeSubtreeParser;
import org.jspecify.annotations.Nullable;
import io.sirix.query.json.ProjectionSpec;
import io.sirix.index.projection.ProjectionBulkLoad;
import io.sirix.index.IndexDef;
import io.sirix.access.trx.node.xml.XmlIndexController;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.ResourceAccessScope;
import io.sirix.access.ResourceConfiguration;
import io.sirix.query.CreationRollback;
import io.sirix.query.DocumentFailures;
import io.sirix.query.ImplicitRevisionResolver;
import io.sirix.query.MutationAuthorization;
import io.sirix.query.NewDatabase;
import io.sirix.access.Databases;
import io.sirix.access.MutationGate;
import io.sirix.access.trx.node.DescendantCountSupport;
import io.sirix.access.trx.node.HashType;
import io.sirix.api.Database;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.api.xml.XmlResourceSession;
import io.sirix.exception.CommitOutcomeUnknownException;
import io.sirix.exception.SirixException;
import io.sirix.exception.SirixRuntimeException;
import io.sirix.io.StorageType;
import io.sirix.service.InsertPosition;
import io.sirix.settings.VersioningType;
import io.sirix.utils.OS;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.function.Predicate;

import static java.util.Objects.requireNonNull;
import static io.sirix.query.StoreDatabasePaths.directoryOf;
import static io.sirix.query.StoreDatabasePaths.resolveForCreate;

/**
 * Database storage.
 *
 * @author Johannes Lichtenberger
 */
public final class BasicXmlDBStore implements XmlDBStore {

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
  private final Set<Database<XmlResourceSession>> databases;

  /**
   * Mapping sirix databases to collections.
   */
  private final ConcurrentMap<Database<XmlResourceSession>, XmlDBCollection> collections;

  /**
   * Store defaults for every resource created directly or through a collection.
   */
  private final XmlResourceOptions resourceOptions;

  /**
   * The location to store created collections/databases.
   */
  private final Path location;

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

    private ImplicitRevisionResolver implicitRevisions = ImplicitRevisionResolver.MOST_RECENT;

    /**
     * Storage type.
     */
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
     * Determines if per-path value statistics should be maintained. Opt-in (default {@code false});
     * requires {@link #buildPathSummary} to be {@code true}.
     */
    private boolean buildPathStatistics = System.getProperty("buildPathStatistics") != null
        && Boolean.parseBoolean(System.getProperty("buildPathStatistics"));

    /**
     * Determines if DeweyIDs should be generated for resources.
     */
    private boolean storeDeweyIds =
        System.getProperty("storeDeweyIds") == null || Boolean.parseBoolean(System.getProperty("storeDeweyIds"));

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
     * Whether resources this store creates store descendant counts (CONF-110). The default is true and
     * no process property selects another value.
     */
    private boolean descendantCounts = true;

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

    /**
     * Whether to maintain the per-insert record-to-revisions index. Overridable via
     * {@code -DstoreNodeHistory=false}.
     */
    private boolean storeNodeHistory =
        System.getProperty("storeNodeHistory") == null || Boolean.parseBoolean(System.getProperty("storeNodeHistory"));

    /**
     * Toggle the record-to-revisions index.
     *
     * @param storeNodeHistory {@code true} to enable, {@code false} to skip the per-insert index entry
     * @return this builder instance
     */
    public Builder storeNodeHistory(final boolean storeNodeHistory) {
      this.storeNodeHistory = storeNodeHistory;
      return this;
    }

    /**
     * Determines if DeweyIDs should be stored or not.
     *
     * @param storeDeweyIds determines if DeweyIDs should be stored or not
     * @return this builder instance
     */
    public Builder storeDeweyIds(boolean storeDeweyIds) {
      this.storeDeweyIds = storeDeweyIds;
      return this;
    }

    /**
     * Number of nodes, before the write trx is internally committed during an import of a file.
     *
     * @param numberOfNodesBeforeAutoCommit number of nodes to insert before an auto-commit is issued
     * @return this builder instance
     */
    public Builder numberOfNodesBeforeAutoCommit(final int numberOfNodesBeforeAutoCommit) {
      this.numberOfNodesBeforeAutoCommit = numberOfNodesBeforeAutoCommit;
      return this;
    }

    /**
     * Set the hash type.
     *
     * @param hashType hash type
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
     * Set the storage type.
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
      return this;
    }

    /**
     * Sets the versioning type of the storage.
     *
     * @param versioningType the versioning type to set
     * @return this builder instance
     */
    public Builder versioningType(final VersioningType versioningType) {
      this.versioningType = requireNonNull(versioningType);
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
     * Create a new {@link BasicXmlDBStore} instance
     *
     * @return new {@link BasicXmlDBStore} instance
     */
    public BasicXmlDBStore build() {
      // CONF-110: refused here, before this store can create anything.
      DescendantCountSupport.requireCountsWithHashes(hashType, descendantCounts);
      return new BasicXmlDBStore(this);
    }

    XmlResourceOptions resourceOptions() {
      return new XmlResourceOptions(storageType, buildPathSummary, buildPathStatistics, storeDeweyIds, hashType,
          descendantCounts, versioningType, storeNodeHistory, numberOfNodesBeforeAutoCommit, null);
    }
  }

  /** QRY-801: the revision a selection reads when the query names none. */
  private final ImplicitRevisionResolver implicitRevisions;

  /**
   * Private constructor.
   *
   * @param builder builder instance
   */
  private BasicXmlDBStore(final Builder builder) {
    databases = Collections.synchronizedSet(new HashSet<>());
    collections = new ConcurrentHashMap<>();
    resourceOptions = builder.resourceOptions();
    location = builder.location;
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

  @Override
  public XmlDBCollection lookup(final String name) {
    final Path dbPath = databasePath(name);
    if (Databases.existsDatabase(dbPath)) {
      try {
        for (final var collection : collections.values()) {
          final var database = collection.getDatabase();
          if (collection.getName().equals(name) && database.isOpen()
              && database.getDatabaseConfig().getDatabaseFile().equals(dbPath)) {
            return collection;
          }
        }

        final var database = Databases.openXmlDatabase(dbPath);
        databases.add(database);
        final XmlDBCollection collection = new XmlDBCollectionImpl(name, database, resourceOptions, implicitRevisions);
        collections.put(database, collection);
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
  public XmlDBCollection create(final String name) {
    final DatabaseConfiguration dbConf = new DatabaseConfiguration(resolveForCreate(directoryOf(location, name)));
    try (var gate = MutationGate.acquireDatabase(dbConf.getDatabaseFile());
        final var created = createNew(name, dbConf, new CreationRollback(name))) {
      final XmlDBCollection collection =
          new XmlDBCollectionImpl(name, created.database(), resourceOptions, implicitRevisions);
      collections.put(created.database(), collection);
      return created.keep(collection);
    } catch (final SirixRuntimeException e) {
      throw new DocumentException(e, "Could not create document with name %s", name);
    }
  }

  @Override
  public XmlDBCollection create(final String collName, final NodeSubtreeParser parser) {
    return createCollection(collName, null, parser, XmlStoreOptions.none());
  }

  @Override
  public XmlDBCollection create(final String collName, final NodeSubtreeParser parser, final String commitMessage,
      final Instant commitTimestamp) {
    return createCollection(collName, null, parser, XmlStoreOptions.ofCommit(commitMessage, commitTimestamp));
  }

  @Override
  public XmlDBCollection create(final String collName, final String optResName, final NodeSubtreeParser parser) {
    return createCollection(collName, optResName, parser, XmlStoreOptions.none());
  }

  @Override
  public XmlDBCollection create(final String collName, final @Nullable String optResName,
      final NodeSubtreeParser parser, final @Nullable String commitMessage, final @Nullable Instant commitTimestamp) {
    return createCollection(collName, optResName, parser, XmlStoreOptions.ofCommit(commitMessage, commitTimestamp));
  }

  @Override
  public XmlDBCollection create(final String collName, final @Nullable String optResName,
      final NodeSubtreeParser parser, final XmlStoreOptions options) {
    return createCollection(collName, optResName, parser, requireNonNull(options));
  }

  /**
   * As {@link #create(String, String, NodeSubtreeParser)}, and build a projection index in the same
   * pass. It is readable once the load has committed, and equals one that
   * {@code xn:create-projection-index} creates afterwards (QRY-911).
   *
   * @throws IllegalArgumentException if the declaration does not fit an XML document
   */
  public XmlDBCollection create(final String collName, final String resourceName, final NodeSubtreeParser parser,
      final ProjectionSpec projection) {
    return createCollection(collName, requireNonNull(resourceName), parser, XmlStoreOptions.none(),
        requireNonNull(projection));
  }

  private XmlDBCollection createCollection(final String collName, final @Nullable String optResName,
      final NodeSubtreeParser parser, final XmlStoreOptions options) {
    return createCollection(collName, optResName, parser, options, null);
  }

  private XmlDBCollection createCollection(final String collName, final @Nullable String optResName,
      final NodeSubtreeParser parser, final XmlStoreOptions options, final @Nullable ProjectionSpec projection) {
    // A declaration that is refused creates nothing.
    final IndexDef projectionDef = projection == null
        ? null
        : projection.toXmlIndexDef();
    // The call's choices apply to the resource it creates; the collection keeps the store's.
    final XmlResourceOptions settings = resourceOptions.with(options);
    final String commitMessage = options.commitMessage();
    final Instant commitTimestamp = options.commitTimestamp();
    final Path dbPath = resolveForCreate(directoryOf(location, collName));
    final DatabaseConfiguration dbConf = new DatabaseConfiguration(dbPath);
    final var rollback = new CreationRollback(collName);
    try (var gate = MutationGate.acquireDatabase(dbPath); final var created = createNew(collName, dbConf, rollback)) {
      final var database = created.database();
      final String resName = optResName != null
          ? optResName
          : "resource1";
      created.createResource(settings.create(resName, commitTimestamp));
      final XmlDBCollection collection =
          new XmlDBCollectionImpl(collName, database, resourceOptions, implicitRevisions);
      collections.put(database, collection);

      try (final XmlResourceSession resourceSession = database.beginResourceSession(resName);
          final XmlNodeTrx wtx = settings.beginImportTrx(resourceSession)) {
        final ProjectionBulkLoad load = projectionDef == null
            ? null
            : armProjection(resourceSession, wtx, projectionDef, projection.expectedRows());
        try {
          new SubtreeBuilder(collection, wtx, InsertPosition.AS_FIRST_CHILD, Collections.emptyList()).build(parser);
          wtx.commit(commitMessage, commitTimestamp);
        } catch (final Throwable failure) {
          abort(load, failure);
          throw failure;
        }
      }
      return created.keep(collection);
    } catch (final CommitOutcomeUnknownException | DocumentException e) {
      throw rollback.keep(e);
    } catch (final SirixException e) {
      throw rollback.translate(e);
    }
  }

  private static ProjectionBulkLoad armProjection(final XmlResourceSession session, final XmlNodeTrx wtx,
      final IndexDef definition, final long expectedRows) {
    final XmlIndexController controller = session.getWtxIndexController(wtx.getRevisionNumber());
    return controller.createProjectionIndexAtLoadStart(definition, wtx, expectedRows);
  }

  /** A failed load also gives up the index it was building. */
  private static void abort(final @Nullable ProjectionBulkLoad load, final Throwable failure) {
    if (load == null) {
      return;
    }
    try {
      load.abort();
    } catch (final RuntimeException | Error cleanupFailure) {
      failure.addSuppressed(cleanupFailure);
    }
  }

  /**
   * Keep the executor scoped to this call: it must drain submitted imports before the parser stream
   * closes, including when parsing, stream iteration or the caller's wait fails.
   */
  @Override
  public XmlDBCollection create(final String collName, final @Nullable Stream<NodeSubtreeParser> parsers) {
    return create(collName, parsers, XmlStoreOptions.none());
  }

  @Override
  public XmlDBCollection create(final String collName, final @Nullable Stream<NodeSubtreeParser> parsers,
      final XmlStoreOptions options) {
    requireNonNull(collName);
    final XmlResourceOptions settings = resourceOptions.with(requireNonNull(options));
    if (parsers == null) {
      return null;
    }
    final Path dbPath = resolveForCreate(directoryOf(location, collName));
    final DatabaseConfiguration dbConf = new DatabaseConfiguration(dbPath);
    final var rollback = new CreationRollback(collName);
    try (var gate = MutationGate.acquireDatabase(dbPath); final var created = createNew(collName, dbConf, rollback)) {
      final var database = created.database();
      final XmlDBCollection collection =
          new XmlDBCollectionImpl(collName, database, resourceOptions, implicitRevisions);
      // Register before importing, as the sibling creation sites do: `collections` and `databases`
      // must agree on what this store holds open, or a lookup mid-import wraps the database twice.
      collections.put(database, collection);
      final var imports = new ArrayList<Future<?>>();
      int i = 1;
      // Resources close in reverse order: workers must finish before their source stream closes.
      try (parsers;
          final ExecutorService importPool = Executors.newFixedThreadPool(Runtime.getRuntime().availableProcessors())) {
        NodeSubtreeParser parser;
        while ((parser = parsers.next()) != null) {
          final NodeSubtreeParser nextParser = parser;
          final String resourceName = "resource" + i++;
          created.createResource(settings.create(resourceName, null));
          imports.add(importPool.submit(() -> {
            try (final XmlResourceSession resourceSession = database.beginResourceSession(resourceName);
                final XmlNodeTrx wtx = settings.beginImportTrx(resourceSession)) {
              new SubtreeBuilder(collection, wtx, InsertPosition.AS_FIRST_CHILD, Collections.emptyList()).build(
                  nextParser);
              wtx.commit();
            }
            return null;
          }));
        }
        try {
          for (final Future<?> imported : imports) {
            imported.get();
          }
        } catch (final InterruptedException e) {
          // Executor close observes this flag and interrupts the workers before draining them.
          Thread.currentThread().interrupt();
          throw new DocumentException(e);
        }
      }
      return created.keep(collection);
    } catch (final CommitOutcomeUnknownException | DocumentException e) {
      throw rollback.keep(e);
    } catch (final ExecutionException e) {
      throw rollback.translate(e);
    } catch (final SirixRuntimeException e) {
      throw new DocumentException(e);
    }
  }

  @Override
  public Path databaseDirectory(final String name) {
    return resolveForCreate(directoryOf(location, name));
  }

  private Path databasePath(final String name) {
    final Path dbPath = directoryOf(location, name);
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
    final Path dbPath = databasePath(name);
    final DatabaseConfiguration dbConfig = new DatabaseConfiguration(dbPath);
    if (!removeIfExisting(name, dbConfig)) {
      throw new DocumentException("No collection with the specified name found!");
    }
  }

  /**
   * Create the database {@code name}, which removes itself on close unless the caller keeps it
   * (JAPI-311).
   */
  private NewDatabase<XmlResourceSession> createNew(final String name, final DatabaseConfiguration configuration,
      final CreationRollback rollback) {
    final NewDatabase<XmlResourceSession> created = NewDatabase.create(name, configuration,
        Databases::createAndOpenXmlDatabase, () -> removeDatabase(configuration), rollback);
    databases.add(created.database());
    return created;
  }

  private boolean removeIfExisting(final String name, final DatabaseConfiguration dbConfig) {
    try (var gate = MutationGate.acquireDatabase(dbConfig.getDatabaseFile())) {
      if (Databases.existsDatabase(dbConfig.getDatabaseFile())) {
        MutationAuthorization.requireDelete(name);
        removeDatabase(dbConfig);
        return true;
      }

      return false;
    }
  }

  private void removeDatabase(final DatabaseConfiguration dbConfig) {
    try {
      final Predicate<Database<XmlResourceSession>> databasePredicate = currDatabase -> !currDatabase.isOpen()
          || currDatabase.getDatabaseConfig().getDatabaseFile().equals(dbConfig.getDatabaseFile());

      databases.removeIf(databasePredicate);
      collections.keySet().removeIf(databasePredicate);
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

  @Override
  public void close() {
    try {
      for (final var database : databases) {
        database.close();
      }
    } catch (final SirixException e) {
      throw DocumentFailures.of(e);
    }
  }
}
