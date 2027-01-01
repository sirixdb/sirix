package io.sirix.access;

import io.sirix.cache.PageCache;
import io.sirix.utils.ConfigurationProperties;
import io.sirix.access.trx.RevisionEpochTracker;
import io.sirix.access.trx.node.AbstractResourceSession;
import io.sirix.api.Database;
import io.sirix.api.NodeCursor;
import io.sirix.api.NodeReadOnlyTrx;
import io.sirix.api.NodeTrx;
import io.sirix.api.ResourceSession;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.api.xml.XmlResourceSession;
import io.sirix.cache.Allocators;
import io.sirix.cache.BufferManager;
import io.sirix.cache.BufferManagerImpl;
import io.sirix.cache.HeapCacheBudget;
import io.sirix.cache.MemorySegmentAllocator;
import io.sirix.exception.SirixIOException;
import io.sirix.exception.SirixDatabaseLockException;
import io.sirix.exception.SirixUsageException;
import io.sirix.exception.SirixThreadedException;
import io.sirix.index.path.json.JsonPCRCollector;
import io.sirix.index.projection.ProjectionIndexCatalog;
import io.sirix.io.DurableFiles;
import io.sirix.io.SuperblockValidator;
import io.sirix.io.RevisionRecordDurability;
import io.sirix.io.StorageType;
import io.sirix.utils.LogWrapper;
import io.sirix.utils.SirixFiles;
import org.jspecify.annotations.Nullable;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.nio.file.DirectoryNotEmptyException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ThreadLocalRandom;
import java.util.stream.Stream;

import static java.util.Objects.requireNonNull;

/**
 * Utility methods for {@link Database} handling.
 *
 * @author Johannes Lichtenberger
 * @author Sebastian Graf, University of Konstanz
 */
public final class Databases {
  /**
   * Private constructor to prevent instantiation.
   */
  private Databases() {
    throw new AssertionError("May not be instantiated!");
  }

  private static final LogWrapper logger = new LogWrapper(LoggerFactory.getLogger(Databases.class));

  /** One database and OS lock per real directory; guarded by the database lifecycle monitor. */
  private static final Map<Path, OpenDatabase<?>> OPEN_DATABASES = new HashMap<>();
  // Guarded by Databases.class; reserve removal until both lock channels close. Opening and closing
  // a competing descriptor can release the remover's POSIX process lock, even if tryLock fails.
  private static final Set<Path> REMOVING_DATABASES = new HashSet<>();

  static final class OpenDatabase<T extends ResourceSession<? extends NodeReadOnlyTrx, ? extends NodeTrx>> {
    final Path path;
    final Database<T> database;
    final LocalDatabase<?, ?> localDatabase;
    final DatabaseLock lock;
    int references;
    boolean closing;

    OpenDatabase(final Path path, final Database<T> database, final DatabaseLock lock) {
      this.path = path;
      this.database = database;
      localDatabase = (LocalDatabase<?, ?>) database;
      this.lock = lock;
    }

    Database<T> newHandle(final User user) {
      final Database<T> handle = new DatabaseHandle<>(this, user);
      MANAGER.sessions().putObject(path, handle);
      references++;
      return handle;
    }
  }

  static void releaseDatabase(final OpenDatabase<?> owner, final Database<?> handle) {
    // removeDatabase may already have force-closed this generation. Closing an old handle must
    // never decrement a new owner's references or release its lock after a recreate/reopen.
    synchronized (Databases.class) {
      if (OPEN_DATABASES.get(owner.path) != owner || owner.references != 1 || owner.closing
          || REMOVING_DATABASES.contains(owner.path)) {
        if (OPEN_DATABASES.get(owner.path) == owner) {
          owner.references--;
        }
        MANAGER.sessions().removeObject(owner.path, handle);
        return;
      }
      owner.closing = true;
    }
    try {
      try {
        owner.database.close();
      } catch (final RuntimeException | Error failure) {
        // TXN-615 clause 7: a close that failed during session teardown keeps the instance open and
        // owned for a retry; one that failed only removing IN_MEMORY leftovers has ended it, and a
        // later open must create a new instance.
        if (!owner.database.isOpen()) {
          releaseOwnership(owner, failure);
        }
        throw failure;
      }
      releaseOwnership(owner, null);
    } finally {
      synchronized (Databases.class) {
        owner.closing = false;
        Databases.class.notifyAll();
      }
    }
  }

  static void retryInMemoryCleanup(final OpenDatabase<?> owner) {
    if (owner.localDatabase.isOpen() || !owner.localDatabase.hasPendingCleanup()) {
      return;
    }
    try (var gate = MutationGate.acquireDatabase(owner.path)) {
      synchronized (Databases.class) {
        if (OPEN_DATABASES.containsKey(owner.path)) {
          owner.localDatabase.retryPendingCleanup(false);
        } else if (Files.notExists(owner.path)) {
          owner.localDatabase.retryPendingCleanup(true);
        } else {
          try (final DatabaseLock lock = DatabaseLock.acquire(owner.path)) {
            owner.localDatabase.retryPendingCleanup(true);
          }
        }
      }
    }
  }

  /**
   * Drop a closed instance's ownership; a lock-release failure joins {@code primary} if there is one.
   */
  private static void releaseOwnership(final OpenDatabase<?> owner, final @Nullable Throwable primary) {
    synchronized (Databases.class) {
      if (primary == null) {
        owner.lock.close();
      } else {
        try {
          owner.lock.close();
        } catch (final RuntimeException | Error lockFailure) {
          primary.addSuppressed(lockFailure);
        }
      }
      OPEN_DATABASES.remove(owner.path);
      owner.references = 0;
      final Set<Database<?>> handles = MANAGER.sessions().asMap().get(owner.path);
      if (handles != null) {
        for (final Database<?> handle : Set.copyOf(handles)) {
          MANAGER.sessions().removeObject(owner.path, handle);
        }
      }
    }
  }

  private static @Nullable OpenDatabase<?> awaitDatabaseClose(final Path path) {
    assert Thread.holdsLock(Databases.class);
    checkNotRemoving(path);
    OpenDatabase<?> owner = OPEN_DATABASES.get(path);
    while (owner != null && owner.closing) {
      try {
        Databases.class.wait();
      } catch (final InterruptedException e) {
        Thread.currentThread().interrupt();
        throw new SirixThreadedException(e);
      }
      owner = OPEN_DATABASES.get(path);
      checkNotRemoving(path);
    }
    return owner;
  }

  private static void checkNotRemoving(final Path path) {
    assert Thread.holdsLock(Databases.class);
    if (REMOVING_DATABASES.contains(path)) {
      throw new IllegalStateException("Database cleanup is already in progress at " + path);
    }
  }

  static synchronized Map<Path, Set<Database<?>>> snapshotOpenDatabases() {
    final Map<Path, Set<Database<?>>> snapshot = new HashMap<>(MANAGER.sessions().asMap().size());
    MANAGER.sessions().asMap().forEach((path, handles) -> snapshot.put(path, Set.copyOf(handles)));
    return Map.copyOf(snapshot);
  }

  /**
   * Single global BufferManager shared across all databases and resources. This follows the
   * PostgreSQL/MySQL/SQL Server architecture pattern where a single buffer pool serves the entire
   * database server instance.
   * <p>
   * Cache keys include (databaseId, resourceId) to prevent collisions. Initialized lazily when first
   * database is opened.
   */
  private static volatile BufferManager GLOBAL_BUFFER_MANAGER = null;

  /**
   * Global RevisionEpochTracker for MVCC-aware eviction across all databases/resources. Tracks
   * minimum active revision globally. ClockSweepers use this to determine which pages can be safely
   * evicted.
   */
  private static volatile RevisionEpochTracker GLOBAL_EPOCH_TRACKER = null;

  /**
   * Database ids are PERSISTED in {@code dbsetting.obj} and key the global caches, so they must never
   * collide between two databases open in the same JVM. A monotonic counter cannot guarantee that (it
   * restarts per JVM while old ids live on disk, and file-copied databases carry the same id twice) —
   * mint random positive ids instead and track which directory claims each id; a second directory
   * presenting an already-claimed id is re-keyed on open.
   */
  private static final ConcurrentHashMap<Long, Path> CLAIMED_DATABASE_IDS = new ConcurrentHashMap<>();

  private static long mintDatabaseId(final Path databaseFile) {
    long id;
    do {
      id = ThreadLocalRandom.current().nextLong(1, Long.MAX_VALUE);
    } while (CLAIMED_DATABASE_IDS.putIfAbsent(id, databaseFile.toAbsolutePath().normalize()) != null);
    return id;
  }

  /**
   * Claims this database's persisted id for its directory; if another directory already holds the id
   * (file-copied database, or an id minted by a different JVM run), re-keys THIS database with a
   * fresh id so global cache entries can never be misattributed across databases.
   */
  private static void claimDatabaseId(final DatabaseConfiguration dbConfig) {
    final Path canonical = dbConfig.getDatabaseFile().toAbsolutePath().normalize();
    final long persistedId = dbConfig.getDatabaseId();
    final Path claimedBy = CLAIMED_DATABASE_IDS.putIfAbsent(persistedId, canonical);
    if (claimedBy != null && !claimedBy.equals(canonical)) {
      final long freshId = mintDatabaseId(canonical);
      logger.warn("Database id {} of {} is already claimed by {} — re-keying to {}.", persistedId, canonical, claimedBy,
          freshId);
      dbConfig.setDatabaseId(freshId);
      DatabaseConfiguration.serialize(dbConfig);
    }
  }

  /**
   * Manually wired component that manages database dependencies.
   */
  static final DatabaseManager MANAGER = DatabaseManagerFactory.create();

  public static void shutdown() {
    DatabaseNotifications.assertOutsideCallback();
    MANAGER.close();
    freeAllocatedMemory();
  }


  /**
   * Get the database type
   *
   * @param file the database file
   * @return the type of the database
   */
  public static DatabaseType getDatabaseType(final Path file) {
    return DatabaseConfiguration.deserialize(file).getDatabaseType();
  }

  /**
   * Creates an XML-database. This includes loading the database configuration, building up the
   * structure and preparing everything for login.
   *
   * @param dbConfig config which is used for the database, including storage location
   * @return {@code true} if the database was created, {@code false} if the directory already has
   *         contents, which stay as they are (TXN-617)
   * @throws SirixIOException if the filesystem refuses the creation; it names the path and the cause
   * @throws SirixDatabaseLockException if another process is creating the database
   * @throws SirixUsageException if the JVM lacks an option SirixDB needs; nothing is created
   */
  public static boolean createXmlDatabase(final DatabaseConfiguration dbConfig) {
    return createTheDatabase(dbConfig.setDatabaseType(DatabaseType.XML));
  }

  /**
   * Creates a JSON-database. This includes loading the database configuration, building up the
   * structure and preparing everything for login.
   *
   * @param dbConfig config which is used for the database, including storage location
   * @return {@code true} if the database was created, {@code false} if the directory already has
   *         contents, which stay as they are (TXN-617)
   * @throws SirixIOException if the filesystem refuses the creation; it names the path and the cause
   * @throws SirixDatabaseLockException if another process is creating the database
   * @throws SirixUsageException if the JVM lacks an option SirixDB needs; nothing is created
   */
  public static boolean createJsonDatabase(final DatabaseConfiguration dbConfig) {
    return createTheDatabase(dbConfig.setDatabaseType(DatabaseType.JSON));
  }

  /**
   * Create an XML database and open it without giving its ownership up in between, so that no other
   * process can use the new database first.
   *
   * @param dbConfig config which is used for the database, including storage location
   * @return the open, empty database, or {@code null} if the directory already has contents, which
   *         stay as they are (JAPI-311)
   * @throws SirixIOException if the filesystem refuses the creation; the path is free again
   * @throws SirixDatabaseLockException if another process is creating or using the database
   */
  public static @Nullable Database<XmlResourceSession> createAndOpenXmlDatabase(final DatabaseConfiguration dbConfig) {
    return createTheDatabase(dbConfig.setDatabaseType(DatabaseType.XML),
        (path, lock) -> openOwnedDatabase(path, lock, createAdminUser(), DatabaseType.XML));
  }

  /**
   * Create a JSON database and open it without giving its ownership up in between, so that no other
   * process can use the new database first.
   *
   * @param dbConfig config which is used for the database, including storage location
   * @return the open, empty database, or {@code null} if the directory already has contents, which
   *         stay as they are (JAPI-311)
   * @throws SirixIOException if the filesystem refuses the creation; the path is free again
   * @throws SirixDatabaseLockException if another process is creating or using the database
   */
  public static @Nullable Database<JsonResourceSession> createAndOpenJsonDatabase(
      final DatabaseConfiguration dbConfig) {
    return createTheDatabase(dbConfig.setDatabaseType(DatabaseType.JSON),
        (path, lock) -> openOwnedDatabase(path, lock, createAdminUser(), DatabaseType.JSON));
  }

  /** What becomes of the ownership of a database that has just been created. */
  @FunctionalInterface
  private interface NewDatabaseOwner<T> {
    /** Takes the ownership over, or fails and leaves it with the caller. */
    T take(Path canonicalPath, DatabaseLock ownership);
  }

  private static boolean createTheDatabase(final DatabaseConfiguration dbConfig) {
    return createTheDatabase(dbConfig, (path, ownership) -> {
      ownership.close();
      return path;
    }) != null;
  }

  private static <T> @Nullable T createTheDatabase(final DatabaseConfiguration dbConfig,
      final NewDatabaseOwner<T> owner) {
    requireNonNull(dbConfig);
    RuntimeRequirements.check();
    ResourceAccessScope.checkDatabase(dbConfig.getDatabaseFile(), true);
    if (isTaken(dbConfig.getDatabaseFile())) {
      return null;
    }
    // The exclusive database hold orders creation against removal and against every resource operation
    // in that database.
    try (var gate = MutationGate.acquireDatabase(dbConfig.getDatabaseFile())) {
      synchronized (Databases.class) {
        return createTheDatabaseUnderGate(dbConfig, owner);
      }
    }
  }

  /**
   * Preserve fail-fast lifecycle admission before waiting, without holding the monitor at the gate.
   */
  private static boolean isTaken(final Path path) {
    synchronized (Databases.class) {
      return Files.exists(path) && isExistingPathTaken(path);
    }
  }

  private static boolean isExistingPathTaken(final Path path) {
    try {
      if (hasDatabaseContents(path)) {
        return true;
      }
    } catch (final IOException e) {
      throw creationFailure(path, e);
    }
    checkNotRemoving(canonicalDatabasePath(path));
    return false;
  }

  private static <T> @Nullable T createTheDatabaseUnderGate(final DatabaseConfiguration dbConfig,
      final NewDatabaseOwner<T> owner) {
    initAllocator(dbConfig.getMaxSegmentAllocationSize());

    final Path databaseFile = dbConfig.getDatabaseFile();
    try {
      if (Files.exists(databaseFile) && hasDatabaseContents(databaseFile)) {
        return null;
      }
      // The new directory names are durable here; the entries created inside the database directory
      // below are covered by the settings replacement's barrier on it (TXN-616).
      DurableFiles.createDirectories(databaseFile);
    } catch (final IOException | RuntimeException e) {
      throw creationFailure(databaseFile, e);
    }

    final Path canonicalPath = canonicalDatabasePath(databaseFile);
    checkNotRemoving(canonicalPath);
    final DatabaseLock ownership = DatabaseLock.acquire(canonicalPath);
    boolean interrupted = false;
    Exception failure = null;
    T owned = null;
    try {
      try {
        // Another creator may have published the database after our initial empty-directory check.
        // Recheck while owning the lock before creating, serializing, or cleaning up any files.
        if (hasDatabaseContents(canonicalPath)) {
          return null;
        }
        try {
          createDatabaseFiles(dbConfig, canonicalPath);
          ResourceAccessScope.databaseCreated(dbConfig);
          owned = owner.take(canonicalPath, ownership);
        } catch (final IOException | RuntimeException creationFailure) {
          failure = creationFailure;
          interrupted = Thread.interrupted();
          // The directory holds nothing of this attempt afterwards (TXN-617).
          try {
            removeDatabaseFiles(canonicalPath);
          } catch (final IOException | RuntimeException cleanupFailure) {
            failure.addSuppressed(cleanupFailure);
          }
        }
      } catch (final IOException e) {
        throw creationFailure(canonicalPath, e);
      } finally {
        if (owned == null) {
          ownership.close();
        }
      }
      if (failure != null) {
        try {
          removeEmptyDatabaseDirectory(canonicalPath);
        } catch (final SirixIOException cleanupFailure) {
          failure.addSuppressed(cleanupFailure);
        }
        throw creationFailure(canonicalPath, failure);
      }
      return owned;
    } finally {
      if (interrupted) {
        Thread.currentThread().interrupt();
      }
    }
  }

  /** Create the files of a new database in a directory whose lock the caller holds. */
  private static void createDatabaseFiles(final DatabaseConfiguration dbConfig, final Path canonicalPath)
      throws IOException {
    for (final DatabaseConfiguration.DatabasePaths paths : DatabaseConfiguration.DatabasePaths.values()) {
      if (paths == DatabaseConfiguration.DatabasePaths.LOCK
          || paths == DatabaseConfiguration.DatabasePaths.CONFIG_BINARY) {
        // Acquiring ownership already created the persistent lock file. The settings appear complete, by
        // the rename below: after a crash an empty file would pass for a database that neither opens nor
        // can be removed (TXN-617).
        continue;
      }
      Files.createDirectory(canonicalPath.resolve(paths.getFile()));
    }
    if (dbConfig.getDatabaseId() == 0) {
      dbConfig.setDatabaseId(mintDatabaseId(canonicalPath));
    }
    DatabaseConfiguration.serialize(dbConfig);
  }

  private static SirixIOException creationFailure(final Path databaseFile, final Exception cause) {
    return new SirixIOException("Could not create database at " + databaseFile + ": " + cause, cause);
  }

  private static boolean hasDatabaseContents(final Path path) throws IOException {
    final Path lockPath = path.resolve(DatabaseConfiguration.DatabasePaths.LOCK.getFile());
    try (final Stream<Path> children = Files.list(path)) {
      return children.anyMatch(child -> !child.equals(lockPath));
    }
  }

  /**
   * Delete a database and all its data, force-closing its local handles first. If session or backend
   * cleanup fails, removal stops with ownership retained so cleanup can be retried.
   *
   * <p>
   * A running backup of the database refuses its removal at once and leaves it open (TXN-614).
   *
   * @param dbFile the database at this path should be deleted
   * @throws SirixIOException if Sirix fails to delete the database
   * @throws SirixDatabaseLockException if another process owns the database
   * @throws IllegalStateException if a backup of the database is in progress
   */
  // Throwable identity, not value equality, determines whether addSuppressed would suppress itself.
  @SuppressWarnings("ReferenceEquality")
  public static void removeDatabase(final Path dbFile) {
    DatabaseNotifications.assertMayRetireDatabase(dbFile);
    requireNonNull(dbFile);
    ResourceAccessScope.checkDatabaseRemoval(dbFile);
    synchronized (Databases.class) {
      if (!Files.exists(dbFile)) {
        return;
      }
      final Path path = canonicalDatabasePath(dbFile);
      checkNotRemoving(path);
      final OpenDatabase<?> owner = OPEN_DATABASES.get(path);
      if (owner != null) {
        // TXN-614: refused at once, before waiting for the gate or closing any handle.
        owner.localDatabase.backupPins().requireNoPins(path);
      }
    }
    // Removing a whole database takes the exclusive database hold, so it waits for every resource
    // operation in it: a store or load authorized against one of its resources must not have the
    // database removed between its check and its write.
    try (var gate = MutationGate.acquireDatabase(dbFile)) {
      removeDatabaseUnderGate(dbFile);
      ResourceAccessScope.removed(dbFile, null);
    }
  }

  private static void removeDatabaseUnderGate(final Path dbFile) {
    final Path path;
    final @Nullable OpenDatabase<?> owner;
    final Set<Database<?>> handles;
    final DatabaseLock lock;
    synchronized (Databases.class) {
      if (!Files.exists(dbFile)) {
        return;
      }
      path = canonicalDatabasePath(dbFile);
      owner = awaitDatabaseClose(path);
      if (owner == null) {
        handles = Set.of();
        lock = DatabaseLock.acquire(path);
      } else {
        final Set<Database<?>> registered = MANAGER.sessions().asMap().get(path);
        handles = registered == null
            ? Set.of()
            : Set.copyOf(registered);
        lock = owner.lock;
        owner.localDatabase.backupPins().beginDatabaseRemoval(path);
      }
      REMOVING_DATABASES.add(path);
    }
    try {
      if (owner != null) {
        forceCloseForRemoval(path, owner, handles);
      }
      removeDatabaseContents(path, owner, lock);
      removeEmptyDatabaseDirectory(path);
      freeAllocatedMemory();
    } finally {
      synchronized (Databases.class) {
        REMOVING_DATABASES.remove(path);
        if (owner != null) {
          owner.localDatabase.backupPins().endDatabaseRemoval();
        }
      }
    }
  }

  /**
   * Close every handle still open on a database about to be removed, then its instance. A close that
   * ended the instance despite failing releases its ownership before the failure propagates (TXN-615
   * clauses 7 and 8).
   */
  private static void forceCloseForRemoval(final Path path, final OpenDatabase<?> owner,
      final Set<Database<?>> handles) {
    logger.warn("removeDatabase({}): {} database handle(s) still open — force-closing before removal.", path,
        handles.size());
    closeHandlesForRemoval(handles);
    try {
      owner.database.close();
    } catch (final RuntimeException | Error closeFailure) {
      if (!owner.database.isOpen()) {
        releaseOwnership(owner, closeFailure);
      }
      throw closeFailure;
    }
  }

  /** Close each handle; rethrow the first failure, with the later ones suppressed. */
  private static void closeHandlesForRemoval(final Set<Database<?>> handles) {
    Throwable failure = null;
    for (final Database<?> handle : handles) {
      try {
        handle.close();
      } catch (final RuntimeException | Error e) {
        if (failure == null) {
          failure = e;
        } else if (failure != e) {
          failure.addSuppressed(e);
        }
      }
    }
    if (failure instanceof RuntimeException exception) {
      throw exception;
    }
    if (failure instanceof Error error) {
      throw error;
    }
  }

  /**
   * Remove a closed database's resources and files while holding its lock, then drop its
   * registration.
   */
  private static void removeDatabaseContents(final Path path, final @Nullable OpenDatabase<?> owner,
      final DatabaseLock lock) {
    try (lock) {
      if (DatabaseConfiguration.DatabasePaths.compareStructure(path) == 0) {
        final DatabaseConfiguration config = DatabaseConfiguration.deserialize(path);
        try (final Database<?> database = createLocalDatabase(config, createAdminUser())) {
          removeResources(database);
        }
        final long databaseId = config.getDatabaseId();
        clearCachesForDatabase(databaseId);
        CLAIMED_DATABASE_IDS.remove(databaseId, path);
      }
      SuperblockValidator.invalidateUnder(path);
      ProjectionIndexCatalog.invalidateUnder(path.toString());

      removeDatabaseFiles(path);
    } catch (final IOException e) {
      throw new SirixIOException("Could not remove database at " + path, e);
    } finally {
      if (owner != null) {
        synchronized (Databases.class) {
          OPEN_DATABASES.remove(path, owner);
        }
      }
    }
  }

  private static void removeDatabaseFiles(final Path path) throws IOException {
    // Settings first, durably: a crash during the deletions below leaves a directory that no longer
    // opens as a database and that removeDatabase can still clear (TXN-616).
    Files.deleteIfExists(path.resolve(DatabaseConfiguration.DatabasePaths.CONFIG_BINARY.getFile()));
    DurableFiles.syncDirectory(path);
    final Path lockPath = path.resolve(DatabaseConfiguration.DatabasePaths.LOCK.getFile());
    try (final Stream<Path> children = Files.list(path)) {
      for (final Path child : children.toList()) {
        if (!child.equals(lockPath)) {
          SirixFiles.recursiveRemove(child);
        }
      }
    }
    if (hasDatabaseContents(path)) {
      throw new DirectoryNotEmptyException(path.toString());
    }
    Files.deleteIfExists(lockPath);
  }

  private static void removeEmptyDatabaseDirectory(final Path path) {
    // Both lock channels must be closed before this deletion: Windows can keep the deleted .lock
    // entry pending until then. Only delete the empty directory, never a newer generation's files.
    try {
      Files.deleteIfExists(path);
    } catch (final DirectoryNotEmptyException e) {
      return;
    } catch (final IOException e) {
      throw new SirixIOException("Could not remove database directory at " + path, e);
    }
  }

  public static void freeAllocatedMemory() {
    // NOTE: BufferManager and ClockSweepers are NOT shut down here!
    // They follow PostgreSQL bgwriter pattern - run continuously until JVM shutdown.
    // This prevents race conditions when tests rapidly open/close sessions.
    //
    // Caches are deliberately KEPT WARM across database close: entries are keyed by
    // (databaseId, resourceId), and database ids are unique per directory within a JVM
    // (random mint + claim re-keying above), so a closed-and-reopened database finds its
    // still-valid immutable pages instead of re-reading everything from disk. The previous
    // clearAllCaches() here wiped EVERY warm cache once per request for request-scoped
    // open/close users (the REST server). Eviction is owned by the ClockSweepers; explicit
    // invalidation by removeDatabase/removeResource. Tests that mutate database FILES
    // out-of-band (crash/corruption simulations) must call clearGlobalCaches() to simulate
    // a cold process.
    //
    // NOTE: Don't clear epoch tracker - it's global state
    // NOTE: Don't free allocator - it's reused across tests
    // ClockSweepers continue running in background (daemon threads)
  }

  /**
   * Drops every entry from the global caches. NOT part of normal operation — for tests that modify
   * database files out-of-band (corruption/crash simulations) and need the next open to read from
   * disk like a freshly started process would.
   */
  public static void clearGlobalCaches() {
    if (GLOBAL_BUFFER_MANAGER != null) {
      logger.debug("Clearing global caches (BufferManager stays active)");
      GLOBAL_BUFFER_MANAGER.clearAllCaches();
    }
    AbstractResourceSession.clearRevisionInfoCache();
    SuperblockValidator.clear();
    // Path-keyed revision metadata (the RevisionFileData cache + the revision-index holders) is
    // populated at write time and survives session closes — a fresh process has neither, and a
    // warm copy completely masks out-of-band revisions-file damage from the next open.
    StorageType.clearRevisionMetadataCaches();
    // Per-resource durability claims of the lazy-revision-record profile (record-durability
    // watermark, tail-log ring snapshot, write-frontier snapshot) — a warm claim would mask
    // exactly the out-of-band file damage these tests inject.
    RevisionRecordDurability.clearAll();
    // Path-class-record sets, keyed by (resource, revision). A warm entry outlives the session,
    // the database and the resource itself, so a cold-restart test would still be served the
    // previous incarnation's path summary.
    JsonPCRCollector.invalidateCache();
  }

  /**
   * Drops one database's entries from the global caches — for explicit invalidation when its on-disk
   * state diverges from what was cached (crash-recovery truncation reuses file offsets).
   */
  public static void clearCachesForDatabase(final long databaseId) {
    if (GLOBAL_BUFFER_MANAGER != null) {
      GLOBAL_BUFFER_MANAGER.clearCachesForDatabase(databaseId);
    }
    AbstractResourceSession.invalidateRevisionInfoCache(databaseId);
  }

  /**
   * Drop every cached page of ONE resource — the scope a truncation actually invalidates.
   *
   * <p>
   * Prefer this over {@link #clearCachesForDatabase(long)} after a rollback or crash recovery.
   * Truncation is resource-scoped: it rewinds one resource's data file and the next commit reuses
   * those offsets, so only that resource's cached pages can go stale. Sweeping the whole database
   * additionally drops pages of SIBLING resources that were never truncated — and those pages can be
   * in active use, since the "no concurrent readers" precondition {@code Writer.truncateTo} documents
   * covers the resource being truncated, not its siblings.
   */
  public static void clearCachesForResource(final long databaseId, final long resourceId) {
    if (GLOBAL_BUFFER_MANAGER != null) {
      GLOBAL_BUFFER_MANAGER.clearCachesForResource(databaseId, resourceId);
    }
    AbstractResourceSession.invalidateRevisionInfoCache(databaseId, resourceId);
  }

  private static void removeResources(Database<?> database) {
    final var resourcePaths = database.listResources();
    for (final var resourcePath : resourcePaths) {
      database.removeResource(resourcePath.getFileName().toString());
    }
  }

  /**
   * Open an independently closeable handle to the shared database at the canonical path. One process
   * owns the database until its last handle closes; another process's open is refused. Each handle
   * retains its user's identity; resource sessions share storage and revision state.
   *
   * @param file determines where the database is located
   * @param user user used to open the database
   * @return {@link Database} instance.
   * @throws SirixIOException if an I/O exception occurs
   * @throws SirixUsageException if Sirix is not used properly
   * @throws SirixDatabaseLockException if another process owns the database
   * @throws NullPointerException if {@code file} is {@code null}
   */
  public static Database<XmlResourceSession> openXmlDatabase(final Path file, final User user) {
    return openDatabase(file, user, DatabaseType.XML);
  }

  /**
   * Open an independently closeable handle to the shared database at the canonical path. One process
   * owns the database until its last handle closes; another process's open is refused. Each handle
   * retains its user's identity; resource sessions share storage and revision state.
   *
   * @param file determines where the database is located
   * @param user the user who interacts with the db
   * @return {@link Database} instance.
   * @throws SirixIOException if an I/O exception occurs
   * @throws SirixUsageException if Sirix is not used properly
   * @throws SirixDatabaseLockException if another process owns the database
   * @throws NullPointerException if {@code file} is {@code null}
   */
  public static Database<JsonResourceSession> openJsonDatabase(final Path file, final User user) {
    return openDatabase(file, user, DatabaseType.JSON);
  }

  /**
   * Open an independently closeable handle to the shared database at the canonical path. One process
   * owns the database until its last handle closes; another process's open is refused.
   *
   * @param file determines where the database is located
   * @return {@link Database} instance.
   * @throws SirixIOException if an I/O exception occurs
   * @throws SirixUsageException if Sirix is not used properly
   * @throws SirixDatabaseLockException if another process owns the database
   * @throws NullPointerException if {@code file} is {@code null}
   */
  public static Database<JsonResourceSession> openJsonDatabase(final Path file) {
    return openDatabase(file, createAdminUser(), DatabaseType.JSON);
  }

  /**
   * Creates a reference to an admin user. Each call to this method will return a new user.
   *
   * @return A new admin user.
   */
  private static User createAdminUser() {
    return new User("admin", UUID.randomUUID());
  }

  /**
   * Open an independently closeable handle to the shared database at the canonical path. One process
   * owns the database until its last handle closes; another process's open is refused.
   *
   * @param file determines where the database is located
   * @return {@link Database} instance.
   * @throws SirixIOException if an I/O exception occurs
   * @throws SirixUsageException if Sirix is not used properly
   * @throws SirixDatabaseLockException if another process owns the database
   * @throws NullPointerException if {@code file} is {@code null}
   */
  public static Database<XmlResourceSession> openXmlDatabase(final Path file) {
    return openDatabase(file, createAdminUser(), DatabaseType.XML);
  }

  private static <M extends ResourceSession<R, W>, R extends NodeReadOnlyTrx & NodeCursor, W extends NodeTrx & NodeCursor> Database<M> openDatabase(
      final Path file, final User user, final DatabaseType databaseType) {
    requireNonNull(file);
    RuntimeRequirements.check();
    ResourceAccessScope.checkDatabase(file, false);
    requireNonNull(user);
    if (!Files.exists(file)) {
      throw new SirixUsageException("DB could not be opened (since it was not created?) at location", file.toString());
    }
    final Path canonicalPath = canonicalDatabasePath(file);

    synchronized (Databases.class) {
      final OpenDatabase<?> existing = awaitDatabaseClose(canonicalPath);
      if (existing != null) {
        checkDatabaseType(existing.database.getDatabaseConfig(), databaseType);
        // The persisted type is checked before reusing the typed database.
        @SuppressWarnings("unchecked")
        final OpenDatabase<M> owner = (OpenDatabase<M>) existing;
        return owner.newHandle(user);
      }

      // Acquire ownership before reading or rewriting configuration, recovering storage, or
      // publishing a database. A mere .lock file is not evidence that a process still owns it.
      final DatabaseLock lock = DatabaseLock.acquire(canonicalPath);
      try {
        return openOwnedDatabase(canonicalPath, lock, user, databaseType);
      } catch (final RuntimeException | Error e) {
        try {
          lock.close();
        } catch (final RuntimeException closeFailure) {
          e.addSuppressed(closeFailure);
        }
        throw e;
      }
    }
  }

  /**
   * Open the database whose lock the caller holds, inside the monitor of this class. The ownership
   * passes to the open database, or stays with the caller if this fails.
   */
  private static <M extends ResourceSession<R, W>, R extends NodeReadOnlyTrx & NodeCursor, W extends NodeTrx & NodeCursor> Database<M> openOwnedDatabase(
      final Path canonicalPath, final DatabaseLock lock, final User user, final DatabaseType databaseType) {
    final DatabaseConfiguration dbConfig = DatabaseConfiguration.deserialize(canonicalPath);
    checkDatabaseType(dbConfig, databaseType);
    final Database<M> database = createLocalDatabase(dbConfig, user);
    // A new instance holds no IN_MEMORY state: what an earlier one left on disk goes (TXN-615).
    ((LocalDatabase<?, ?>) database).retireInMemoryLeftovers();
    // An interrupted replacement is resolved before anything reads the resources (TXN-405).
    ((LocalDatabase<?, ?>) database).recoverInterruptedReplacements();
    final OpenDatabase<M> owner = new OpenDatabase<>(canonicalPath, database, lock);
    OPEN_DATABASES.put(canonicalPath, owner);
    return owner.newHandle(user);
  }

  private static Path canonicalDatabasePath(final Path path) {
    try {
      return path.toRealPath();
    } catch (final IOException e) {
      throw new SirixIOException("Could not resolve database path " + path, e);
    }
  }

  private static void checkDatabaseType(final DatabaseConfiguration config, final DatabaseType requested) {
    if (config.getDatabaseType() != requested) {
      throw new SirixUsageException("Database at " + config.getDatabaseFile() + " has type " + config.getDatabaseType()
          + "; requested " + requested);
    }
  }

  private static <T extends ResourceSession<? extends NodeReadOnlyTrx, ? extends NodeTrx>> Database<T> createLocalDatabase(
      final DatabaseConfiguration dbConfig, final User user) {
    if (dbConfig.getDatabaseId() == 0) {
      dbConfig.setDatabaseId(mintDatabaseId(dbConfig.getDatabaseFile()));
      DatabaseConfiguration.serialize(dbConfig);
    } else {
      claimDatabaseId(dbConfig);
    }
    initAllocator(dbConfig.getMaxSegmentAllocationSize());
    return dbConfig.getDatabaseType().createDatabase(dbConfig, user);
  }

  private static void initAllocator(final long requestedBytes) {
    final MemorySegmentAllocator allocator = Allocators.getInstance();
    allocator.init(requestedBytes);
    final long effectiveBytes = allocator.getMaxBufferSize();
    if (effectiveBytes != requestedBytes) {
      logger.warn(
          "Allocator startup request: {} bytes; effective process allowance: {} bytes. "
              + "The first initialization wins; later database requests do not resize it.",
          requestedBytes, effectiveBytes);
    }
    if (MANAGER.sessions().isEmpty()) {
      initializeGlobalBufferManager(effectiveBytes);
    }
  }

  /**
   * Determines if a database already exists.
   *
   * @param dbPath database path
   * @return {@code true}, if database exists, {@code false} otherwise
   */
  public static synchronized boolean existsDatabase(final Path dbPath) {
    return Files.exists(dbPath) && DatabaseConfiguration.DatabasePaths.compareStructure(dbPath) == 0;
  }

  /**
   * Removed system property (MEM-201): it capped the record page cache. The frame caches share the
   * allocator's frame budget and none has a cap; initialization fails when this property is set.
   */
  public static final String PROP_RECORD_PAGE_CACHE = "sirix.cache.recordPage";

  /**
   * Removed system property (MEM-201): it capped the record page fragment cache. Initialization fails
   * when this property is set.
   */
  public static final String PROP_RECORD_PAGE_FRAGMENT_CACHE = "sirix.cache.recordPageFragment";

  /**
   * Deprecated estimated metadata bytes: one entry per 1,000 bytes, minimum one entry. Prefer
   * {@link PageCache#MAX_ENTRIES_PROPERTY}, which takes precedence. This is a count-based cache, not
   * a retained-heap byte cap; the default is 50,000 entries.
   */
  public static final String PROP_PAGE_CACHE = PageCache.LEGACY_BYTES_PROPERTY;

  /**
   * System property for the revision-root page cache capacity in ENTRIES (not bytes). One entry
   * caches one revision's root page; histories longer than the cap thrash under random point-in-time
   * access (every miss re-reads and re-deserializes the root page). Example:
   * -Dsirix.cache.revisionRoot.max.entries=100000
   */
  public static final String PROP_REVISION_ROOT_CACHE_ENTRIES = "sirix.cache.revisionRoot.max.entries";

  /**
   * Default revision-root page cache capacity in entries. A cached root retains its
   * PageReference/fragment-key structure (roughly 1–3 KB each), so 20k entries bound the cache to
   * tens of MB of heap while covering histories 4x longer than the old 5,000-entry cap; deployments
   * with longer histories under random point-in-time access should raise
   * {@link #PROP_REVISION_ROOT_CACHE_ENTRIES}.
   */
  private static final int DEFAULT_REVISION_ROOT_CACHE_ENTRIES = BufferManagerImpl.DEFAULT_REVISION_ROOT_CACHE_ENTRIES;

  /**
   * Initialize the global BufferManager. Called when the first database is opened.
   * <p>
   * The record-page, record-fragment and frame-holding HOT caches share the allocator's frame budget
   * and have no cap of their own (MEM-201); {@code sirix.cache.recordPage} and
   * {@code sirix.cache.recordPageFragment}, their caps in earlier versions, are refused when set.
   * System properties size the other caches:
   * <ul>
   * <li>{@code -Dsirix.cache.page.max.entries=<entries>} - Metadata entry cap (default: 50,000).
   * Legacy {@code sirix.cache.page} estimates one entry per 1,000 bytes.</li>
   * <li>{@code -Dsirix.cache.revisionRoot.max.entries=<entries>} - Revision-root page cache capacity
   * in entries (default: 20,000)</li>
   * </ul>
   *
   * @param maxSegmentAllocationSize the maximum memory budget for the allocator
   */
  private static synchronized void initializeGlobalBufferManager(final long maxSegmentAllocationSize) {
    if (GLOBAL_BUFFER_MANAGER == null) {
      final long budgetBytes = maxSegmentAllocationSize;
      final long defaultPageCacheBytes = PageCache.DEFAULT_MAX_ENTRIES * PageCache.LEGACY_BYTES_PER_ENTRY;
      final long maxPageCacheBytes = defaultPageCacheBytes; // PageCache resolves both operator overrides.

      // Fixed sizes (don't scale with budget). The old fixed 5,000-entry revision-root cap
      // silently thrashed any history longer than that under random point-in-time access;
      // the default is larger now and, unlike before, overridable for long histories.
      final int maxRevisionRootPageCache =
          ConfigurationProperties.positiveInt(PROP_REVISION_ROOT_CACHE_ENTRIES, DEFAULT_REVISION_ROOT_CACHE_ENTRIES);
      final int maxNamesCacheSize = BufferManagerImpl.NAMES_CACHE_ENTRIES;
      final int maxPathSummaryCacheSize = BufferManagerImpl.PATH_SUMMARY_CACHE_ENTRIES;

      logger.info("Initializing global BufferManager with effective allocator allowance: {} bytes", budgetBytes);
      logger.info("  - RevisionRootPageCache size: {} entries{}", maxRevisionRootPageCache,
          System.getProperty(PROP_REVISION_ROOT_CACHE_ENTRIES) != null
              ? " (user-configured)"
              : " (default)");
      logger.info("  - NamesCache size: {} (fixed)", maxNamesCacheSize);
      logger.info("  - PathSummaryCache size: {} (fixed)", maxPathSummaryCacheSize);

      GLOBAL_BUFFER_MANAGER = new BufferManagerImpl(maxPageCacheBytes, budgetBytes, maxRevisionRootPageCache,
          System::getProperty, HeapCacheBudget.global());

      // Initialize global epoch tracker (large slot count for all databases/resources)
      GLOBAL_EPOCH_TRACKER = new RevisionEpochTracker(RevisionEpochTracker.defaultSlotCount());
      GLOBAL_EPOCH_TRACKER.setLastCommittedRevision(0);

      // Start GLOBAL ClockSweeper threads (PostgreSQL bgwriter pattern)
      // These run continuously until DBMS shutdown
      if (GLOBAL_BUFFER_MANAGER instanceof BufferManagerImpl bufferMgrImpl) {
        bufferMgrImpl.startClockSweepers(GLOBAL_EPOCH_TRACKER);
      }

      logger.info("GLOBAL ClockSweeper threads started (PostgreSQL bgwriter pattern)");
    }
  }

  /**
   * Get the global BufferManager instance directly.
   * 
   * @return the single global BufferManager instance
   */
  public static BufferManager getGlobalBufferManager() {
    RuntimeRequirements.check();
    if (GLOBAL_BUFFER_MANAGER == null) {
      // Initialize with default if called before any database is opened
      initAllocator(DatabaseConfiguration.defaultSegmentAllocationSize());
    }
    return GLOBAL_BUFFER_MANAGER;
  }

  /**
   * Peek the global BufferManager without forcing initialization. Returns {@code null} when no
   * database has been opened yet. Use this from observability code paths (metrics scrape, JFR
   * samplers) so that a poll on an idle server does not eagerly allocate the default 2 GB buffer
   * pool.
   */
  public static @Nullable BufferManager peekGlobalBufferManager() {
    return GLOBAL_BUFFER_MANAGER;
  }

  /**
   * Get the global RevisionEpochTracker instance. All resource sessions register their active
   * revisions with this global tracker. This follows PostgreSQL pattern for MVCC snapshot tracking.
   *
   * @return the single global RevisionEpochTracker instance
   */
  public static RevisionEpochTracker getGlobalEpochTracker() {
    if (GLOBAL_EPOCH_TRACKER == null) {
      // Initialize with default if called before BufferManager is initialized
      GLOBAL_EPOCH_TRACKER = new RevisionEpochTracker(RevisionEpochTracker.defaultSlotCount());
      GLOBAL_EPOCH_TRACKER.setLastCommittedRevision(0);
    }
    return GLOBAL_EPOCH_TRACKER;
  }

  /**
   * Reinitialize the global BufferManager with custom cache sizes.
   * <p>
   * <b>FOR TESTING ONLY!</b> This method is intended for benchmarking and performance testing. It
   * should NOT be called in production code as it replaces the global buffer manager, which can cause
   * issues with existing database connections.
   * <p>
   * Must be called BEFORE opening any database, or after all databases are closed.
   *
   * @param recordPageCacheBytes cap in bytes of the record page cache, which no configuration can set
   *        (MEM-201); non-positive for no cap, as in a database's buffer manager
   * @param recordPageFragmentCacheBytes cap in bytes of the record page fragment cache, which no
   *        configuration can set; non-positive for no cap
   */
  public static synchronized void reinitializeBufferManagerForTesting(long recordPageCacheBytes,
      long recordPageFragmentCacheBytes) {
    reinitializeBufferManagerForTesting(recordPageCacheBytes, recordPageFragmentCacheBytes,
        PageCache.DEFAULT_MAX_ENTRIES * PageCache.LEGACY_BYTES_PER_ENTRY);
  }

  /**
   * Reinitialize the global BufferManager with custom cache sizes.
   * <p>
   * <b>FOR TESTING ONLY!</b> This method is intended for benchmarking and performance testing. It
   * should NOT be called in production code as it replaces the global buffer manager, which can cause
   * issues with existing database connections.
   * <p>
   * Must be called BEFORE opening any database, or after all databases are closed.
   *
   * @param recordPageCacheBytes cap in bytes of the record page cache, which no configuration can set
   *        (MEM-201); non-positive for no cap, as in a database's buffer manager
   * @param recordPageFragmentCacheBytes cap in bytes of the record page fragment cache, which no
   *        configuration can set; non-positive for no cap
   * @param pageCacheBytes legacy metadata estimate (1,000 bytes per entry), subject to entry-count
   *        override
   */
  public static synchronized void reinitializeBufferManagerForTesting(long recordPageCacheBytes,
      long recordPageFragmentCacheBytes, long pageCacheBytes) {
    if (!MANAGER.sessions().isEmpty()) {
      throw new IllegalStateException("Cannot reinitialize BufferManager while databases are open");
    }

    // Shutdown existing buffer manager if present
    if (GLOBAL_BUFFER_MANAGER != null) {
      try {
        GLOBAL_BUFFER_MANAGER.close();
      } catch (Exception e) {
        logger.warn("Error closing existing BufferManager: {}", e.getMessage());
      }
      GLOBAL_BUFFER_MANAGER = null;
    }

    // Fixed sizes (same as default initialization)
    int maxRevisionRootPageCache =
        ConfigurationProperties.positiveInt(PROP_REVISION_ROOT_CACHE_ENTRIES, DEFAULT_REVISION_ROOT_CACHE_ENTRIES);

    logger.info("Reinitializing BufferManager for testing:");
    logger.info("  - RecordPageCache: {} bytes ({} MB)", recordPageCacheBytes, recordPageCacheBytes / (1024 * 1024));
    logger.info("  - RecordPageFragmentCache: {} bytes ({} MB)", recordPageFragmentCacheBytes,
        recordPageFragmentCacheBytes / (1024 * 1024));
    logger.info("  - PageCache legacy estimate: {} bytes; effective entry cap logged by PageCache", pageCacheBytes);

    GLOBAL_BUFFER_MANAGER = BufferManagerImpl.withTestCaps(pageCacheBytes, Allocators.getInstance().getMaxBufferSize(),
        maxRevisionRootPageCache, recordPageCacheBytes, recordPageFragmentCacheBytes, HeapCacheBudget.global());

    // Initialize global epoch tracker
    if (GLOBAL_EPOCH_TRACKER == null) {
      GLOBAL_EPOCH_TRACKER = new RevisionEpochTracker(RevisionEpochTracker.defaultSlotCount());
      GLOBAL_EPOCH_TRACKER.setLastCommittedRevision(0);
    }

    // Start ClockSweeper threads
    if (GLOBAL_BUFFER_MANAGER instanceof BufferManagerImpl bufferMgrImpl) {
      bufferMgrImpl.startClockSweepers(GLOBAL_EPOCH_TRACKER);
    }

    logger.info("BufferManager reinitialized for testing");
  }

}
