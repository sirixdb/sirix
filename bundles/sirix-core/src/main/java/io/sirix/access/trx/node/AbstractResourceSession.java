package io.sirix.access.trx.node;

import io.sirix.axis.temporal.RecordRevisionsLookup;
import io.sirix.page.StoredOverflowPages;
import io.sirix.page.StoreFeatures;
import io.sirix.access.ReadTransactionScope;
import io.sirix.access.ResourceAccessScope;

import io.sirix.index.aggregate.DerivedIndexMaintainer;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.IntConsumer;
import java.util.function.IntFunction;
import java.util.function.Consumer;

import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import io.sirix.utils.CommitTimestamps;
import io.brackit.query.jdm.DocumentException;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.ResourceStore;
import io.sirix.access.User;
import io.sirix.access.trx.node.xml.XmlResourceSessionImpl;
import io.sirix.access.trx.page.NodeStorageEngineReader;
import io.sirix.access.trx.page.ResourceShapes;
import io.sirix.access.trx.page.StorageEngineWriterFactory;
import io.sirix.access.trx.RevisionEpochTracker;
import io.sirix.api.CommitOutcome;
import io.sirix.api.NodeCursor;
import io.sirix.api.NodeReadOnlyTrx;
import io.sirix.api.NodeTrx;
import io.sirix.api.RecordHistoryVisitor;
import io.sirix.api.RecordRunVisitor;
import io.sirix.api.ResourceSession;
import io.sirix.api.RevisionInfo;
import io.sirix.api.StorageEngineReader;
import io.sirix.api.StorageEngineWriter;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.cache.BufferManager;
import io.sirix.cache.ShardedPageCache;
import io.sirix.exception.CommitOutcomeUnknownException;
import io.sirix.exception.SirixException;
import io.sirix.exception.SirixIOException;
import io.sirix.exception.SirixThreadedException;
import io.sirix.exception.SirixUsageException;
import io.sirix.index.IndexDef;
import io.sirix.index.IndexType;
import io.sirix.index.Indexes;
import io.sirix.index.hot.HOTCommitNormalizer;
import io.sirix.index.interval.ValidTimeReadCache;
import io.sirix.index.path.summary.PathSummaryReader;
import io.sirix.io.DurabilityFence;
import io.sirix.io.IOStorage;
import io.sirix.io.Reader;
import io.sirix.io.RecoveryMarker;
import io.sirix.io.RevisionIndex;
import io.sirix.io.RevisionIndexHolder;
import io.sirix.io.StorageType;
import io.sirix.io.TextFileChecksum;
import io.sirix.io.Writer;
import io.sirix.metrics.TransactionMetrics;
import io.sirix.node.interfaces.DataRecord;
import io.sirix.node.interfaces.Node;
import io.sirix.page.RevisionRootPage;
import io.sirix.page.UberPage;
import io.sirix.settings.Fixed;
import it.unimi.dsi.fastutil.ints.Int2ObjectLinkedOpenHashMap;
import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.FileAlreadyExistsException;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.Map;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.atomic.LongAdder;
import java.util.concurrent.locks.Lock;
import java.util.concurrent.locks.ReentrantLock;
import io.sirix.access.DatabaseNotifications;
import io.sirix.access.ReplacementNames;

import static io.sirix.utils.Preconditions.checkArgument;
import static java.util.Objects.requireNonNull;

/**
 * Resource lifecycle ownership. Writer admission acquires its permit without holding the session
 * monitor, then revalidates and registers under that monitor. Teardown snapshots under the monitor,
 * performs node cleanup and scheduler fences outside it, then finalizes independent owners under
 * the monitor. Owner removal and permit release are atomic; no permit wait may retain the monitor.
 */
@SuppressWarnings("ConstantValue")
public abstract class AbstractResourceSession<R extends NodeReadOnlyTrx & NodeCursor, W extends NodeTrx & NodeCursor>
    implements ResourceSession<R, W>, InternalResourceSession<R, W>, ReadTransactionScope.Participant {

  private volatile @Nullable ValidTimeReadCache validTimeReadCache;

  /** Confined to the exclusive writer; survives its per-commit storage-writer replacement. */
  private HOTCommitNormalizer.@Nullable Scratch hotCommitScratch;

  @Override
  public final HOTCommitNormalizer.Scratch getHOTCommitScratch() {
    assertNotClosed();
    if (hotCommitScratch == null) {
      hotCommitScratch = new HOTCommitNormalizer.Scratch();
    }
    return hotCommitScratch;
  }

  private final DatabaseNotifications notifications;
  private final ConcurrentMap<Integer, InternalNodeTrx<?>> resourceWriters;
  // runStorageMaintenance always restores the prior value in finally; null releases the writer.
  @SuppressWarnings("java:S5164")
  private final ThreadLocal<@Nullable InternalNodeTrx<?>> historyExecution = new ThreadLocal<>();

  @Override
  public final DatabaseNotifications getNotifications() {
    return notifications;
  }

  @Override
  public final void assertNotInCommitCallback() {
    notifications.assertNotInCallback();
  }

  @Override
  public final void assertCanRetire() {
    assertCanRetire(null);
  }

  @Override
  public final void assertCanClose() {
    if (sharedSession == null) {
      // The session of the database itself: every writer of the resource works on it.
      assertCanRetire();
      return;
    }
    assertNotInCommitCallback();
    for (final Map.Entry<Integer, InternalNodeTrx<?>> entry : resourceWriters.entrySet()) {
      final InternalNodeTrx<?> writer = entry.getValue();
      if (writer.commitsByItself() || nodeTrxMap.get(entry.getKey()) == writer) {
        writer.assertCanClose();
      }
    }
  }

  private void assertCanRetire(final @Nullable InternalNodeTrx<?> executionOwner) {
    assertNotInCommitCallback();
    for (final InternalNodeTrx<?> writer : resourceWriters.values()) {
      if (writer != executionOwner) {
        writer.assertCanClose();
      }
    }
  }

  @Override
  public final void runPreCommitCallback(final Runnable callback) {
    notifications.runPreCommit(callback);
  }

  @Override
  public final void enqueueNotification(final int revision, final IntConsumer callback) {
    if (isClosed || closeAttempts != 0) {
      LOGGER.warn("Dropping a notification from a closing resource session");
      return;
    }
    notifications.submit(resourceConfig.getID(), revision, publishedRevision -> {
      if (isClosed) {
        LOGGER.warn("Dropping a deferred notification from a closed resource session");
      } else {
        callback.accept(publishedRevision);
      }
    });
  }

  @Override
  public final DatabaseNotifications.Retirement retireHistory(final int revision) {
    assertCanRetire(historyExecution.get());
    return notifications.retireHistory(resourceConfig.getID(), revision);
  }

  @Override
  public final @Nullable InternalNodeTrx<?> enterHistoryRetirement(final InternalNodeTrx<?> owner) {
    final @Nullable InternalNodeTrx<?> previous = historyExecution.get();
    historyExecution.set(requireNonNull(owner));
    return previous;
  }

  @Override
  public final void exitHistoryRetirement(final @Nullable InternalNodeTrx<?> previous) {
    historyExecution.set(previous);
  }

  @Override
  public final boolean isHistoryRetirementOwner(final InternalNodeTrx<?> owner) {
    return historyExecution.get() == owner;
  }

  @Override
  public final ValidTimeReadCache getValidTimeReadCache() {
    assertNotClosed();
    ValidTimeReadCache cache = validTimeReadCache;
    if (cache == null) {
      synchronized (this) {
        assertNotClosed();
        cache = validTimeReadCache;
        if (cache == null) {
          cache = new ValidTimeReadCache();
          validTimeReadCache = cache;
        }
      }
    }
    return cache;
  }

  private static final Logger LOGGER = LoggerFactory.getLogger(AbstractResourceSession.class);

  /**
   * Feature flag for optimized revision search using SIMD/Eytzinger layout. Set to false to use
   * legacy binary search (for rollback if needed).
   */
  private static final boolean USE_OPTIMIZED_REVISION_SEARCH =
      Boolean.parseBoolean(System.getProperty("sirix.optimizedRevisionSearch", "true"));

  /**
   * Write lock to assure only one exclusive write transaction exists.
   */
  final Semaphore writeLock;

  private record RecoveryIdentity(long databaseId, long resourceId) {
  }

  private static final ConcurrentMap<Path, RecoveryIdentity> RECOVERY_REQUIRED = new ConcurrentHashMap<>();

  /** Process-local recovery owners retained in memory; observed by resource-retirement budgets. */
  public static int retainedCommitRecoveryOwners() {
    return RECOVERY_REQUIRED.size();
  }

  private final RecoveryIdentity recoveryIdentity;

  /**
   * The directory whose {@link DurabilityFence} fences this resource: {@code null} until the fence is
   * first asked for, and always for {@code IN_MEMORY}, which has no durability to lose. The fence is
   * looked up by this key each time, so that discarding it ends it for every session.
   * {@code spec: TXN-705}
   */
  private @Nullable Path durabilityFenceDirectory;

  /** The recovery marker of this resource, {@code null} until it is first asked for. */
  private @Nullable Path commitFile;

  public static void forgetCommitRecovery(final Path resource) {
    // One marker per resource: deletion must not scan unrelated recovery owners.
    RECOVERY_REQUIRED.remove(RecoveryMarker.of(resource));
  }

  // Volatile publishes the callback; test callbacks synchronize their own captured state.
  @SuppressWarnings("java:S3077")
  static volatile @Nullable Consumer<String> recoveryTestHook;

  private static void notifyRecoveryTestHook(final String stage) {
    final Consumer<String> hook = recoveryTestHook;
    if (hook != null) {
      hook.accept(stage);
    }
  }

  private final CopyOnWriteArrayList<IntConsumer> revisionListeners;
  private final CopyOnWriteArrayList<IntConsumer> revisionSignals;
  private @Nullable Runnable derivedInitializer;
  private volatile DerivedIndexMaintainer.@Nullable Resource derivedResource;
  private boolean retainedForDerivedIndexes;

  public final void initializeDerivedIndexesWith(final Runnable initializer) {
    derivedInitializer = requireNonNull(initializer);
  }

  public final void enableDerivedIndexes() {
    if (sharedSession != null) {
      sharedSession.enableDerivedIndexes();
    } else if (derivedResource == null && derivedInitializer != null) {
      derivedInitializer.run();
    }
  }

  public final synchronized void retainForDerivedIndexes() {
    assertNotClosing();
    assertNotClosed();
    retainedForDerivedIndexes = true;
  }

  public final void setDerivedResource(final DerivedIndexMaintainer.Resource resource) {
    derivedResource = requireNonNull(resource);
  }

  @Override
  public final @Nullable StorageEngineReader openDerivedIndexReader(final StorageEngineReader source) {
    final DerivedIndexMaintainer.Resource resource = sharedSession == null
        ? derivedResource
        : sharedSession.derivedResource;
    return resource == null
        ? null
        : resource.openReader(source);
  }

  public final StoreFeatures getStoreFeatures() {
    return lastCommittedUberPage.get().getFeatures();
  }

  public final DerivedIndexMaintainer.@Nullable Resource getDerivedResource() {
    return sharedSession == null
        ? derivedResource
        : sharedSession.derivedResource;
  }

  /**
   * Strong reference to uber page before the begin of a write transaction.
   */
  final AtomicReference<UberPage> lastCommittedUberPage;

  /**
   * Remember all running node transactions (both read and write).
   */
  final ConcurrentMap<Integer, R> nodeTrxMap;

  /**
   * Remember all running storage engine instances (both readers and writers).
   */
  final ConcurrentMap<Integer, StorageEngineReader> storageEngineReaderMap;

  /**
   * Remember the write separately because of the concurrent writes.
   */
  final ConcurrentMap<Integer, StorageEngineWriter> storageEngineWriterMap;

  /**
   * Cache key for {@link #REVISION_INFO_CACHE}: database ids are random positive longs persisted per
   * database and claimed per directory in-JVM, and a cache identity stands for one history of one
   * resource — so a key can never be misattributed across resources or across a truncation.
   */
  private record RevisionInfoKey(long databaseId, long cacheIdentity, int revision) {
  }

  /**
   * GLOBAL cache of (databaseId, resourceId, revision) → {@link RevisionInfo} (author, timestamp,
   * commit message). A committed revision is immutable, so an entry never has to be invalidated by
   * new commits (they add new keys). The cache is static because REST closes the session per request
   * — a per-session cache re-read one {@code RevisionRootPage} per revision on EVERY {@code /history}
   * call; the global cache only pays I/O for revisions not yet seen by this JVM. Invalidation:
   * resource removal drops the (databaseId, resourceId) slice, database removal and crash-recovery
   * truncation drop the databaseId slice, {@code Databases.clearGlobalCaches()} (cold-process
   * simulation in tests) drops everything.
   */
  private static final Cache<RevisionInfoKey, RevisionInfo> REVISION_INFO_CACHE =
      Caffeine.newBuilder().maximumSize(100_000).build();

  /** Shared empty result for history-timestamp queries on resources without user revisions. */
  private static final long[] EMPTY_LONG_ARRAY = new long[0];

  /** Shared empty result for record-change-revision queries. */
  private static final int[] EMPTY_INT_ARRAY = new int[0];

  /** Shared zero-length array for {@link java.util.Collection#toArray(Object[])} of futures. */
  private static final CompletableFuture<?>[] EMPTY_FUTURES = new CompletableFuture[0];

  /** The catalogue revision of a revision with no index catalogue at or below it. */
  private static final int NO_INDEX_CATALOGUE = -1;

  private static final int PARSED_INDEX_CATALOGUE_CACHE_SIZE = 64;

  /** Listings of {@code indexes/} taken by {@link #listIndexCatalogueRevisions}, process-wide. */
  private static final LongAdder INDEX_CATALOGUE_DIRECTORY_LISTINGS = new LongAdder();

  /**
   * Catalogue files written and reported through {@link #recordSerializedIndexCatalogueRevision},
   * process-wide.
   */
  private static final LongAdder INDEX_CATALOGUE_FILES_WRITTEN = new LongAdder();

  /** Drops one database's entries from the global revision-info cache. */
  public static void invalidateRevisionInfoCache(final long databaseId) {
    REVISION_INFO_CACHE.asMap().keySet().removeIf(key -> key.databaseId() == databaseId);
  }

  /** Drops one resource's entries from the global revision-info cache. */
  public static void invalidateRevisionInfoCache(final long databaseId, final long cacheIdentity) {
    REVISION_INFO_CACHE.asMap()
                       .keySet()
                       .removeIf(key -> key.databaseId() == databaseId && key.cacheIdentity() == cacheIdentity);
  }

  /** Drops every entry from the global revision-info cache — cold-process simulation for tests. */
  public static void clearRevisionInfoCache() {
    REVISION_INFO_CACHE.invalidateAll();
  }

  /**
   * Lock for blocking the commit.
   */
  private final Lock commitLock;

  /**
   * Resource configuration.
   */
  final ResourceConfiguration resourceConfig;

  /**
   * Factory for all interactions with the storage.
   */
  final IOStorage storage;

  /**
   * Atomic counter for concurrent generation of transaction ids, shared by node transactions and
   * storage engine readers/writers alike.
   *
   * <p>
   * ONE counter, deliberately: node trx ids key {@link #nodeTrxMap} and
   * {@link #storageEngineWriterMap}, storage engine ids key {@link #storageEngineReaderMap}, and
   * close paths cross between them (a node trx closes its storage engine reader; a storage engine
   * reader consults the node trx bookkeeping). Two independent counters made those two id spaces
   * collide numerically while meaning different things, so a close could skip its own entry (the map
   * grew for the session's lifetime) or evict a live, unrelated one. A single monotonic counter makes
   * an id unique across BOTH spaces, which is what every cross-map lookup here already assumed. Ids
   * also stay unique in pin diagnostics and logs, where they identify a transaction, not a slot in
   * some space.
   *
   * <p>
   * A read-write node transaction still shares one id with its bound storage engine writer — that is
   * a single {@code incrementAndGet} used for both, not a collision.
   */
  private final AtomicInteger trxIDCounter;

  /**
   * Per-thread shared read-only transactions for parallel query execution. Key: (threadId, revision)
   * → one read-only trx per worker thread per revision.
   */
  private final ConcurrentHashMap<SharedTrxKey, R> sharedTrxMap;

  /**
   * Coordinates the opening of readers with explicit truncation; one per resource, shared by the
   * database-owned session and all its user sessions.
   */
  private final TruncationFence truncationFence;

  /**
   * The sorted revisions of every catalogue file of this resource, once any of its sessions has
   * listed {@code indexes/}, extended by every file their writers serialize since. See
   * {@link #resolveIndexCatalogueRevision}.
   */
  @SuppressWarnings("ArrayRecordComponent") // Primitive revisions are searched directly; record equality is not used.
  private record CatalogueRevisions(int[] revisions, boolean listed) {
  }

  private final AtomicReference<CatalogueRevisions> knownIndexCatalogueRevisions;

  private final ResourceShapes shapes;

  /**
   * The parsed definitions of recent catalogue files this resource's sessions have read, by the
   * file's revision, shared between handles for the lifetime of their shared resource session. See
   * {@link #parsedIndexCatalogue} for isolation and invalidation requirements.
   */
  private final Int2ObjectLinkedOpenHashMap<List<IndexDef>> parsedIndexCatalogues;

  /**
   * Determines if session was closed.
   */
  volatile boolean isClosed;

  private volatile int closeAttempts;

  /**
   * The cache of in-memory pages shared amongst all manager / resource transactions.
   */
  final BufferManager bufferManager;

  /**
   * Tracks the minimum active revision for MVCC-aware page eviction. NOTE: This is now the GLOBAL
   * epoch tracker shared across all databases/resources. Each session registers its active revisions
   * with the global tracker.
   */
  final RevisionEpochTracker revisionEpochTracker;

  /**
   * The resource store with which this manager has been created.
   */
  final ResourceStore<? extends ResourceSession<? extends NodeReadOnlyTrx, ? extends NodeTrx>> resourceStore;

  /**
   * The user interacting with SirixDB.
   */
  final User user;

  /** The database-owned session that owns storage and the shared committed-revision state. */
  private final @Nullable AbstractResourceSession<R, W> sharedSession;

  /** Number of handle sessions using this database-owned session; guarded by its monitor. */
  private int userSessionCount;

  /**
   * A factory that creates new {@link StorageEngineWriter} instances.
   */
  private final StorageEngineWriterFactory storageEngineWriterFactory;

  /**
   * ID Generation exception message for duplicate ID.
   */
  private final String ID_GENERATION_EXCEPTION = "ID generation is bogus because of duplicate ID.";

  /**
   * Creates a new instance of this class.
   *
   * @param resourceStore the resource store with which this session has been created
   * @param resourceConf {@link DatabaseConfiguration} for general setting about the storage
   * @param bufferManager the cache of in-memory pages shared amongst all resource sessions and
   *        transactions
   * @param storage the I/O backed storage backend
   * @param uberPage holds a reference to the revision root page tree
   * @param writeLock allow for concurrent writes
   * @param user the user tied to the resource session
   * @param storageEngineWriterFactory A factory that creates new {@link StorageEngineWriter}
   *        instances.
   * @throws SirixException if Sirix encounters an exception
   */
  protected AbstractResourceSession(final ResourceStore<? extends ResourceSession<R, W>> resourceStore,
      final ResourceConfiguration resourceConf, final BufferManager bufferManager, final IOStorage storage,
      final UberPage uberPage, final Semaphore writeLock, final @Nullable User user,
      final StorageEngineWriterFactory storageEngineWriterFactory) {
    this.resourceStore = requireNonNull(resourceStore);
    resourceConfig = requireNonNull(resourceConf);
    recoveryIdentity = new RecoveryIdentity(resourceConf.getDatabaseId(), resourceConf.getID());
    this.bufferManager = requireNonNull(bufferManager);
    this.storage = requireNonNull(storage);
    this.storageEngineWriterFactory = storageEngineWriterFactory;

    nodeTrxMap = new ConcurrentHashMap<>();
    storageEngineReaderMap = new ConcurrentHashMap<>();
    storageEngineWriterMap = new ConcurrentHashMap<>();

    trxIDCounter = new AtomicInteger();
    commitLock = new ReentrantLock(false);
    sharedTrxMap = new ConcurrentHashMap<>();

    this.writeLock = requireNonNull(writeLock);

    uberPage.getFeatures().requireReadable();
    lastCommittedUberPage = new AtomicReference<>(uberPage);
    revisionListeners = new CopyOnWriteArrayList<>();
    revisionSignals = new CopyOnWriteArrayList<>();
    notifications = requireNonNull(resourceStore.getNotifications());
    resourceWriters = new ConcurrentHashMap<>();
    this.user = user;
    sharedSession = null;
    pendingRevisionRoot = new AtomicReference<>();
    knownIndexCatalogueRevisions = new AtomicReference<>(new CatalogueRevisions(EMPTY_INT_ARRAY, false));
    parsedIndexCatalogues = new Int2ObjectLinkedOpenHashMap<>(PARSED_INDEX_CATALOGUE_CACHE_SIZE);
    shapes = new ResourceShapes(storage::createReader);
    truncationFence = new TruncationFence(this);

    // Use GLOBAL epoch tracker (shared across all databases/resources)
    // This follows PostgreSQL pattern where all sessions register with a global tracker
    this.revisionEpochTracker = Databases.getGlobalEpochTracker();

    // Register this resource's current revision with the global tracker
    // This allows MVCC-aware eviction across all resources
    this.revisionEpochTracker.setLastCommittedRevision(uberPage.getRevisionNumber());

    // NOTE: ClockSweepers are now GLOBAL (started with BufferManager, not per-session)
    // This follows PostgreSQL bgwriter pattern - background threads run continuously

    isClosed = false;
    reportUnfinishedCommit(uberPage.getRevisionNumber());
  }

  /**
   * Says where the open went back to when the last commit did not finish. A writer at work has its
   * marker on disk, too, but its session shares this one, so nothing opens beside it.
   * {@code spec: TXN-706} clause 5
   */
  private void reportUnfinishedCommit(final int revision) {
    // A configuration that belongs to no database has no path and no marker.
    if (resourceConfig.getStorageType() != StorageType.IN_MEMORY && resourceConfig.resourcePath != null
        && Files.exists(getCommitFile())) {
      LOGGER.warn("The last commit on resource {} did not finish. The resource opens at revision {}, its newest "
          + "complete revision; this one and all before it are kept. The next write transaction removes what the "
          + "unfinished commit left in the files.", resourceConfig.resourcePath, revision);
    }
  }

  /**
   * Create a user session with its own transactions over the database's shared storage, write/commit
   * locks and published revision. No storage is reopened or revision read.
   */
  protected AbstractResourceSession(final AbstractResourceSession<R, W> sharedSession,
      final ResourceStore<? extends ResourceSession<? extends NodeReadOnlyTrx, ? extends NodeTrx>> resourceStore,
      final User user) {
    sharedSession.assertNotClosed();
    this.sharedSession = sharedSession;
    this.resourceStore = requireNonNull(resourceStore);
    this.user = requireNonNull(user);
    resourceConfig = sharedSession.resourceConfig;
    recoveryIdentity = sharedSession.recoveryIdentity;
    durabilityFenceDirectory = sharedSession.durabilityFenceDirectory;
    commitFile = sharedSession.commitFile;
    bufferManager = sharedSession.bufferManager;
    storage = sharedSession.storage;
    storageEngineWriterFactory = sharedSession.storageEngineWriterFactory;
    writeLock = sharedSession.writeLock;
    commitLock = sharedSession.commitLock;
    lastCommittedUberPage = sharedSession.lastCommittedUberPage;
    revisionListeners = sharedSession.revisionListeners;
    revisionSignals = sharedSession.revisionSignals;
    notifications = sharedSession.notifications;
    resourceWriters = sharedSession.resourceWriters;
    pendingRevisionRoot = sharedSession.pendingRevisionRoot;
    knownIndexCatalogueRevisions = sharedSession.knownIndexCatalogueRevisions;
    parsedIndexCatalogues = sharedSession.parsedIndexCatalogues;
    shapes = sharedSession.shapes;
    revisionEpochTracker = sharedSession.revisionEpochTracker;
    trxIDCounter = sharedSession.trxIDCounter;
    nodeTrxMap = new ConcurrentHashMap<>();
    storageEngineReaderMap = new ConcurrentHashMap<>();
    storageEngineWriterMap = new ConcurrentHashMap<>();
    sharedTrxMap = new ConcurrentHashMap<>();
    truncationFence = sharedSession.truncationFence;
  }

  public final synchronized ResourceSession<R, W> openUserSession(
      final ResourceStore<? extends ResourceSession<? extends NodeReadOnlyTrx, ? extends NodeTrx>> resourceStore,
      final User user) {
    assertNotClosing();
    assertNotClosed();
    requireNonNull(resourceStore);
    requireNonNull(user);
    userSessionCount++;
    try {
      final ResourceSession<R, W> session = createUserSession(resourceStore, user);
      truncationFence.register((AbstractResourceSession<?, ?>) session);
      return session;
    } catch (final RuntimeException | Error e) {
      userSessionCount--;
      throw e;
    }
  }

  protected ResourceSession<R, W> createUserSession(
      final ResourceStore<? extends ResourceSession<? extends NodeReadOnlyTrx, ? extends NodeTrx>> resourceStore,
      final User user) {
    throw new UnsupportedOperationException("This resource session does not support user sessions");
  }

  public final void releaseUserSession() {
    if (sharedSession == null) {
      throw new IllegalStateException("Only a user session can release its shared session");
    }
    synchronized (sharedSession) {
      if (sharedSession.userSessionCount <= 0) {
        throw new IllegalStateException("No user session is registered");
      }
      if (sharedSession.userSessionCount == 1 && !sharedSession.retainedForDerivedIndexes) {
        sharedSession.close();
      }
      sharedSession.userSessionCount--;
      truncationFence.unregister(this);
    }
  }

  // REMOVED: ClockSweeper management moved to BufferManager (global lifecycle)
  // This follows PostgreSQL bgwriter pattern - background threads run continuously,
  // not tied to individual session lifecycle

  protected void initializeIndexController(final int revision, final AbstractIndexController<?, ?> controller) {
    loadIndexCatalogue(revision, controller.getIndexes());
    controller.refreshIndexCapabilities();
  }

  @Override
  public void restoreIndexCatalogue(final int revision, final Indexes indexes) {
    checkArgument(revision >= 0, "revision must be >= 0!");
    // loadIndexCatalogue replaces the definitions with the resolved file's, or resets them when there
    // is none; a controller that already holds exactly that file's definitions is left alone, which
    // is the common case: the writer's controller was created for its prospective revision from the
    // same file a moment earlier.
    loadIndexCatalogue(revision, requireNonNull(indexes));
  }

  private void loadIndexCatalogue(final int revision, final Indexes indexes) {
    // Writer rebinding restores the represented revision without truncating later catalogues.
    final Path indexesDir =
        getResourceConfig().getResource().resolve(ResourceConfiguration.ResourcePaths.INDEXES.getPath());
    // A writer asks for the revision it is about to create. No committed catalogue can be newer than
    // the most recent revision, so the lookup is clamped to it: the prospective revision's own file
    // is never consulted (it can only be the leftover of a commit of that number that was never
    // acknowledged), and the writer's definitions are restored from its represented revision by
    // StorageEngineWriterFactory anyway.
    final int mostRecentRevision = getMostRecentRevisionNumber();
    final int committedRevision = Math.max(0, Math.min(revision, mostRecentRevision));
    final int catalogueRevision = resolveIndexCatalogueRevision(indexesDir, committedRevision);
    if (catalogueRevision == NO_INDEX_CATALOGUE) {
      indexes.reset();
      return; // no definitions were serialized at or below the requested revision
    }
    if (committedRevision == mostRecentRevision) {
      rememberIndexCatalogueRevision(catalogueRevision);
    }
    if (indexes.catalogueRevision() == catalogueRevision && !indexes.differsFromPersisted()) {
      return; // already holds exactly that file's definitions
    }
    indexes.initFrom(catalogueRevision, parsedIndexCatalogue(indexesDir, catalogueRevision));
  }

  /**
   * Cached definitions from a committed catalogue file. {@link Indexes#initFrom} copies them before a
   * controller can mutate numeric coverage, so cached instances remain unchanged. Concurrent cache
   * misses may parse independently; subsequent lookups reuse the installed parse. Truncation and
   * revision-number reuse invalidate affected entries through {@link #invalidateIndexCataloguesAfter}
   * and {@link #recordSerializedIndexCatalogueRevision}.
   */
  private List<IndexDef> parsedIndexCatalogue(final Path indexesDir, final int catalogueRevision) {
    synchronized (parsedIndexCatalogues) {
      final List<IndexDef> cached = parsedIndexCatalogues.getAndMoveToLast(catalogueRevision);
      if (cached != null) {
        return cached;
      }
    }
    final Indexes parsed = new Indexes();
    final Path file = indexesDir.resolve(catalogueRevision + ".xml");
    try {
      final byte[] catalogue = TextFileChecksum.openXml(Files.readAllBytes(file), file);
      parsed.init(IndexController.deserialize(new ByteArrayInputStream(catalogue)).getFirstChild());
    } catch (IOException | DocumentException | SirixException e) {
      throw new SirixIOException("Index definitions couldn't be deserialized!", e);
    }
    final List<IndexDef> definitions = List.copyOf(parsed.getIndexDefsInOrder());
    synchronized (parsedIndexCatalogues) {
      final List<IndexDef> raced = parsedIndexCatalogues.getAndMoveToLast(catalogueRevision);
      if (raced != null) {
        return raced;
      }
      if (parsedIndexCatalogues.size() == PARSED_INDEX_CATALOGUE_CACHE_SIZE) {
        final int latestCommittedCatalogue = greatestAtOrBelow(
            requireNonNull(knownIndexCatalogueRevisions.get()).revisions(), getMostRecentRevisionNumber());
        if (parsedIndexCatalogues.firstIntKey() == latestCommittedCatalogue) {
          parsedIndexCatalogues.getAndMoveToLast(latestCommittedCatalogue);
        }
        parsedIndexCatalogues.removeFirst();
      }
      parsedIndexCatalogues.putAndMoveToLast(catalogueRevision, definitions);
    }
    return definitions;
  }

  /**
   * The revision whose catalogue file ({@code indexes/<revision>.xml}) holds the index definitions in
   * effect at {@code revision}: the greatest catalogue revision at or below it, or
   * {@link #NO_INDEX_CATALOGUE}.
   *
   * <p>
   * Most revisions inherit an earlier catalogue. Directory knowledge is shared for the resource
   * session's lifetime; after a listing, subsequent lookups need no directory access:
   * <ol>
   * <li>what this resource's sessions know. Once one has listed the directory, the sorted revisions
   * of every catalogue file are shared by all of them and extended by every file their writers
   * serialize since, and every lookup is answered from that array without file-system access;</li>
   * <li>the requested revision's own file, one {@code stat}: an exact answer for a revision that
   * committed definitions;</li>
   * <li>the newest catalogue resolved at the latest committed revision or serialized by a writer,
   * when it is at or below the requested revision;</li>
   * <li>the previous revision's file: the first writer of a session, one more {@code stat};</li>
   * <li>one directory listing, which establishes (1) for all sessions sharing this resource.</li>
   * </ol>
   * Each step returns what the listing would return. (1) and (3) hold because every catalogue file
   * this resource's writers create is reported through
   * {@link #recordSerializedIndexCatalogueRevision(int)} as soon as it is durable. Truncation and
   * crash recovery invalidate discarded revisions through {@link #invalidateIndexCataloguesAfter};
   * unrelated removal is excluded ({@code Database.removeResource} refuses while a session is
   * registered; a restore only fills an empty directory).
   *
   * <p>
   * {@code Databases} holds an operating-system lock on the database's persistent {@code .lock} file
   * until the last handle closes, refusing another process's open. Handles at the same canonical path
   * share one database backend. Their user sessions share storage, the committed uber-page, catalogue
   * knowledge and the resource's {@code WriteLocksRegistry} semaphore. Every writer therefore
   * publishes into the same view and records into the same catalogue state. Only committed revisions
   * are looked up ({@link #loadIndexCatalogue} clamps a writer's prospective revision), so a file
   * left behind by a commit that was never acknowledged is never consulted and is overwritten by the
   * next commit of that revision number.
   */
  @SuppressWarnings("NullAway") // Catalogue snapshots are initialized and never set to null.
  private int resolveIndexCatalogueRevision(final Path indexesDir, final int revision) {
    final CatalogueRevisions known = knownIndexCatalogueRevisions.get();
    if (known.listed()) {
      return greatestAtOrBelow(known.revisions(), revision);
    }
    if (Files.exists(indexesDir.resolve(revision + ".xml"))) {
      return revision;
    }
    final int[] remembered = known.revisions();
    final int latest = remembered.length == 0
        ? NO_INDEX_CATALOGUE
        : remembered[remembered.length - 1];
    if (latest != NO_INDEX_CATALOGUE && latest <= revision) {
      return latest;
    }
    if (revision > 0 && Files.exists(indexesDir.resolve((revision - 1) + ".xml"))) {
      return revision - 1;
    }
    return greatestAtOrBelow(listIndexCatalogueRevisions(indexesDir), revision);
  }

  /**
   * The greatest revision of a sorted array at or below {@code revision}, or
   * {@link #NO_INDEX_CATALOGUE}.
   */
  private static int greatestAtOrBelow(final int[] sortedRevisions, final int revision) {
    int low = 0;
    int high = sortedRevisions.length - 1;
    int found = NO_INDEX_CATALOGUE;
    while (low <= high) {
      final int mid = (low + high) >>> 1;
      if (sortedRevisions[mid] <= revision) {
        found = sortedRevisions[mid];
        low = mid + 1;
      } else {
        high = mid - 1;
      }
    }
    return found;
  }

  /**
   * ONE directory listing, remembering every catalogue file's revision for all sessions of this
   * resource, so that no later lookup touches the file system. The code before it probed revision,
   * revision-1, ..., 0 with one {@code Files.exists} each: O(revision) {@code access()} syscalls PER
   * CONTROLLER CREATION (measured: 50 MILLION calls building a 10k-revision resource with no
   * indexes).
   *
   * @return the sorted revisions of all catalogue files
   */
  private int[] listIndexCatalogueRevisions(final Path indexesDir) {
    final List<Integer> revisions = new ArrayList<>();
    if (Files.isDirectory(indexesDir)) {
      INDEX_CATALOGUE_DIRECTORY_LISTINGS.increment();
      try (final var children = Files.list(indexesDir)) {
        for (final var it = children.iterator(); it.hasNext();) {
          final String name = it.next().getFileName().toString();
          if (name.endsWith(".xml")) {
            try {
              revisions.add(Integer.parseInt(name.substring(0, name.length() - 4)));
            } catch (final NumberFormatException ignored) {
              // foreign file in the indexes directory — not ours to interpret
            }
          }
        }
      } catch (final IOException e) {
        throw new SirixIOException("Index definitions couldn't be listed!", e);
      }
    }
    final int[] sorted = revisions.stream().mapToInt(Integer::intValue).distinct().sorted().toArray();
    return knownIndexCatalogueRevisions.updateAndGet(
        current -> new CatalogueRevisions(mergeSorted(current.revisions(), sorted), true)).revisions();
  }

  /** Sorted union of two sorted arrays without duplicates. */
  private static int[] mergeSorted(final int[] left, final int[] right) {
    final int[] merged = new int[left.length + right.length];
    int l = 0;
    int r = 0;
    int n = 0;
    while (l < left.length || r < right.length) {
      final int next;
      if (r >= right.length || (l < left.length && left[l] <= right[r])) {
        next = left[l++];
      } else {
        next = right[r++];
      }
      if (n == 0 || merged[n - 1] != next) {
        merged[n++] = next;
      }
    }
    return n == merged.length
        ? merged
        : Arrays.copyOf(merged, n);
  }

  @Override
  public void recordSerializedIndexCatalogueRevision(final int revision) {
    checkArgument(revision >= 0, "revision must be >= 0!");
    INDEX_CATALOGUE_FILES_WRITTEN.increment();
    final boolean invalidated;
    synchronized (parsedIndexCatalogues) {
      invalidated = parsedIndexCatalogues.remove(revision) != null;
    }
    if (invalidated) {
      invalidateIndexControllers(revision);
    }
    rememberIndexCatalogueRevision(revision);
  }

  @SuppressWarnings("NullAway") // Catalogue snapshots are initialized and never set to null.
  private void rememberIndexCatalogueRevision(final int revision) {
    if (greatestAtOrBelow(knownIndexCatalogueRevisions.get().revisions(), revision) == revision) {
      return;
    }
    knownIndexCatalogueRevisions.updateAndGet(current -> greatestAtOrBelow(current.revisions(), revision) == revision
        ? current
        : new CatalogueRevisions(mergeSorted(current.revisions(), new int[] {revision}), current.listed()));
  }

  @Override
  public void invalidateIndexCataloguesAfter(final int revision) {
    checkArgument(revision >= 0, "revision must be >= 0!");
    synchronized (parsedIndexCatalogues) {
      parsedIndexCatalogues.keySet().removeIf((int catalogueRevision) -> catalogueRevision > revision);
    }
    knownIndexCatalogueRevisions.updateAndGet(current -> {
      final int[] revisions = current.revisions();
      int retained = Arrays.binarySearch(revisions, revision);
      retained = retained >= 0
          ? retained + 1
          : -retained - 1;
      return new CatalogueRevisions(Arrays.copyOf(revisions, retained), current.listed());
    });
    invalidateIndexControllers(revision + 1);
  }

  protected abstract void invalidateIndexControllers(int firstRevision);

  /**
   * The read-only index controller of {@code revision}: the kept one, or a new one, which is kept
   * only for a revision that exists and only if no truncation ran while it was built. Without the
   * second condition a controller built from a removed revision would describe the revision that
   * later reuses its number (TXN-404). A revision that does not exist yet, which a writer asks about,
   * answers with the definitions of the most recent one.
   */
  protected final <C> C rtxIndexController(final ConcurrentMap<Integer, C> controllers, final int revision,
      final IntFunction<C> factory) {
    final Integer key = revision;
    // First, so that a controller kept from before a truncation is not handed out during it.
    final TruncationFence.Admission admission = truncationFence.admit(revision);
    final C kept = controllers.get(key);
    return kept == null
        ? newRtxIndexController(admission, controllers, key, factory)
        : kept;
  }

  private <C> C newRtxIndexController(final TruncationFence.Admission admitted,
      final ConcurrentMap<Integer, C> controllers, final Integer revision, final IntFunction<C> factory) {
    TruncationFence.Admission admission = admitted;
    for (;;) {
      // Not getMostRecentRevisionNumber(): a cached query executor may ask through a closed session.
      final boolean exists = revision <= lastCommittedUberPage.get().getRevisionNumber();
      final C created = factory.apply(revision);
      TruncationFence.notifyTestHook("controller.created");
      // One that lost to another thread's is as good for this caller: both read the same definitions.
      if (!exists || truncationFence.publishIfCurrent(admission, () -> controllers.putIfAbsent(revision, created))) {
        return created;
      }
      admission = truncationFence.admit(revision);
    }
  }

  /**
   * Number of index-catalogue directory listings since the JVM started.
   *
   * <p>
   * Unconditional rather than gated behind a diagnostic flag: a listing is an {@code opendir}, a
   * {@code getdents} walk over every catalogue file and a {@code close}, so a striped counter
   * increment is free at this granularity. A writer that falls back to the listing on every commit
   * returns the same definitions and is invisible except as a commit that slows down as the resource
   * accumulates revisions; this counter is what makes that visible to a test.
   */
  public static long indexCatalogueDirectoryListings() {
    return INDEX_CATALOGUE_DIRECTORY_LISTINGS.sum();
  }

  /**
   * Number of index-catalogue files written since the JVM started, every one reported by the writer
   * that created it. Unconditional for the same reason as the listings: each event is a file
   * creation, an XML materialization and a metadata fsync on the commit path, and the counter is what
   * lets a test see that a commit which did not change its definitions wrote no catalogue.
   */
  public static long indexCatalogueFilesWritten() {
    return INDEX_CATALOGUE_FILES_WRITTEN.sum();
  }

  public Reader createReader() {
    return storage.createReader();
  }

  /**
   * Create a new {@link StorageEngineWriter}.
   *
   * @param id the transaction ID
   * @param representRevision the revision which is represented
   * @param storedRevision the revision which is stored
   * @param abort determines if a transaction must be aborted (rollback) or not
   * @return a new {@link StorageEngineWriter} instance
   */
  @Override
  public StorageEngineWriter createPageTransaction(final int id, final int representRevision, final int storedRevision,
      final Abort abort, final boolean isBoundToNodeTrx) {
    return createPageTransaction(id, representRevision, storedRevision, abort, isBoundToNodeTrx, null);
  }

  @Override
  // Retain Error until independent cleanup/worker fencing is complete, then propagate it.
  @SuppressWarnings("java:S1181")
  public StorageEngineWriter createPageTransaction(final int id, final int representRevision, final int storedRevision,
      final Abort abort, final boolean isBoundToNodeTrx, final @Nullable UberPage pendingBaseUberPage) {
    checkArgument(id >= 0, "id must be >= 0!");
    checkArgument(representRevision >= 0, "representRevision must be >= 0!");
    checkArgument(storedRevision >= 0, "storedRevision must be >= 0!");

    requireKnownCommitOutcome();
    this.lastCommittedUberPage.get().getFeatures().requireWritable();
    if (pendingBaseUberPage != null) {
      pendingBaseUberPage.getFeatures().requireWritable();
    }
    final RevisionIndex index = storage.getRevisionIndexHolder().get();
    if (representRevision < index.size()) {
      index.requireReadable(representRevision);
    }
    final Writer writer;
    try {
      writer = storage.createWriter();
    } catch (final RuntimeException | Error failure) {
      final Path marker = getCommitFile();
      if (resourceConfig.getStorageType() != StorageType.IN_MEMORY
          && (recoveryIdentity.equals(RECOVERY_REQUIRED.get(marker)) || !Files.notExists(marker))) {
        throw new SirixIOException("Recovery of " + marker + " failed during backend open", failure);
      }
      throw failure;
    }

    // Pipelined async commits pass the pending (phase-1-complete, canonical in-memory) uber page
    // of the still-hardening revision as the base for the successor epoch; readers keep resolving
    // "latest" through lastCommittedUberPage until the background hardening publishes it.
    UberPage baseUberPage = pendingBaseUberPage != null
        ? pendingBaseUberPage
        : this.lastCommittedUberPage.get();
    final int originalCommittedRev = baseUberPage.getRevisionNumber();

    // Marker recovery runs BEFORE the writer is constructed, and the ordering is load-bearing.
    // createStorageEngineWriter eagerly reads pages (NamePage's dictionaries, for one) through the
    // shared caches. Doing that first meant the new transaction read the file while it still carried
    // the aborted commit's bytes and then kept those pages alive in swizzled PageReferences and its
    // own page guard — references the cache invalidation cannot reach — so the very content this
    // recovery exists to discard stayed visible to the transaction that triggered the recovery.
    // It also forced the invalidation to run against a transaction holding live guards, which is
    // where BufferManagerImpl's guard-draining came from. Truncating first leaves nothing loaded and
    // nothing guarded: the writer below reads the recovered file through clean caches.
    //
    // The commit marker legitimately exists while an in-process async commit hardens — the
    // recovery check must not fire for that known pending base. Ordinary admission also recovers
    // abandoned prewrites and cleanup failures in this process.
    try {
      if (pendingBaseUberPage == null) {
        baseUberPage = truncateToLastSuccessfullyCommittedRevisionIfCommitLockFileExists(writer, baseUberPage);
      }
    } catch (final RuntimeException | Error failure) {
      try {
        writer.close();
      } catch (final RuntimeException | Error cleanup) {
        ShardedPageCache.retainCleanupFailure(failure, cleanup);
      }
      throw failure;
    }
    final int lastCommittedRev = baseUberPage.getRevisionNumber();
    return this.storageEngineWriterFactory.createStorageEngineWriter(this,
        abort == Abort.YES && baseUberPage.isBootstrap()
            ? new UberPage()
            : new UberPage(baseUberPage),
        writer, id, representRevision == originalCommittedRev
            ? lastCommittedRev
            : representRevision,
        storedRevision == originalCommittedRev
            ? lastCommittedRev
            : storedRevision,
        lastCommittedRev, isBoundToNodeTrx, bufferManager);
  }

  /** Depth-1 pipelined async commit: the pending (phase-1-complete, unhardened) revision root. */
  private final AtomicReference<PendingRevisionRoot> pendingRevisionRoot;

  private record PendingRevisionRoot(int revision, RevisionRootPage rootPage) {
  }

  @Override
  public void putPendingRevisionRoot(final int revision, final RevisionRootPage rootPage) {
    pendingRevisionRoot.set(new PendingRevisionRoot(revision, rootPage));
  }

  @Override
  public RevisionRootPage getPendingRevisionRoot(final int revision) {
    final PendingRevisionRoot pending = pendingRevisionRoot.get();
    return pending != null && pending.revision() == revision
        ? pending.rootPage()
        : null;
  }

  @Override
  public void clearPendingRevisionRoot(final int revision) {
    final PendingRevisionRoot pending = pendingRevisionRoot.get();
    if (pending != null && pending.revision() == revision) {
      pendingRevisionRoot.compareAndSet(pending, null);
    }
  }

  @Override
  public void detachNodePageWriteTransaction(final int transactionID) {
    // Pipelined async commit: the superseded page transaction is handed to the background
    // hardening thread, which closes it after the beacon write — remove it from the map WITHOUT
    // closing so the successor can register itself.
    storageEngineWriterMap.remove(transactionID);
  }

  private @Nullable DurabilityFence durabilityFence() {
    Path directory = durabilityFenceDirectory;
    if (directory == null) {
      // A configuration without a location has no files either.
      if (resourceConfig.getStorageType() == StorageType.IN_MEMORY || resourceConfig.resourcePath == null) {
        return null;
      }
      // Two threads may both build it: the paths are immutable and equal.
      directory = resourceConfig.resourcePath.resolve(ResourceConfiguration.ResourcePaths.DATA.getPath())
                                             .toAbsolutePath()
                                             .normalize();
      durabilityFenceDirectory = directory;
    }
    return DurabilityFence.of(directory);
  }

  @Override
  public final @Nullable CommitOutcomeUnknownException commitOutcomeUnknown(final int revision,
      final long commitTimestampMicros, final Throwable cause) {
    // The commit marker of the failed commit is on disk since its first phase began and nothing
    // removes it before the commit point, so recovery after the reopen needs no further obligation.
    final DurabilityFence fence = durabilityFence();
    return fence == null
        ? null
        : fence.commitOutcomeUnknown(databaseName(), resourceConfig.getName(), revision, commitTimestampMicros,
            lastCommittedUberPage.get(), cause);
  }

  private String databaseName() {
    // <database>/resources/<resource>: the database is named by its directory.
    return resourceConfig.resourcePath.getParent().getParent().getFileName().toString();
  }

  @Override
  public final @Nullable CommitOutcomeUnknownException unknownCommitOutcome() {
    final DurabilityFence fence = durabilityFence();
    return fence == null
        ? null
        : fence.unknownOutcome(false);
  }

  @Override
  public final boolean isCommitOutcomeUnknown() {
    final DurabilityFence fence = durabilityFence();
    return fence != null && fence.isFenced();
  }

  @Override
  public final boolean durabilityBarrierFailed() {
    final DurabilityFence fence = durabilityFence();
    return fence != null && fence.failedBarrier() != null;
  }

  @Override
  public final void leaveHistoryInDoubt(final Throwable cause) {
    final DurabilityFence fence = durabilityFence();
    if (fence != null) {
      fence.leaveHistoryInDoubt(lastCommittedUberPage.get(), cause);
    }
  }

  @Override
  public final boolean isHistoryInDoubt() {
    final DurabilityFence fence = durabilityFence();
    return fence != null && fence.isHistoryInDoubt();
  }

  @Override
  public final void requireSettledHistory() {
    final DurabilityFence fence = durabilityFence();
    if (fence != null) {
      fence.requireSettledHistory();
    }
  }

  /**
   * Refuses a writer while an unknown commit outcome or a failed truncation fences the resource.
   * {@code spec: TXN-705} clause 3
   */
  private void requireKnownCommitOutcome() {
    final DurabilityFence fence = durabilityFence();
    if (fence == null) {
      return;
    }
    // The writer asks for admission, so the commit in doubt is not its own.
    final CommitOutcomeUnknownException unknown = fence.unknownOutcome(true);
    if (unknown != null) {
      throw unknown;
    }
    fence.requireSettledHistory();
  }

  @Override
  public final void requireCommitRecovery() {
    // RAM has no durable bytes to recover; a marker would permanently refuse later writers.
    if (resourceConfig.getStorageType() == StorageType.IN_MEMORY) {
      return;
    }
    final Path marker = getCommitFile();
    RECOVERY_REQUIRED.put(marker, recoveryIdentity);
    try {
      Files.createFile(marker);
    } catch (final FileAlreadyExistsException existing) {
      if (!Files.isRegularFile(marker)) {
        throw new SirixIOException("Recovery marker is not a regular file: " + marker, existing);
      }
    } catch (final IOException failure) {
      throw new SirixIOException("Cannot establish recovery marker " + marker, failure);
    }
  }

  @Override
  public final void endCommitRecovery() {
    final Path marker = getCommitFile();
    try {
      Files.deleteIfExists(marker);
    } catch (final IOException failure) {
      throw new SirixIOException("Cannot remove recovery marker " + marker, failure);
    }
    RECOVERY_REQUIRED.remove(marker, recoveryIdentity);
  }

  // Retain Error until independent cleanup/worker fencing is complete, then propagate it.
  @SuppressWarnings("java:S1181")
  private UberPage truncateToLastSuccessfullyCommittedRevisionIfCommitLockFileExists(final Writer writer,
      final UberPage committedPage) {
    if (resourceConfig.getStorageType() == StorageType.IN_MEMORY) {
      return committedPage;
    }
    final Path marker = getCommitFile();
    if (!recoveryIdentity.equals(RECOVERY_REQUIRED.get(marker)) && Files.notExists(marker)) {
      return committedPage;
    }
    // Recovery has to force both files, and a failed force is not issued again before the reopen.
    final DurabilityFence fence = requireNonNull(durabilityFence(), "a persistent resource has a fence");
    final Throwable failedBarrier = fence.failedBarrier();
    if (failedBarrier != null) {
      throw new SirixIOException(ReplacementNames.reported(resourceConfig.resourcePath)
          + " needs recovery, but its files could not be made durable. The operation was refused and wrote "
          + "nothing; close and reopen the database to continue", failedBarrier);
    }
    String stage = "marker establishment";
    try {
      requireCommitRecovery();
      stage = "truncate support";
      if (!writer.supportsTruncateTo()) {
        throw new SirixIOException("Storage backend " + writer.getClass().getSimpleName() + " cannot truncate");
      }
      stage = "durable root discovery";
      final UberPage durable = (UberPage) writer.read(writer.readUberPageReference(), resourceConfig);
      final int revision = durable.getRevisionNumber();
      // FMT-227: a root that this version refuses, or cannot read, is refused before a byte is cut off.
      writer.readRevisionRootPage(revision, resourceConfig);
      stage = "truncation";
      notifyRecoveryTestHook(stage);
      recoverTo(writer, revision);
      stage = "index catalogue invalidation";
      notifyRecoveryTestHook(stage);
      invalidateIndexCataloguesAfter(revision);
      shapes.forget();
      stage = "resource cache invalidation";
      notifyRecoveryTestHook(stage);
      Databases.clearCachesForResource(resourceConfig.getDatabaseId(), resourceConfig.getCacheIdentity());
      lastCommittedUberPage.set(durable);
      notifyRecoveryTestHook("complete");
      RECOVERY_REQUIRED.remove(marker, recoveryIdentity);
      LOGGER.info(
          "Recovered resource {}: revision {} is the newest complete revision; this one and all before it "
              + "are kept, and what a later commit left in the files is removed.",
          resourceConfig.resourcePath, revision);
      return durable;
    } catch (final RuntimeException | Error failure) {
      throw new SirixIOException("Recovery of " + marker + " failed during " + stage, failure);
    }
  }

  /**
   * Makes the frontier that recovery accepted durable, once per open database instance: what a reader
   * sees from now on, and what {@link #resolveCommitOutcome} answers, survives a power failure.
   * {@code spec: TXN-705} clause 5
   */
  private void recoverTo(final Writer writer, final int revision) {
    final DurabilityFence fence = requireNonNull(durabilityFence(), "a persistent resource has a fence");
    if (fence.isFrontierSettled()) {
      writer.truncateTo(revision);
    } else {
      writer.recoverTo(revision);
      fence.settleFrontier();
    }
  }

  @Override
  public ResourceShapes getShapes() {
    return shapes;
  }

  @Override
  public List<RevisionInfo> getHistory() {
    return getHistoryInformations(Integer.MAX_VALUE);
  }

  @Override
  public List<RevisionInfo> getHistory(int revisions) {
    return getHistoryInformations(revisions);
  }

  @Override
  public List<RevisionInfo> getHistory(int fromRevision, int toRevision) {
    assertRevisionExists(fromRevision);
    assertRevisionExists(toRevision);

    checkArgument(fromRevision > 0 && toRevision > 0, "Revision numbers must be positive, but got %s and %s.",
        fromRevision, toRevision);

    // Accept both argument orders (callers like the REST history endpoint naturally pass an
    // ascending [start, end]) and from == to; results are returned newest-first like the other
    // history overloads.
    final int newestRevision = Math.max(fromRevision, toRevision);
    final int oldestRevision = Math.min(fromRevision, toRevision);

    return buildHistory(newestRevision, oldestRevision);
  }

  @Override
  public long[] getHistoryTimestampsMicros() {
    assertNotClosed();
    final int newest = getMostRecentRevisionNumber();
    if (newest < 1) {
      return EMPTY_LONG_ARRAY;
    }
    return historyTimestampsNewestFirst(newest, 1);
  }

  @Override
  public long[] getHistoryTimestampsMicros(final int fromRevision, final int toRevision) {
    assertRevisionExists(fromRevision);
    assertRevisionExists(toRevision);

    checkArgument(fromRevision > 0 && toRevision > 0, "Revision numbers must be positive, but got %s and %s.",
        fromRevision, toRevision);

    final int newest = Math.max(fromRevision, toRevision);
    final int oldest = Math.min(fromRevision, toRevision);

    return historyTimestampsNewestFirst(newest, oldest);
  }

  @Override
  public CommitOutcome resolveCommitOutcome(final int revision, final Instant commitTimestamp) {
    checkArgument(revision >= 0, "A revision whose commit outcome is asked for must not be negative.");
    requireNonNull(commitTimestamp, "commitTimestamp");
    assertNotClosed();
    // spec: TXN-705 clause 6 -- a read of the published history; it recovers and repairs nothing.
    final DurabilityFence fence = durabilityFence();
    if (fence != null && fence.isUnknown(revision)) {
      return CommitOutcome.UNKNOWN;
    }
    if (revision > getMostRecentRevisionNumber()) {
      return CommitOutcome.NOT_COMMITTED;
    }
    return historyTimestampsNewestFirst(revision, revision)[0] == CommitTimestamps.toEpochMicros(commitTimestamp)
        ? CommitOutcome.COMMITTED
        : CommitOutcome.NOT_COMMITTED;
  }

  @Override
  public void prepareRevisionIndexForCommit(final int revision) {
    checkArgument(revision >= 0, "Revision must not be negative.");
    final RevisionIndexHolder holder = storage.getRevisionIndexHolder();
    final RevisionIndex index = holder.get();
    if (index.size() > revision) {
      holder.update(revision == 0
          ? RevisionIndex.EMPTY
          : index.truncateTo(revision - 1));
    }
  }

  /**
   * Read the commit timestamps (epoch micros) for the inclusive revision range
   * {@code [oldest, newest]} from the in-memory {@link RevisionIndex} and return them newest-first.
   * No {@link StorageEngineReader} is opened and no {@code RevisionRootPage} is read — the timestamps
   * are already resident.
   *
   * <p>
   * If the in-memory index lags the requested range (a fresh process, or out-of-band growth by
   * another writer), it is resynced once from disk via {@link IOStorage#loadRevisionIndex}, mirroring
   * the storage-open path.
   */
  private long[] historyTimestampsNewestFirst(final int newest, final int oldest) {
    final RevisionIndexHolder holder = storage.getRevisionIndexHolder();
    RevisionIndex index = holder.get();
    if (index.size() <= newest) {
      storage.loadRevisionIndex(holder);
      index = holder.get();
    }
    if (index.size() <= newest) {
      throw new IllegalStateException(
          "Revision index holds " + index.size() + " entries but revision " + newest + " was requested.");
    }

    // RevisionIndex stores timestamps in ascending revision order; reverse in place to honour
    // the newest-first contract shared by all history queries.
    final long[] timestamps = index.timestampsMicros(oldest, newest);
    for (int lo = 0, hi = timestamps.length - 1; lo < hi; lo++, hi--) {
      final long tmp = timestamps[lo];
      timestamps[lo] = timestamps[hi];
      timestamps[hi] = tmp;
    }
    return timestamps;
  }

  private List<RevisionInfo> getHistoryInformations(final int revisions) {
    checkArgument(revisions > 0);

    final int newest = getMostRecentRevisionNumber();
    if (newest < 1) {
      return List.of();
    }
    // The most recent `revisions` revisions, clamped to the first user revision (1); revision 0
    // is the empty bootstrap and is never reported.
    final int oldest = revisions >= newest
        ? 1
        : newest - revisions + 1;
    return buildHistory(newest, oldest);
  }

  /**
   * Build the history (newest revision first) for the inclusive revision range
   * {@code [oldest, newest]}.
   *
   * <p>
   * Already-seen, immutable revisions are served synchronously from {@link #REVISION_INFO_CACHE}
   * straight into a pre-sized result array — no per-revision {@link CompletableFuture}, no stream
   * pipeline. Only cache misses (cold revisions) open a {@link StorageEngineReader}, and those run in
   * parallel so a cold first call still overlaps its I/O across revisions.
   */
  private List<RevisionInfo> buildHistory(final int newest, final int oldest) {
    final int count = newest - oldest + 1;
    final RevisionInfo[] result = new RevisionInfo[count];

    final long databaseId = resourceConfig.getDatabaseId();
    // Taken before a reader opens: what is still loading when a truncation ends keeps the old one.
    final long cacheIdentity = resourceConfig.getCacheIdentity();
    List<CompletableFuture<Void>> misses = null;
    for (int i = 0; i < count; i++) {
      final int revision = newest - i;
      final var cacheKey = new RevisionInfoKey(databaseId, cacheIdentity, revision);
      final RevisionInfo cached = REVISION_INFO_CACHE.getIfPresent(cacheKey);
      if (cached != null) {
        result[i] = cached;
      } else {
        final int slot = i;
        if (misses == null) {
          misses = new ArrayList<>();
        }
        misses.add(CompletableFuture.runAsync(() -> result[slot] = loadRevisionInfo(cacheKey)));
      }
    }

    if (misses != null) {
      CompletableFuture.allOf(misses.toArray(EMPTY_FUTURES)).join();
    }

    return List.of(result);
  }

  /**
   * Cold-path loader for one revision's {@link RevisionInfo}: reads the commit credentials and
   * timestamp directly through a {@link StorageEngineReader}, bypassing the full node-transaction
   * machinery (node cursor, item list, per-trx wiring) that {@code beginNodeReadOnlyTrx} sets up.
   *
   * <p>
   * The information is published while the reader is open. A truncation cannot remove the revision
   * until then, so what it invalidates afterwards includes this entry; an entry published after the
   * close could outlive the revision and describe the one that reuses its number. Concurrent misses
   * may load the same revision twice.
   */
  private RevisionInfo loadRevisionInfo(final RevisionInfoKey key) {
    final int revision = key.revision();
    try (final StorageEngineReader reader = beginStorageEngineReader(revision)) {
      final CommitCredentials commitCredentials = reader.getCommitCredentials();
      final RevisionInfo information = new RevisionInfo(commitCredentials.getUser(), revision,
          CommitTimestamps.toInstant(reader.getActualRevisionRootPage().getRevisionTimestampMicros()),
          commitCredentials.getMessage());
      REVISION_INFO_CACHE.put(key, information);
      return information;
    }
  }

  @Override
  public int[] getRecordChangeRevisions(final long nodeKey) {
    assertNotClosed();

    // The RECORD_TO_REVISIONS index only exists when the resource was created with
    // storeNodeHistory and its writer records it; otherwise the trie infrastructure is shared across
    // index types and a lookup could return an unrelated record, so guard up-front.
    if (!storesNodeHistory()) {
      return EMPTY_INT_ARRAY;
    }

    final int newest = getMostRecentRevisionNumber();
    if (newest < 1) {
      return EMPTY_INT_ARRAY;
    }

    // VER-207: the history at the most recent revision. The entry stored there is the history only
    // while no revert was published; the lookup completes it otherwise.
    try (final StorageEngineReader reader = beginStorageEngineReader(newest)) {
      final int[] revisions = RecordRevisionsLookup.revisionsFor(reader, nodeKey);
      // Defensive copy — without a revert the array is the live, read-only index entry.
      return revisions == null
          ? EMPTY_INT_ARRAY
          : revisions.clone();
    }
  }

  /**
   * Whether this resource keeps a stored node history (VER-207): the resource was created with
   * {@code storeNodeHistory} and its writer records the record-to-revisions index. Without one the
   * history scans visit every revision.
   */
  @Override
  public boolean storesNodeHistory() {
    return resourceConfig.storeNodeHistory();
  }

  @Override
  public void scanRecordHistory(final long nodeKey, final RecordHistoryVisitor visitor) {
    requireNonNull(visitor);
    assertNotClosed();

    if (storesNodeHistory()) {
      // Fast path: only the revisions in which the record actually changed need to be read; its
      // value is unchanged in between.
      for (final int revision : getRecordChangeRevisions(nodeKey)) {
        visitRecord(nodeKey, revision, visitor);
      }
    } else {
      // No node-history index — scan every user revision, still via the lightweight reader path.
      final int newest = getMostRecentRevisionNumber();
      for (int revision = 1; revision <= newest; revision++) {
        visitRecord(nodeKey, revision, visitor);
      }
    }
  }

  /**
   * Read {@code nodeKey} at {@code revision} through a lightweight {@link StorageEngineReader} (no
   * {@link NodeReadOnlyTrx} wrapper, document-node fetch, or trx bookkeeping) and hand it to
   * {@code visitor} if the record exists in that revision. The reader stays open for the duration of
   * the callback so the record remains valid.
   */
  private void visitRecord(final long nodeKey, final int revision, final RecordHistoryVisitor visitor) {
    try (final StorageEngineReader reader = beginStorageEngineReader(revision)) {
      final DataRecord record = reader.getRecord(nodeKey, IndexType.DOCUMENT, -1);
      if (record != null) {
        visitor.visit(revision, record);
      }
    }
  }

  @Override
  public void scanValueRuns(final long nodeKey, final RecordRunVisitor visitor) {
    requireNonNull(visitor);
    assertNotClosed();

    final int maxRevision = getMostRecentRevisionNumber();
    if (maxRevision < 1) {
      return;
    }

    if (storesNodeHistory()) {
      // Each entry in the change set starts a run that holds until the revision before the next
      // change (or the most recent revision for the final entry). The record is read once per run.
      final int[] changeRevisions = getRecordChangeRevisions(nodeKey);
      for (int i = 0; i < changeRevisions.length; i++) {
        final int fromRevision = changeRevisions[i];
        final int toRevision = (i + 1 < changeRevisions.length)
            ? changeRevisions[i + 1] - 1
            : maxRevision;
        visitRun(nodeKey, fromRevision, toRevision, visitor);
      }
    } else {
      // No node-history index — value-change boundaries are unknown, so report each existing
      // revision as its own single-revision run (still via the lightweight reader path).
      for (int revision = 1; revision <= maxRevision; revision++) {
        visitRun(nodeKey, revision, revision, visitor);
      }
    }
  }

  /**
   * Read {@code nodeKey} at {@code fromRevision} through a lightweight {@link StorageEngineReader}
   * and report the run {@code [fromRevision, toRevision]} to {@code visitor} when the record exists.
   * The reader stays open for the duration of the callback so the record remains valid.
   */
  private void visitRun(final long nodeKey, final int fromRevision, final int toRevision,
      final RecordRunVisitor visitor) {
    try (final StorageEngineReader reader = beginStorageEngineReader(fromRevision)) {
      final DataRecord record = reader.getRecord(nodeKey, IndexType.DOCUMENT, -1);
      if (record != null) {
        visitor.visit(fromRevision, toRevision, record);
      }
    }
  }

  @Override
  public Path getResourcePath() {
    assertNotClosed();

    return resourceConfig.resourcePath;
  }

  @Override
  public Lock getCommitLock() {
    assertNotClosed();

    return commitLock;
  }

  @Override
  public R beginNodeReadOnlyTrx(final int revision) {
    return beginNodeReadOnlyTrx(revision, true);
  }

  @Override
  public R beginPostCommitReadOnlyTrx(final int revision) {
    return beginNodeReadOnlyTrx(revision, false);
  }

  private R beginNodeReadOnlyTrx(final int revision, final boolean sessionOwned) {
    // Checks the access to the revision before it does anything else.
    final StorageEngineReader storageEngineReader = beginStorageEngineReader(revision);

    // Every failure after the reader exists must close it: it holds an epoch ticket, a page
    // reader and an entry in storageEngineReaderMap, none of which anything else would reclaim
    // (getDocumentNode already closes on its own failure path — closing twice is idempotent).
    R reader = null;
    try {
      final Node documentNode = getDocumentNode(storageEngineReader);
      reader = createNodeReadOnlyTrx(trxIDCounter.incrementAndGet(), storageEngineReader, documentNode);
      final ReadTransactionScope scope = sessionOwned
          ? ReadTransactionScope.current()
          : null;
      synchronized (this) {
        assertNotClosed();
        if (scope != null) {
          ((AbstractNodeReadOnlyTrx<?, ?, ?>) reader).setScope(scope);
          scope.enlist(this);
        }
        if (sessionOwned && nodeTrxMap.put(reader.getId(), reader) != null) {
          throw new SirixUsageException(ID_GENERATION_EXCEPTION);
        }
      }
      if (sessionOwned) {
        TransactionMetrics.onReadOnlyTrxOpened();
      }
      return reader;
    } catch (final RuntimeException | Error failure) {
      try {
        if (reader == null) {
          storageEngineReader.close();
        } else {
          reader.close();
        }
      } catch (final RuntimeException | Error cleanupFailure) {
        ShardedPageCache.retainCleanupFailure(failure, cleanupFailure);
      }
      throw failure;
    }
  }

  @Override
  public void closeReadOnlyTrxs(final ReadTransactionScope scope, final Throwable failure) {
    final List<R> begun = new ArrayList<>();
    synchronized (this) {
      for (final R trx : nodeTrxMap.values()) {
        if (trx instanceof AbstractNodeReadOnlyTrx<?, ?, ?> reader && reader.isBegunIn(scope)) {
          begun.add(trx);
        }
      }
    }
    for (final R trx : begun) {
      try {
        trx.close();
      } catch (final RuntimeException | Error cleanupFailure) {
        ShardedPageCache.retainCleanupFailure(failure, cleanupFailure);
      }
    }
  }

  public abstract R createNodeReadOnlyTrx(int nodeTrxId, StorageEngineReader storageEngineReader, Node documentNode);

  public abstract W createNodeReadWriteTrx(int nodeTrxId, StorageEngineWriter storageEngineWriter, int maxNodeCount,
      Duration autoCommitDelay, Node documentNode, AfterCommitState afterCommitState);

  static Node getDocumentNode(final StorageEngineReader storageEngineReader) {
    final Node node =
        storageEngineReader.getRecord(Fixed.DOCUMENT_NODE_KEY.getStandardProperty(), IndexType.DOCUMENT, -1);
    if (node == null) {
      storageEngineReader.close();
      throw new IllegalStateException("Node couldn't be fetched from persistent storage!");
    }

    return node;
  }

  /**
   * Persistent recovery signal for unfinished commits or cleanup; see
   * {@link #requireCommitRecovery()}.
   */
  @Override
  public Path getCommitFile() {
    Path marker = commitFile;
    if (marker == null) {
      // Two threads may both build it: the paths are immutable and equal.
      marker = RecoveryMarker.of(resourceConfig.resourcePath);
      commitFile = marker;
    }
    return marker;
  }

  @Override
  public W beginNodeTrx() {
    return beginNodeTrx(0, 0, TimeUnit.MILLISECONDS, AfterCommitState.KEEP_OPEN);
  }

  @Override
  public W beginNodeTrx(final int maxNodeCount) {
    return beginNodeTrx(maxNodeCount, 0, TimeUnit.MILLISECONDS, AfterCommitState.KEEP_OPEN);
  }

  @Override
  public W beginNodeTrx(final int maxTime, final TimeUnit timeUnit) {
    return beginNodeTrx(0, maxTime, timeUnit, AfterCommitState.KEEP_OPEN);
  }

  @Override
  public W beginNodeTrx(final int maxNodeCount, final int maxTime, final TimeUnit timeUnit) {
    return beginNodeTrx(maxNodeCount, maxTime, timeUnit, AfterCommitState.KEEP_OPEN);
  }

  @Override
  public W beginNodeTrx(final AfterCommitState afterCommitState) {
    return beginNodeTrx(0, 0, TimeUnit.MILLISECONDS, afterCommitState);
  }

  @Override
  public W beginNodeTrx(final int maxNodeCount, final AfterCommitState afterCommitState) {
    return beginNodeTrx(maxNodeCount, 0, TimeUnit.MILLISECONDS, afterCommitState);
  }

  @Override
  public W beginNodeTrx(final int maxTime, final TimeUnit timeUnit, final AfterCommitState afterCommitState) {
    return beginNodeTrx(0, maxTime, timeUnit, afterCommitState);
  }

  @Override
  public W beginNodeTrx(final int maxNodeCount, final int maxTime, final TimeUnit timeUnit,
      final AfterCommitState afterCommitState) {
    final W wtx = admitNodeTrx(maxNodeCount, maxTime, timeUnit, afterCommitState);
    try {
      // A request-scoped policy decides on the admitted writer, before the caller can change anything.
      ResourceAccessScope.writerAdmitted(wtx);
    } catch (final RuntimeException | Error refusal) {
      try (wtx) {
        // The policy held the writer: discard whatever it did, so the close cannot be refused.
        wtx.rollback();
      } catch (final RuntimeException | Error cleanupFailure) {
        refusal.addSuppressed(cleanupFailure);
      }
      throw refusal;
    }
    return wtx;
  }

  private W admitNodeTrx(final int maxNodeCount, final int maxTime, final TimeUnit timeUnit,
      final AfterCommitState afterCommitState) {
    assertNotInCommitCallback();
    synchronized (this) {
      // Authorize before acquiring a writer or touching its intent log.
      ResourceAccessScope.checkWrite(this);
      lastCommittedUberPage.get().getFeatures().requireWritable();
      assertNotClosing();
      requireKnownCommitOutcome();
      // Checks.
      assertAccess(getMostRecentRevisionNumber());
      if (maxNodeCount < 0 || maxTime < 0) {
        throw new SirixUsageException("maxNodeCount may not be < 0!");
      }
      requireNonNull(timeUnit);

      // KEEP_OPEN_ASYNC_FLUSH / KEEP_OPEN_ASYNC_COMMIT runtime guards.
      //
      // Both async modes append through FileChannelWriter regardless of backend (the
      // MEMORY_MAPPED storage constructs the identical writer — see MMStorage.createWriter),
      // so KEEP_OPEN_ASYNC_FLUSH is supported on FILE_CHANNEL and MEMORY_MAPPED alike. The
      // memory-mapped read side stays correct by ORDERING, not isolation: an async-flushed
      // offset becomes reachable (via cleanupSnapshot applying it to the page reference)
      // only after the background thread has fully appended and flushed the buffered tail
      // and released the flush permit — so any subsequent read of that offset, whether
      // through the write transaction's FileChannelReader or through an MMFileReader that a
      // fragment re-read obtains from resourceSession.createReader() (which remaps to the
      // grown file size under MMStorage's remapLock), observes fully written bytes via the
      // POSIX-unified page cache. Read-only sessions additionally never reach unpublished
      // offsets at all before the final synchronous commit publishes the revision.
      // KEEP_OPEN_ASYNC_COMMIT additionally publishes durable revisions from the background
      // thread and stays FILE_CHANNEL-only until that mid-transaction publication is
      // validated against concurrently remapping memory-mapped readers.
      if (afterCommitState == AfterCommitState.KEEP_OPEN_ASYNC_FLUSH
          || afterCommitState == AfterCommitState.KEEP_OPEN_ASYNC_COMMIT) {
        final StorageType storageType = getResourceConfig().getStorageType();
        final boolean supportedBackend = storageType == StorageType.FILE_CHANNEL
            || (afterCommitState == AfterCommitState.KEEP_OPEN_ASYNC_FLUSH && storageType == StorageType.MEMORY_MAPPED);
        if (!supportedBackend) {
          throw new IllegalArgumentException(afterCommitState + " requires the FILE_CHANNEL"
              + (afterCommitState == AfterCommitState.KEEP_OPEN_ASYNC_FLUSH
                  ? " or MEMORY_MAPPED"
                  : "")
              + " storage backend; got " + storageType);
        }
        if (maxTime > 0) {
          throw new IllegalArgumentException(
              afterCommitState + " does not support timed auto-commit; use count-based only");
        }
      }
    }

    // Make sure not to exceed available number of write transactions.
    // The writeLock is shared across ALL ResourceSession instances for the same resource
    // (via WriteLocksRegistry), so we cannot detect orphaned locks by checking only this
    // session's transaction maps - another session may legitimately hold the lock.
    awaitWriterPermit(5, "No read-write transaction available, please close the running read-write transaction first.");

    LOGGER.trace("Lock: lock acquired (beginNodeTrx)");

    boolean success = false;
    try {
      synchronized (this) {
        assertNotClosing();
        assertAccess(getMostRecentRevisionNumber());
        // Create new storage engine writer (shares the same ID with the node write trx).
        final int nodeTrxId = trxIDCounter.incrementAndGet();
        final int lastRev = getMostRecentRevisionNumber();
        final StorageEngineWriter storageEngineWriter =
            createPageTransaction(nodeTrxId, lastRev, lastRev, Abort.NO, true);

        final W wtx;
        try {
          final Node documentNode = getDocumentNode(storageEngineWriter);

          // Create new node write transaction. Listener binding happens inside this construction and
          // can deliberately fail closed (for example, an inconsistent persisted projection without
          // its required path summary). Until construction returns, the writer is not registered in
          // either transaction map, so no ordinary close path can find it.
          final var autoCommitDelay = Duration.of(maxTime, timeUnit.toChronoUnit());
          wtx = createNodeReadWriteTrx(nodeTrxId, storageEngineWriter, maxNodeCount, autoCommitDelay, documentNode,
              afterCommitState);
        } catch (final RuntimeException | Error constructionFailure) {
          closeUnregisteredWriter(storageEngineWriter, constructionFailure);
          throw constructionFailure;
        }

        // Remember node transaction for debugging and safe close.
        // noinspection unchecked
        if (nodeTrxMap.put(nodeTrxId, (R) wtx) != null
            || storageEngineWriterMap.put(nodeTrxId, storageEngineWriter) != null) {
          // Clean up: remove any entries we just inserted, then close resources.
          nodeTrxMap.remove(nodeTrxId);
          storageEngineWriterMap.remove(nodeTrxId);
          try {
            wtx.close();
          } finally {
            storageEngineWriter.close();
          }
          throw new SirixThreadedException(ID_GENERATION_EXCEPTION);
        }
        if (wtx instanceof InternalNodeTrx<?> nodeTrx) {
          resourceWriters.put(nodeTrxId, nodeTrx);
        }
        TransactionMetrics.onReadWriteTrxOpened();

        // From here on the writer has the permit until it is closed, also if its timer cannot start.
        success = true;
        if (wtx instanceof InternalNodeTrx<?> nodeTrx) {
          nodeTrx.startTimedCommits();
        }
        return wtx;
      }
    } finally {
      if (!success) {
        writeLock.release();
        LOGGER.trace("Lock: lock released (beginNodeTrx failed)");
      }
    }
  }

  /**
   * Wait for the resource's writer permit, which the caller then owns. Must be called without any
   * lock: the permit's owner needs the session monitor to commit and to close (TXN-105).
   *
   * @param seconds how long to wait at most
   * @param refusal the message of the refusal after that time
   * @throws SirixUsageException if another writer still holds the permit after {@code seconds}
   * @throws IllegalStateException if this session closed in the meantime
   * @throws SirixThreadedException if the thread is interrupted; its interrupt status is clear then,
   *         so that it can still close this session
   */
  private void awaitWriterPermit(final long seconds, final String refusal) {
    assert !Thread.holdsLock(this);
    try {
      if (writeLock.tryAcquire(seconds, TimeUnit.SECONDS)) {
        return;
      }
    } catch (final InterruptedException e) {
      throw new SirixThreadedException(e);
    }
    synchronized (this) {
      assertNotClosing();
      assertNotClosed();
    }
    throw new SirixUsageException(refusal);
  }

  /**
   * Close a writer whose node transaction constructor failed, without masking that primary failure.
   */
  private static void closeUnregisteredWriter(final StorageEngineWriter storageEngineWriter,
      final Throwable primaryFailure) {
    try {
      storageEngineWriter.close();
    } catch (final RuntimeException | Error cleanupFailure) {
      if (cleanupFailure != primaryFailure) {
        try {
          primaryFailure.addSuppressed(cleanupFailure);
        } catch (final RuntimeException | Error ignored) {
          // The constructor failure remains authoritative even if diagnostics cannot be attached.
        }
      }
    }
  }

  @Override
  // Keep staged ownership and first-failure handling explicit; cleanup must also run after Error.
  @SuppressWarnings("java:S1181")
  public void close() {
    assertCanClose();
    synchronized (this) {
      if (isClosed) {
        return;
      }
      closeAttempts++;
    }
    try (DatabaseNotifications.Retirement ignored = notifications.retire()) {
      closeQuiescent();
    } finally {
      synchronized (this) {
        closeAttempts--;
      }
    }
  }

  private void closeQuiescent() {
    final Set<NodeReadOnlyTrx> transactions = Collections.newSetFromMap(new IdentityHashMap<>());
    final Set<NodeReadOnlyTrx> unfinishedTransactions = Collections.newSetFromMap(new IdentityHashMap<>());
    final Set<StorageEngineReader> readers = Collections.newSetFromMap(new IdentityHashMap<>());
    synchronized (this) {
      if (isClosed) {
        return;
      }
      transactions.addAll(sharedTrxMap.values());
      transactions.addAll(nodeTrxMap.values());
      readers.addAll(storageEngineWriterMap.values());
      readers.addAll(storageEngineReaderMap.values());
    }
    Throwable failure = null;
    final ValidTimeReadCache cache = validTimeReadCache;
    if (cache != null) {
      try {
        cache.clear();
      } catch (final RuntimeException | Error e) {
        failure = e;
      }
    }
    // ClockSweepers and BufferManager caches are global; this session does not own them.
    for (final NodeReadOnlyTrx rtx : transactions) {
      if (!(rtx instanceof NodeTrx)) {
        continue;
      }
      if (!(rtx instanceof InternalNodeTrx<?>)) {
        try {
          if (rtx instanceof XmlNodeTrx xmlNodeTrx) {
            xmlNodeTrx.rollback();
          } else if (rtx instanceof JsonNodeTrx jsonNodeTrx) {
            jsonNodeTrx.rollback();
          }
        } catch (final RuntimeException | Error e) {
          failure = ShardedPageCache.retainCleanupFailure(failure, e);
        }
      }
      try {
        if (rtx instanceof InternalNodeTrx<?> nodeTrx) {
          nodeTrx.abort();
        } else {
          rtx.close();
        }
      } catch (final RuntimeException | Error e) {
        failure = ShardedPageCache.retainCleanupFailure(failure, e);
        if (!rtx.isClosed()) {
          unfinishedTransactions.add(rtx);
        }
      }
    }
    List<StorageEngineReader> unfinishedWriters = null;
    synchronized (this) {
      if (isClosed) {
        ShardedPageCache.rethrowCleanupFailure(failure);
        return;
      }
      readers.addAll(storageEngineWriterMap.values());
      readers.addAll(storageEngineReaderMap.values());
      for (final StorageEngineReader reader : readers) {
        if (!(reader instanceof StorageEngineWriter)) {
          continue;
        }
        boolean ownedByUnfinishedTransaction = false;
        for (final NodeReadOnlyTrx transaction : unfinishedTransactions) {
          if (reader.getTrxId() == transaction.getId()) {
            ownedByUnfinishedTransaction = true;
            break;
          }
        }
        if (ownedByUnfinishedTransaction) {
          continue;
        }
        try {
          reader.close();
        } catch (final RuntimeException | Error e) {
          failure = ShardedPageCache.retainCleanupFailure(failure, e);
          if (!reader.isClosed()) {
            if (unfinishedWriters == null) {
              unfinishedWriters = new ArrayList<>();
            }
            unfinishedWriters.add(reader);
          }
        }
      }
    }
    if (!unfinishedTransactions.isEmpty()) {
      ShardedPageCache.rethrowCleanupFailure(failure);
      return;
    }
    synchronized (this) {
      if (isClosed) {
        ShardedPageCache.rethrowCleanupFailure(failure);
        return;
      }
      transactions.addAll(sharedTrxMap.values());
      transactions.addAll(nodeTrxMap.values());
      for (final NodeReadOnlyTrx reader : transactions) {
        if (!(reader instanceof NodeTrx)) {
          try {
            reader.close();
          } catch (final RuntimeException | Error next) {
            failure = ShardedPageCache.retainCleanupFailure(failure, next);
            if (!reader.isClosed()) {
              unfinishedTransactions.add(reader);
            }
          }
        }
      }
      readers.addAll(storageEngineReaderMap.values());
      for (final StorageEngineReader reader : readers) {
        if (!(reader instanceof StorageEngineWriter)) {
          try {
            reader.close();
          } catch (final RuntimeException | Error next) {
            failure = ShardedPageCache.retainCleanupFailure(failure, next);
          }
        }
      }
      for (final Map.Entry<SharedTrxKey, R> entry : sharedTrxMap.entrySet()) {
        if (!unfinishedTransactions.contains(entry.getValue())) {
          sharedTrxMap.remove(entry.getKey(), entry.getValue());
        }
      }
      for (final Map.Entry<Integer, R> entry : nodeTrxMap.entrySet()) {
        if (!(entry.getValue() instanceof InternalNodeTrx<?>) && !unfinishedTransactions.contains(entry.getValue())) {
          nodeTrxMap.remove(entry.getKey(), entry.getValue());
        }
      }
      storageEngineReaderMap.clear();
      storageEngineWriterMap.clear();
      if (unfinishedWriters != null) {
        // A writer can refuse close while an async worker still owns its pages/channels. Storage
        // and session registration are dependencies of that worker, not independent close targets.
        // Keep ownership reachable so a later close can retry after the worker has terminated.
        for (final StorageEngineReader writer : unfinishedWriters) {
          storageEngineReaderMap.put(writer.getTrxId(), writer);
        }
      }
      if (unfinishedWriters != null || !nodeTrxMap.isEmpty() || !sharedTrxMap.isEmpty()) {
        ShardedPageCache.rethrowCleanupFailure(failure);
        return;
      }
      hotCommitScratch = null;
      if (sharedSession == null) {
        try {
          storage.close();
        } catch (final RuntimeException | Error e) {
          failure = ShardedPageCache.retainCleanupFailure(failure, e);
        }
        try {
          StoredOverflowPages.GLOBAL.clear(resourceConfig.getDatabaseId(), resourceConfig.getCacheIdentity());
        } catch (final RuntimeException | Error e) {
          failure = ShardedPageCache.retainCleanupFailure(failure, e);
        }
      }
      try {
        resourceStore.closeResourceSession(resourceConfig.getResource());
      } catch (final RuntimeException | Error e) {
        failure = ShardedPageCache.retainCleanupFailure(failure, e);
      } finally {
        // Transaction callbacks require an open session until all close attempts have finished.
        isClosed = true;
      }
      ShardedPageCache.rethrowCleanupFailure(failure);
    }
  }

  /**
   * Checks for valid revision.
   *
   * @param revision revision number to check
   * @throws IllegalStateException if {@link XmlResourceSessionImpl} is already closed
   * @throws IllegalArgumentException if revision isn't valid
   */
  @Override
  public void assertAccess(final int revision) {
    assertRevisionExists(revision);
    final RevisionIndex index = storage.getRevisionIndexHolder().get();
    // A fresh bootstrap has no on-disk record yet.
    if (revision < index.size()) {
      index.requireReadable(revision);
    }
  }

  private void assertRevisionExists(final int revision) {
    assertNotClosed();
    checkArgument(revision >= 0, "Revision must not be negative.");
    if (revision > getMostRecentRevisionNumber()) {
      throw new IllegalArgumentException(
          "Revision must not be bigger than " + Long.toString(getMostRecentRevisionNumber()) + "!");
    }
  }

  @Override
  public String toString() {
    return "ResourceSession{" + "resourceConfig=" + resourceConfig + ", isClosed=" + isClosed + '}';
  }

  private void assertNotClosing() {
    if (closeAttempts != 0) {
      throw new IllegalStateException("Resource session is closing");
    }
  }

  private void assertNotClosed() {
    if (isClosed) {
      throw new IllegalStateException("Resource session is already closed!");
    }
  }

  @Override
  public boolean hasRunningNodeWriteTrx() {
    assertNotClosed();
    // Taking the permit to find out would delay a writer and mislead another caller of this method.
    return writeLock.availablePermits() == 0;
  }

  /**
   * Set a new storage engine writer for a node transaction.
   *
   * @param transactionID storage engine writer transaction ID
   * @param storageEngineWriter storage engine writer
   */
  @Override
  public void setNodePageWriteTransaction(final int transactionID, final StorageEngineWriter storageEngineWriter) {
    assertNotClosed();
    storageEngineWriterMap.put(transactionID, storageEngineWriter);
  }

  /**
   * Close a storage engine writer for a node transaction.
   *
   * @param transactionID storage engine writer transaction ID
   * @throws SirixIOException if an I/O error occurs
   */
  @Override
  public void closeNodePageWriteTransaction(final int transactionID) {
    assertNotClosed();
    final StorageEngineReader storageEngineReader = storageEngineWriterMap.remove(transactionID);
    if (storageEngineReader != null) {
      storageEngineReader.close();
    }
  }

  /**
   * Close a write transaction.
   *
   * @param transactionID write transaction ID
   */
  @Override
  public synchronized void closeWriteTransaction(final int transactionID) {
    if (!(nodeTrxMap.get(transactionID) instanceof NodeTrx)) {
      return;
    }
    try {
      removeFromPageMapping(transactionID);
    } finally {
      resourceWriters.remove(transactionID);
      writeLock.release();
    }
  }

  /**
   * Close a read transaction.
   *
   * @param transactionID read transaction ID
   */
  @Override
  public synchronized void closeReadTransaction(final int transactionID) {
    if (nodeTrxMap.get(transactionID) instanceof NodeTrx) {
      return;
    }
    assertNotClosed();
    removeFromPageMapping(transactionID);
  }

  /**
   * Close a storage engine writer that is NOT bound to a node transaction.
   *
   * @param transactionID storage engine writer ID
   * @param storageEngineWriter the writer being closed; the bookkeeping entry is dropped only if the
   *        map still maps {@code transactionID} to exactly this instance
   */
  @Override
  public void closePageWriteTransaction(final int transactionID, final StorageEngineWriter storageEngineWriter) {
    assertNotClosed();

    try {
      storageEngineReaderMap.remove(transactionID, requireNonNull(storageEngineWriter));
    } finally {
      writeLock.release();
    }
  }

  /**
   * Close a storage engine reader: drop it from {@link #storageEngineReaderMap}.
   *
   * <p>
   * Removal is by (key, value) rather than by key alone. A storage engine reader bound to a node
   * transaction carries that transaction's id, and while ids are unique session-wide (see
   * {@link #trxIDCounter}) the two maps are keyed by different populations — so a bare
   * {@code remove(id)} from a bound reader could only ever be a no-op or, if the id spaces were ever
   * allowed to overlap again, evict a live foreign reader. Identity removal makes that structurally
   * impossible and is idempotent, so a double close cannot drop a successor that reused the id.
   *
   * @param transactionID storage engine reader ID
   * @param storageEngineReader the reader being closed
   */
  @Override
  public void closePageReadTransaction(final int transactionID, final StorageEngineReader storageEngineReader) {
    assertNotClosed();

    // Remove from internal map.
    storageEngineReaderMap.remove(transactionID, requireNonNull(storageEngineReader));
  }

  /**
   * Remove from internal maps.
   *
   * @param transactionID transaction ID to remove
   */
  private void removeFromPageMapping(final Integer transactionID) {
    assertNotClosed();

    // Capture removed entries so we can decrement the right activity counter.
    // storageEngineWriterMap is populated only for read-write trx; nodeTrxMap is
    // populated for both. The presence of a writer entry is the discriminator.
    final R removedTrx = nodeTrxMap.remove(transactionID);
    final StorageEngineWriter removedWriter = storageEngineWriterMap.remove(transactionID);

    if (removedTrx != null) {
      if (removedWriter != null) {
        TransactionMetrics.onReadWriteTrxClosed();
      } else {
        TransactionMetrics.onReadOnlyTrxClosed();
      }
    }
  }

  @Override
  public synchronized boolean isClosed() {
    return isClosed;
  }

  /**
   * Set last commited {@link UberPage}.
   *
   * @param page the new {@link UberPage}
   */
  @Override
  public void setLastCommittedUberPage(final UberPage page) {
    assertNotClosed();

    final DurabilityFence fence = durabilityFence();
    if (fence != null && (fence.isFenced() || fence.isHistoryInDoubt())) {
      // spec: TXN-705 clause 3 -- a fenced resource publishes nothing, whatever its beacons hold.
      return;
    }
    lastCommittedUberPage.set(requireNonNull(page));
    if (revisionListeners.isEmpty() && revisionSignals.isEmpty()) {
      return;
    }
    final int revision = page.getRevisionNumber();
    for (final IntConsumer signal : revisionSignals) {
      enqueueNotification(revision, signal);
    }
    for (final IntConsumer listener : revisionListeners) {
      enqueueNotification(revision, publishedRevision -> {
        try (R view = beginPostCommitReadOnlyTrx(publishedRevision)) {
          listener.accept(view.getRevisionNumber());
        }
      });
    }
  }

  @Override
  public final void addRevisionListener(final IntConsumer listener) {
    revisionListeners.addIfAbsent(requireNonNull(listener));
  }

  @Override
  public final void addRevisionSignal(final IntConsumer signal) {
    revisionSignals.addIfAbsent(requireNonNull(signal));
  }

  @Override
  public final void removeRevisionSignal(final IntConsumer signal) {
    revisionSignals.remove(requireNonNull(signal));
  }

  @Override
  public final void removeRevisionListener(final IntConsumer listener) {
    revisionListeners.remove(requireNonNull(listener));
  }

  @Override
  public long getIncarnationId() {
    return resourceConfig.getIncarnationId();
  }

  @Override
  public ResourceConfiguration getRetainedConfig() {
    return resourceConfig;
  }

  @Override
  public ResourceConfiguration getResourceConfig() {
    assertNotClosed();

    return resourceConfig;
  }

  /**
   * Get the revision epoch tracker for this resource session.
   *
   * @return the revision epoch tracker
   */
  public RevisionEpochTracker getRevisionEpochTracker() {
    return revisionEpochTracker;
  }

  @Override
  public int getMostRecentRevisionNumber() {
    assertNotClosed();

    return lastCommittedUberPage.get().getRevisionNumber();
  }

  @Override
  public synchronized PathSummaryReader openPathSummary(final int revision) {
    final StorageEngineReader storageEngineReader = beginStorageEngineReader(revision);
    try {
      return PathSummaryReader.getInstance(storageEngineReader, this);
    } catch (final RuntimeException | Error failure) {
      // TXN-205, TXN-911 clause 7: the summary, which would close its reader, was never built.
      try {
        storageEngineReader.close();
      } catch (final RuntimeException | Error cleanupFailure) {
        ShardedPageCache.retainCleanupFailure(failure, cleanupFailure);
      }
      throw failure;
    }
  }

  /**
   * {@inheritDoc}
   *
   * <p>
   * Every reader of a committed revision comes from here, whatever wraps it, so this is where
   * {@link TruncationFence} keeps readers off the revisions that a truncation removes.
   */
  @Override
  public StorageEngineReader beginStorageEngineReader(final int revision) {
    for (;;) {
      final TruncationFence.Admission admission = truncationFence.admit(revision);
      final NodeStorageEngineReader storageEngineReader;
      try {
        assertAccess(revision);
        storageEngineReader = openStorageEngineReader(revision, storage.createReader());
      } catch (final RuntimeException failure) {
        if (truncationFence.isCurrent(admission)) {
          throw failure;
        }
        // The revision may have been cut off while it was being read: ask the fence again.
        continue;
      }
      if (truncationFence.isCurrent(admission)) {
        return storageEngineReader;
      }
      storageEngineReader.close();
    }
  }

  /** Opens and registers a reader, which takes over {@code pageReader}. */
  private NodeStorageEngineReader openStorageEngineReader(final int revision, final Reader pageReader) {
    final int currentStorageEngineID = trxIDCounter.incrementAndGet();
    final NodeStorageEngineReader storageEngineReader =
        constructStorageEngineReader(currentStorageEngineID, revision, pageReader);
    TruncationFence.notifyTestHook("reader.constructed");
    // Safe close and the fence both find the open readers of this session here.
    if (storageEngineReaderMap.put(currentStorageEngineID, storageEngineReader) != null) {
      throw new SirixThreadedException(ID_GENERATION_EXCEPTION);
    }
    TruncationFence.notifyTestHook("reader.registered");
    return storageEngineReader;
  }

  /**
   * Takes over {@code pageReader}: the returned reader closes it, or this method when it fails. The
   * constructor reads the revision root, and the page reader holds a share of the storage's channels
   * or mappings that nobody else could give back (TXN-205). A truncation that overtakes an open fails
   * it here as well (TXN-404).
   */
  private NodeStorageEngineReader constructStorageEngineReader(final int id, final int revision,
      final Reader pageReader) {
    try {
      return NodeStorageEngineReader.ofCheckedRevision(id, this, lastCommittedUberPage.get(), revision, pageReader,
          bufferManager);
    } catch (final RuntimeException | Error failure) {
      try {
        pageReader.close();
      } catch (final RuntimeException | Error cleanupFailure) {
        ShardedPageCache.retainCleanupFailure(failure, cleanupFailure);
      }
      throw failure;
    }
  }

  @Override
  public final boolean mayRefuseToShortenFiles() {
    return storage.mayRefuseToShortenFiles();
  }

  @Override
  public final void requireNoUserReadersAbove(final int revision) {
    truncationFence.requireNoUserReadersAbove(revision);
  }

  @Override
  public final RevisionRemoval beginRevisionRemoval(final int revision) {
    return truncationFence.beginRemoval(revision);
  }

  @Override
  public StorageEngineWriter beginStorageEngineWriter() {
    assertNotInCommitCallback();
    return InternalResourceSession.super.beginStorageEngineWriter();
  }

  @Override
  public StorageEngineWriter beginStorageEngineWriter(final int revision) {
    assertNotInCommitCallback();
    synchronized (this) {
      ResourceAccessScope.checkWrite(this);
      lastCommittedUberPage.get().getFeatures().requireWritable();
      assertNotClosing();
      requireKnownCommitOutcome();
      assertAccess(revision);
    }

    // Make sure not to exceed available number of write transactions.
    awaitWriterPermit(20, "No write transaction available, please close the write transaction first.");

    LOGGER.debug("Lock: lock acquired (beginStorageEngineWriter)");

    boolean success = false;
    try {
      synchronized (this) {
        assertNotClosing();
        assertAccess(revision);
        final int currentStorageEngineID = trxIDCounter.incrementAndGet();
        final int lastRev = getMostRecentRevisionNumber();
        final StorageEngineWriter storageEngineWriter =
            createPageTransaction(currentStorageEngineID, lastRev, lastRev, Abort.NO, false);

        // Remember storage engine writer for debugging and safe close.
        if (storageEngineReaderMap.put(currentStorageEngineID, storageEngineWriter) != null) {
          throw new SirixThreadedException(ID_GENERATION_EXCEPTION);
        }

        success = true;
        return storageEngineWriter;
      }
    } finally {
      if (!success) {
        writeLock.release();
        LOGGER.debug("Lock: lock released (beginStorageEngineWriter failed)");
      }
    }
  }

  @Override
  public Optional<R> getNodeReadTrxByTrxId(final Integer ID) {
    assertNotClosed();

    return Optional.ofNullable(nodeTrxMap.get(ID));
  }

  @Override
  public synchronized Optional<W> getNodeTrx() {
    assertNotClosed();

    // noinspection unchecked
    final Optional<W> writer =
        nodeTrxMap.values().stream().filter(NodeTrx.class::isInstance).map(rtx -> (W) rtx).findAny();
    if (writer.isPresent()) {
      ResourceAccessScope.checkWrite(this);
    }
    return writer;
  }

  /**
   * Number of currently-open read-only or read-write node transactions on this session. Useful for
   * diagnostics and for asserting the absence of resource leaks in tests.
   */
  public int activeTrxCount() {
    return nodeTrxMap.size();
  }

  /**
   * Number of storage engine readers/writers this session still tracks as open. Every entry is
   * dropped when its reader closes, so a workload that opens and closes transactions in a loop must
   * leave this bounded — it is the direct leak signal for {@link #storageEngineReaderMap}.
   */
  public int activeStorageEngineReaderCount() {
    return storageEngineReaderMap.size();
  }

  /**
   * {@inheritDoc}
   */
  @Override
  public R beginNodeReadOnlyTrx(final Instant pointInTime) {
    requireNonNull(pointInTime);
    assertNotClosed();

    final int revision = getRevisionNumber(pointInTime);
    return beginNodeReadOnlyTrx(revision);
  }

  private int binarySearch(final long timestamp) {
    if (USE_OPTIMIZED_REVISION_SEARCH) {
      return binarySearchOptimized(timestamp);
    }
    return binarySearchLegacy(timestamp);
  }

  /**
   * Optimized revision search using SIMD/Eytzinger layout. Uses cache-friendly data structures for
   * better performance.
   * 
   * @param timestamp the timestamp to search for (epoch micros)
   * @return revision index if exact match, or -(insertionPoint + 1) if not found
   */
  private int binarySearchOptimized(final long timestamp) {
    final RevisionIndexHolder holder = storage.getRevisionIndexHolder();
    final RevisionIndex index = holder.get();
    return index.findRevision(timestamp);
  }

  /**
   * Legacy binary search implementation. Kept for rollback purposes if optimized search has issues.
   * 
   * @param timestamp the timestamp to search for (epoch micros)
   * @return revision index if exact match, or -(insertionPoint + 1) if not found
   */
  private int binarySearchLegacy(final long timestamp) {
    int low = 0;
    int high = getMostRecentRevisionNumber();

    try (final Reader reader = storage.createReader()) {
      while (low <= high) {
        final int mid = (low + high) >>> 1;

        final long midVal = CommitTimestamps.toEpochMicros(reader.readRevisionRootPageCommitTimestamp(mid));
        final int cmp = Long.compare(midVal, timestamp);

        if (cmp < 0)
          low = mid + 1;
        else if (cmp > 0)
          high = mid - 1;
        else
          return mid; // key found
      }
    }

    return -(low + 1); // key not found
  }

  /**
   * {@inheritDoc}
   */
  @Override
  public int getRevisionNumber(final Instant pointInTime) {
    requireNonNull(pointInTime);
    assertNotClosed();

    // VER-202: compare at microsecond resolution with the probe truncated toward the past, which
    // leaves the floor result unchanged. Primitive conversion, so the probe allocates nothing.
    final long timestamp = CommitTimestamps.toEpochMicros(pointInTime);
    final int mostRecentRevision = getMostRecentRevisionNumber();

    int revision = binarySearch(timestamp);

    if (revision >= 0) {
      // Exact match found. The index learns a revision when its record is written, before the commit is
      // published, and a candidate with an unknown outcome never is (spec: TXN-705 clause 3).
      return Math.min(revision, mostRecentRevision);
    }

    // revision < 0 means not found, convert to insertion point
    final int insertionPoint = -revision - 1;

    if (insertionPoint == 0) {
      // Timestamp is before all revisions - return earliest (revision 0)
      return 0;
    } else if (insertionPoint > mostRecentRevision) {
      // Timestamp is after all revisions - return most recent
      return mostRecentRevision;
    } else {
      // Timestamp is between revisions - return the floor (previous revision)
      return insertionPoint - 1;
    }
  }

  @Override
  public int getRevisionNumber(final Instant pointInTime, final int revisionCeiling) {
    requireNonNull(pointInTime);
    checkArgument(revisionCeiling >= 0, "Revision ceiling must not be negative.");
    assertRevisionExists(revisionCeiling);

    final RevisionIndex index = storage.getRevisionIndexHolder().get();
    final long timestamp = CommitTimestamps.toEpochMicros(pointInTime);
    if (timestamp >= index.getTimestampMicros(revisionCeiling)) {
      return revisionCeiling;
    }

    int low = 0;
    int high = revisionCeiling - 1;
    while (low <= high) {
      final int mid = (low + high) >>> 1;
      if (index.getTimestampMicros(mid) <= timestamp) {
        low = mid + 1;
      } else {
        high = mid - 1;
      }
    }
    return Math.max(0, high);
  }

  @Override
  public Optional<User> getUser() {
    assertNotClosed();

    return Optional.ofNullable(user);
  }

  @Override
  public synchronized R getOrCreateSharedReadOnlyTrx(final int revision) {
    assertNotClosed();
    final var key = new SharedTrxKey(Thread.currentThread().threadId(), revision);
    final R shared = sharedTrxMap.get(key);
    // Its caller may have closed it, for example to let a truncation proceed (TXN-404).
    if (shared != null && !shared.isClosed()) {
      return shared;
    }
    // Shared by every query that reads this revision on this thread, so it outlives any one of them.
    final R opened = ReadTransactionScope.outside(() -> beginNodeReadOnlyTrx(revision));
    sharedTrxMap.put(key, opened);
    return opened;
  }

  @Override
  public void closeSharedReadOnlyTrxs(final int revision) {
    final var iterator = sharedTrxMap.entrySet().iterator();
    while (iterator.hasNext()) {
      final var entry = iterator.next();
      if (entry.getKey().revision() == revision) {
        entry.getValue().close();
        iterator.remove();
      }
    }
  }
}
