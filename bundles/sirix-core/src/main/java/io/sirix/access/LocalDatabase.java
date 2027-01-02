package io.sirix.access;

import io.sirix.cache.ShardedPageCache;
import io.sirix.io.ResourceFormatCompatibility.Proof;
import io.sirix.exception.UnsupportedFormatVersionException;
import io.sirix.utils.ToStringHelper;
import io.sirix.index.aggregate.DerivedIndexMaintainer;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.index.IndexType;
import io.sirix.settings.VersioningType;
import com.google.crypto.tink.InsecureSecretKeyAccess;
import com.google.crypto.tink.KeysetHandle;
import com.google.crypto.tink.TinkJsonProtoKeysetFormat;
import com.google.crypto.tink.streamingaead.PredefinedStreamingAeadParameters;
import io.sirix.access.trx.node.AbstractResourceSession;
import io.sirix.access.trx.node.AfterCommitState;
import io.sirix.access.trx.node.ImportedCommit;
import io.sirix.access.trx.node.InternalNodeTrx;
import io.sirix.api.Database;
import io.sirix.api.NodeCursor;
import io.sirix.api.NodeReadOnlyTrx;
import io.sirix.api.NodeTrx;
import io.sirix.access.ReplacementNames.Creation;
import io.sirix.api.ResourceCreation;
import io.sirix.api.ResourceReplacement;
import io.sirix.api.ResourceSession;
import io.sirix.api.WritePrecondition;
import io.sirix.api.Transaction;
import io.sirix.api.TransactionManager;
import io.sirix.cache.BufferManager;
import io.sirix.exception.CommitOutcomeUnknownException;
import io.sirix.exception.SirixException;
import io.sirix.exception.SirixIOException;
import io.sirix.exception.SirixPreconditionFailedException;
import io.sirix.exception.SirixRuntimeException;
import io.sirix.exception.SirixUsageException;
import io.sirix.exception.UnsupportedStoreFeatureException;
import io.sirix.io.DurabilityFence;
import io.sirix.io.DurableFiles;
import io.sirix.io.InterruptedFirstCommitRecovery;
import io.sirix.page.UberPage;
import io.sirix.io.IOStorage;
import io.sirix.io.ResourceFormatCompatibility;
import io.sirix.page.StoreFeatures;
import io.sirix.io.StorageType;
import io.sirix.index.projection.ProjectionIndexCatalog;
import io.sirix.index.projection.ProjectionSortedRunSpill;
import io.sirix.io.SuperblockValidator;
import io.sirix.io.bytepipe.ByteHandler;
import io.sirix.io.bytepipe.ByteHandlerPipeline;
import io.sirix.io.bytepipe.Encryptor;
import io.sirix.io.ram.RAMStorage;
import io.sirix.utils.SirixFiles;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.security.GeneralSecurityException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Function;
import java.util.function.Predicate;
import java.util.stream.Stream;
import java.util.concurrent.atomic.AtomicReference;
import org.jspecify.annotations.Nullable;

import static java.util.Objects.requireNonNull;

public final class LocalDatabase<T extends ResourceSession<? extends NodeReadOnlyTrx, W>, W extends NodeTrx & NodeCursor>
    implements Database<T> {

  /**
   * Logger for {@link LocalDatabase}.
   */
  private static final Logger logger = LoggerFactory.getLogger(LocalDatabase.class);

  /**
   * Unique ID of a resource.
   */
  private final AtomicLong resourceID = new AtomicLong();

  /**
   * The transaction manager.
   */
  private final TransactionManager transactionManager;

  /**
   * Determines if the database instance is in the closed state or not.
   */
  private volatile boolean isClosed;
  private volatile boolean closing;
  private final AtomicReference<RuntimeException> replacementFailure = new AtomicReference<>();

  private @Nullable DerivedIndexMaintainer derivedMaintainer;

  /**
   * Central repository of all resource-ID/resource-name tuples. Uses two synchronized maps (forward +
   * inverse) as a replacement for Guava BiMap.
   */
  private final Map<Long, String> resourceIDsToResourceNames;
  private final Map<String, Long> resourceNamesToResourceIDs;

  /**
   * DatabaseConfiguration with fixed settings.
   */
  private final DatabaseConfiguration dbConfig;

  /**
   * The resource store to open/close resource sessions.
   */
  private final ResourceStore<T> resourceStore;
  private final DatabaseNotifications notifications;

  private final PathBasedPool<ResourceSession<?, ?>> resourceSessions;

  /**
   * This field should be used to fetch the locks for resource sessions.
   */
  private final WriteLocksRegistry writeLocks;

  /**
   * The global buffer manager shared across all databases and resources.
   */
  private final BufferManager bufferManager;

  /**
   * Names of discarded IN_MEMORY resources whose directories could not be retired (TXN-615 clauses 6,
   * 7 and 8). They are treated as absent; creating one retries the retirement.
   */
  private final Set<String> hiddenInMemoryLeftovers = ConcurrentHashMap.newKeySet();

  private volatile boolean retirementScanPending;

  /**
   * Internal resource names of the replacements (TXN-405) and stores (TXN-407) this instance has
   * open, mapped to their target. A replacement name nothing reserves is a leftover: it can be
   * neither created nor opened, and the recovery scan resolves it.
   */
  private final Map<String, String> reservedReplacements = new ConcurrentHashMap<>();

  private final Map<Path, ResourceConfiguration> knownInMemoryResources = new HashMap<>();

  /** What running backups pin (TXN-614). Nothing but a drop, a replacement or a backup touches it. */
  private final BackupPinRegistry backupPins = new BackupPinRegistry();

  private final Map<Path, CleanupProof> pendingCleanup = new HashMap<>();

  private record CleanupProof(@Nullable Path source, @Nullable UUID incarnation) {
  }

  /**
   * Constructor.
   *
   * @param transactionManager A manager for database transactions.
   * @param dbConfig {@link ResourceConfiguration} reference to configure the {@link Database}
   * @param resourceStore The resource store used by this database.
   * @param writeLocks Manages the locks for resource sessions.
   * @param resourceSessions The pool for resource sessions.
   */
  public LocalDatabase(final TransactionManager transactionManager, final DatabaseConfiguration dbConfig,
      final ResourceStore<T> resourceStore, final WriteLocksRegistry writeLocks,
      final PathBasedPool<ResourceSession<?, ?>> resourceSessions) {
    this.transactionManager = transactionManager;
    this.dbConfig = requireNonNull(dbConfig);
    this.resourceStore = resourceStore;
    this.notifications = requireNonNull(resourceStore.getNotifications());
    this.notifications.bindDatabase(dbConfig.getDatabaseFile());
    this.resourceSessions = resourceSessions;
    this.writeLocks = writeLocks;
    this.resourceIDsToResourceNames = new HashMap<>();
    this.resourceNamesToResourceIDs = new HashMap<>();
    this.bufferManager = Databases.getGlobalBufferManager();
  }

  String canonicalResourceName(final String name) {
    ResourceAccessScope.checkResource(dbConfig.getDatabaseFile(), name, false);
    final String canonicalName = ResourceConfiguration.canonicalResourceName(name);
    final Path path =
        dbConfig.getDatabaseFile().resolve(DatabaseConfiguration.DatabasePaths.DATA.getFile()).resolve(canonicalName);
    if (!Files.exists(path)) {
      return canonicalName;
    }
    try {
      return path.toRealPath().getFileName().toString();
    } catch (final IOException exception) {
      throw new SirixIOException(exception);
    }
  }

  private boolean hasKnownInMemorySource(final Path resourceFile) {
    final String name = resourceFile.getFileName().toString();
    return DerivedIndexMaintainer.isDerivedResourceName(name) && knownInMemoryResources.containsKey(
        resourceFile.resolveSibling(name.substring(0, name.length() - DerivedIndexMaintainer.SUFFIX.length())));
  }

  record OpenedSession<S extends ResourceSession<? extends NodeReadOnlyTrx, ? extends NodeTrx>>(S session,
      @Nullable JsonResourceSession derivedSource, boolean newlyAcquired) {
  }

  @Override
  public T beginResourceSession(final String resourceName) {
    final OpenedSession<T> opened = beginResourceSession(resourceName, null);
    finishResourceOpen(opened);
    return opened.session();
  }

  private synchronized OpenedSession<T> beginResourceSession(final String resourceName,
      final @Nullable Proof compatibility) {
    assertAcceptingResources();
    ensureInMemoryLeftoversRetired();
    final String canonicalName = canonicalResourceName(resourceName);
    final Path dataDir = dbConfig.getDatabaseFile().resolve(DatabaseConfiguration.DatabasePaths.DATA.getFile());
    final Path resourcePath = dataDir.resolve(canonicalName);

    if (!Files.exists(resourcePath) || hiddenInMemoryLeftovers.contains(canonicalName)
        || InMemoryResources.isRetiredResourceName(canonicalName)
        || (ReplacementNames.isReplacementName(canonicalName) && !isReservedReplacement(canonicalName))) {
      throw new SirixUsageException("Resource could not be opened (since it was not created?) at location",
          resourcePath.toString());
    }

    if (resourceStore.hasOpenResourceSession(resourcePath)) {
      final T session = resourceStore.getOpenResourceSession(resourcePath);
      return new OpenedSession<>(session, prepareDerivedIndexes(session, canonicalName), false);
    }

    final ResourceConfiguration resourceConfig = ResourceConfiguration.deserialize(resourcePath);
    if (resourceConfig.storageType == StorageType.IN_MEMORY || hasKnownInMemorySource(resourcePath)) {
      knownInMemoryResources.put(resourcePath, resourceConfig);
    } else {
      knownInMemoryResources.remove(resourcePath);
    }

    // Resource must be associated with this database.
    assert resourceConfig.resourcePath.getParent().getParent().equals(dbConfig.getDatabaseFile());

    // Keep track of the resource-ID.
    biMapForcePut(resourceConfig.getID(), resourceConfig.getResource().getFileName().toString());

    // Use the global BufferManager for this resource session.
    // Cache keys include (databaseId, resourceId) to prevent collisions.
    final T session = compatibility == null
        ? resourceStore.beginResourceSession(resourceConfig, bufferManager, resourcePath)
        : resourceStore.beginResourceSession(resourceConfig, bufferManager, resourcePath, compatibility);
    final StoreFeatures features = ((AbstractResourceSession<?, ?>) session).getStoreFeatures();
    if (!features.hasUnknownReadOnlyCompat()) {
      ProjectionSortedRunSpill.removeOrphanedRuns(resourceConfig);
    }
    return new OpenedSession<>(session, prepareDerivedIndexes(session, canonicalName), true);
  }

  private @Nullable JsonResourceSession prepareDerivedIndexes(final T session, final String canonicalName) {
    final ResourceConfiguration resourceConfig = session.getResourceConfig();
    final StoreFeatures features = ((AbstractResourceSession<?, ?>) session).getStoreFeatures();
    if (!features.hasUnknownReadOnlyCompat() && DerivedIndexMaintainer.enabled(resourceConfig)
        && resourceConfig.getValidTimeConfig() != null && session instanceof JsonResourceSession json
        && !DerivedIndexMaintainer.isDerivedResourceName(canonicalName)) {
      final AbstractResourceSession<?, ?> shared = (AbstractResourceSession<?, ?>) session;
      shared.initializeDerivedIndexesWith(() -> enableDerivedIndexes(json, DerivedActivation.DECLARED));
      return json;
    }
    return null;
  }

  void finishResourceOpen(final OpenedSession<?> opened) {
    final @Nullable JsonResourceSession source = opened.derivedSource();
    if (source != null) {
      try {
        enableDerivedIndexes(source, DerivedActivation.OPPORTUNISTIC);
      } catch (final RuntimeException | Error failure) {
        if (opened.newlyAcquired()) {
          try {
            opened.session().close();
          } catch (final RuntimeException | Error cleanupFailure) {
            failure.addSuppressed(cleanupFailure);
          }
        }
        throw failure;
      }
    }
  }

  /**
   * Why derived indexes are being installed, which is what a failure to install them means.
   */
  private enum DerivedActivation {
    /**
     * A caller declared a temporal aggregate, so installing the hidden derived resource IS the caller's
     * request. A failure is the declaration's failure and must reach the caller: absorbing it would let
     * {@code createIndexes} report success while the index it was asked to create does not exist, and
     * the resource would serve the exact fallback for the rest of its session with nothing but a log
     * line to say so.
     */
    DECLARED,

    /**
     * A resource is being opened and may carry derived indexes from an earlier session. Installing them
     * is opportunistic: every query retains the exact fallback, so the named availability failures of
     * {@link #enableDerivedIndexes} are absorbed. Format-version refusals still stop the open under
     * FMT-401 in {@code spec/FMT-disk-format.md}.
     */
    OPPORTUNISTIC
  }

  /**
   * Installs the hidden derived resource and registers it with the maintainer.
   *
   * <p>
   * {@link DerivedActivation#DECLARED} propagates every failure.
   * {@link DerivedActivation#OPPORTUNISTIC} absorbs only the named exceptions that mean "this derived
   * store is unusable" — a broken or forward-incompatible store ({@link SirixException},
   * {@link SirixRuntimeException}, {@link UnsupportedStoreFeatureException}), a snapshot whose
   * frontier has no durable mapping ({@link IllegalStateException}), or a derived subtree that cannot
   * be walked or removed ({@link UncheckedIOException}), or an authorization policy that does not
   * grant writes to the hidden derived resource ({@link SecurityException}) — and lets anything else
   * through. Foreign format versions always propagate. Runtime failures outside these named types are
   * not treated as an optional fallback.
   */
  private void enableDerivedIndexes(final JsonResourceSession source, final DerivedActivation activation) {
    final boolean onlyIfDeclared = activation == DerivedActivation.OPPORTUNISTIC;
    try {
      synchronized (this) {
        assertAcceptingResources();
        if (!needsDerivedInitialization(source, onlyIfDeclared)) {
          return;
        }
      }
      try (var retirement = notifications.retire()) {
        synchronized (this) {
          assertAcceptingResources();
          if (!needsDerivedInitialization(source, onlyIfDeclared)) {
            return;
          }
          final AbstractResourceSession<?, ?> shared = (AbstractResourceSession<?, ?>) source;
          final JsonResourceSession derived = openDerivedResource(source);
          shared.retainForDerivedIndexes();
          ((AbstractResourceSession<?, ?>) derived).retainForDerivedIndexes();
          resourceSessions.removeObject(source.getResourcePath(), source);
          resourceSessions.removeObject(derived.getResourcePath(), derived);
          if (derivedMaintainer == null) {
            derivedMaintainer = new DerivedIndexMaintainer(getName(), notifications.getCommitsInProgress());
          }
          shared.setDerivedResource(derivedMaintainer.register(source, derived));
        }
      }
    } catch (final UnsupportedFormatVersionException unsupported) {
      throw unsupported;
    } catch (final SirixException | SirixRuntimeException | UnsupportedStoreFeatureException | IllegalStateException
        | UncheckedIOException | SecurityException unavailable) {
      if (activation == DerivedActivation.DECLARED) {
        throw unavailable;
      }
      logger.error("Derived resource unavailable for {}; queries retain exact fallback", source.getResourcePath(),
          unavailable);
    }
  }

  private boolean needsDerivedInitialization(final JsonResourceSession source, final boolean onlyIfDeclared) {
    if (((AbstractResourceSession<?, ?>) source).getDerivedResource() != null) {
      return false;
    }
    final Path path = source.getResourcePath();
    return !onlyIfDeclared || Files.exists(path.resolveSibling(path.getFileName() + DerivedIndexMaintainer.SUFFIX))
        || source.getMostRecentRevisionNumber() != 0
            && source.getRtxIndexController(source.getMostRecentRevisionNumber())
                     .getIndexes()
                     .getNrOfIndexDefsWithType(IndexType.TEMPORAL_AGGREGATE) != 0;
  }

  private JsonResourceSession openDerivedResource(final JsonResourceSession source) {
    final String name = source.getResourcePath().getFileName() + DerivedIndexMaintainer.SUFFIX;
    final Path derivedPath = source.getResourcePath().resolveSibling(name);
    final List<ByteHandler> sourceHandlers = source.getResourceConfig().byteHandlePipeline.getComponents();
    final boolean encrypted = sourceHandlers.stream().anyMatch(Encryptor.class::isInstance);
    if (Files.exists(derivedPath)) {
      ResourceConfiguration derivedConfig = null;
      try {
        derivedConfig = ResourceConfiguration.deserialize(derivedPath);
        final Proof derivedCompatibility = ResourceFormatCompatibility.verify(derivedConfig);
        derivedCompatibility.uberPage().getFeatures().requireWritable();
        if (ResourceConfiguration.ResourcePaths.compareStructure(derivedPath) != 0) {
          throw new SirixIOException("Incomplete derived resource: " + name);
        }
        if (encrypted) {
          final List<ByteHandler> derivedHandlers = derivedConfig.byteHandlePipeline.getComponents();
          for (final ByteHandler handler : sourceHandlers) {
            if (handler instanceof Encryptor && !derivedHandlers.contains(handler)) {
              throw new SirixIOException("Derived resource does not preserve source encryption: " + name);
            }
          }
        }
        final JsonResourceSession derived =
            (JsonResourceSession) beginResourceSession(name, derivedCompatibility).session();
        DerivedIndexMaintainer.validateSnapshot(derived);
        return derived;
      } catch (final UnsupportedStoreFeatureException unsupported) {
        throw unsupported;
      } catch (final RuntimeException unreadable) {
        // Missing settings must not bypass the side-effect-free compatibility gate before deletion.
        // Derived stores use the default pipeline, or the source's pipeline when encrypted.
        final Proof compatibility;
        if (derivedConfig != null) {
          compatibility = ResourceFormatCompatibility.verify(derivedConfig);
        } else {
          final ResourceConfiguration.Builder probe = ResourceConfiguration.newBuilder(name);
          if (encrypted) {
            probe.byteHandlerPipeline(new ByteHandlerPipeline(source.getResourceConfig().byteHandlePipeline));
          }
          compatibility =
              ResourceFormatCompatibility.verifyWithoutSettings(probe.build().setDatabaseConfiguration(dbConfig));
        }
        compatibility.uberPage().getFeatures().requireWritable();
        logger.warn("Rebuilding unreadable derived resource {} from the source log", name, unreadable);
        final Path path = source.getResourcePath().resolveSibling(name);
        final T existing = resourceStore.getOpenResourceSession(path);
        if (existing != null) {
          resourceSessions.removeObject(path, existing);
        }
        removeResourceInternal(name);
      }
    }
    final ResourceConfiguration.Builder builder =
        ResourceConfiguration.newBuilder(name)
                             .storageType(StorageType.FILE_CHANNEL)
                             .versioningApproach(VersioningType.SLIDING_SNAPSHOT)
                             .storeDiffs(false)
                             .storeNodeHistory(false)
                             .buildPathSummary(false)
                             .customCommitTimestamps(true)
                             .aggregateKernel(true);
    if (encrypted) {
      builder.byteHandlerPipeline(new ByteHandlerPipeline(source.getResourceConfig().byteHandlePipeline));
    }
    if (!createResource(builder.build(), null)) {
      throw new SirixIOException("Could not create derived resource " + name);
    }
    return (JsonResourceSession) beginResourceSession(name);
  }

  /** A handle owns user sessions; the database owns their common storage and revision state. */
  synchronized <S extends ResourceSession<? extends NodeReadOnlyTrx, ? extends NodeTrx>> ResourceStore<S> newUserResourceStore(
      final User user) {
    requireNonNull(user);
    assertAcceptingResources();
    final AtomicReference<ResourceStore<S>> storeReference = new AtomicReference<>();
    final ResourceStore<S> store = new ResourceStoreImpl<>(resourceSessions, (config, buffers, path) -> {
      final T shared = resourceStore.getOpenResourceSession(path);
      // ResourceStoreImpl stores this factory without invoking it; storeReference is set before
      // this store is returned to a handle, so every later factory invocation sees that store.
      @SuppressWarnings({"unchecked", "NullAway"})
      final S session = (S) ((AbstractResourceSession<?, ?>) shared).openUserSession(storeReference.get(), user);
      return session;
    }, session -> ((AbstractResourceSession<?, ?>) session).releaseUserSession(), this, notifications);
    storeReference.set(store);
    return store;
  }

  synchronized <S extends ResourceSession<? extends NodeReadOnlyTrx, ? extends NodeTrx>> OpenedSession<S> beginUserResourceSession(
      final String resourceName, final ResourceStore<S> userStore) {
    final String canonicalName = canonicalResourceName(resourceName);
    if (DerivedIndexMaintainer.isDerivedResourceName(canonicalName)) {
      throw new SirixUsageException("Derived resources are internal: " + canonicalName);
    }
    final OpenedSession<T> opened = beginResourceSession(canonicalName, null);
    final T shared = opened.session();
    // The hidden database-owned session keeps storage warm, but is not a user of the resource.
    // The user session registration below is atomic with respect to removeResource's guard.
    resourceSessions.removeObject(shared.getResourcePath(), shared);
    final boolean newlyAcquired = !userStore.hasOpenResourceSession(shared.getResourcePath());
    return new OpenedSession<>(
        userStore.beginResourceSession(shared.getResourceConfig(), bufferManager, shared.getResourcePath()),
        opened.derivedSource(), newlyAcquired);
  }

  @Override
  public String getName() {
    return dbConfig.getDatabaseName();
  }

  @Override
  public boolean createResource(final ResourceConfiguration resourceConfig) {
    notifications.assertNotInCallback();
    if (DerivedIndexMaintainer.isDerivedResourceName(canonicalResourceName(requireNonNull(resourceConfig).getName()))) {
      throw new SirixUsageException("Derived resource names are reserved");
    }
    return createResource(resourceConfig, null);
  }

  boolean createResource(final ResourceConfiguration resourceConfig,
      final @Nullable ResourceStore<? extends ResourceSession<? extends NodeReadOnlyTrx, ? extends NodeTrx>> userStore) {
    return createResource(resourceConfig, userStore, null);
  }

  /** Creates a resource whose revision 0 is committed as {@code bootstrap} says, if it is given. */
  boolean createResource(final ResourceConfiguration resourceConfig,
      final @Nullable ResourceStore<? extends ResourceSession<? extends NodeReadOnlyTrx, ? extends NodeTrx>> userStore,
      final @Nullable ImportedCommit bootstrap) {
    try (var retirement = notifications.retire()) {
      return createResourceQuiescent(resourceConfig, userStore, bootstrap);
    }
  }

  private synchronized boolean createResourceQuiescent(final ResourceConfiguration resourceConfig,
      final @Nullable ResourceStore<? extends ResourceSession<? extends NodeReadOnlyTrx, ? extends NodeTrx>> userStore,
      final @Nullable ImportedCommit bootstrap) {
    assertAcceptingResources();
    ensureInMemoryLeftoversRetired();
    ResourceAccessScope.checkResource(dbConfig.getDatabaseFile(), requireNonNull(resourceConfig).getName(), true);

    resourceConfig.setDatabaseConfiguration(dbConfig);
    final Path path = resourceConfig.getResource();
    requireCreatableResourceName(resourceConfig, userStore != null);
    requireValidTimePathsOfModel(resourceConfig);

    // A leftover of a former IN_MEMORY resource holds nothing: retry its removal (TXN-615 clause 7).
    final String name = path.getFileName().toString();
    if (hiddenInMemoryLeftovers.contains(name) && retireInMemoryResource(path, name) != null) {
      return false;
    }

    // If file is existing, skip.
    if (Files.exists(path)) {
      return false;
    }
    boolean returnVal;
    boolean announced = false;
    try {
      returnVal = createResourceStructure(resourceConfig, path);

      if (returnVal) {
        // If everything was correct so far, initialize storage.

        // Serialization of the config. Bump the persisted max resource ID BEFORE serializing:
        // ResourceConfiguration.serialize() re-writes the database config as its last step, and the
        // old ordering left dbConfig's max at the OLD value at that moment (setMaximumResourceID ran
        // afterwards, in memory only). The on-disk counter therefore stayed one behind, so after a
        // reopen the next createResource re-assigned the SAME id — colliding in the resource bimap
        // and, because the GLOBAL BufferManager keys caches by (databaseId, resourceId), serving one
        // resource's cached pages for another (cross-resource data leak).
        resourceID.set(dbConfig.getMaxResourceID());
        resourceConfig.setID(resourceID.getAndIncrement());
        dbConfig.setMaximumResourceID(resourceID.get());
        // FMT-209: every creation, including a recreation under a former name, draws its own id.
        resourceConfig.drawIncarnationIdForCreation();
        ResourceConfiguration.serialize(resourceConfig);
        announced = true;
        ResourceAccessScope.resourceCreated(resourceConfig);

        // The settings and folder names must be durable before revision 0 commits into the resource;
        // the resource's own name becomes durable last, once it is complete (TXN-616).
        DurableFiles.syncDirectory(path);
        returnVal = bootstrapResource(resourceConfig, userStore, bootstrap);
        if (returnVal) {
          DurableFiles.syncDirectory(path.toAbsolutePath().getParent());
        }
      }
    } catch (final RuntimeException | Error failure) {
      try {
        removeFailedResourceCreation(path, announced);
      } catch (final RuntimeException | Error cleanupFailure) {
        failure.addSuppressed(cleanupFailure);
        throw failure;
      }
      // spec: TXN-705 clause 5 -- the creation is removed, so the outcome of its first commit is no
      // longer unknown: the resource does not exist. Report that, not an outcome to resolve.
      final CommitOutcomeUnknownException unknown = CommitOutcomeUnknownException.findIn(failure);
      if (unknown != null) {
        final SirixIOException removed =
            new SirixIOException("Could not create resource '" + reservedReplacements.getOrDefault(name, name)
                + "': its first commit could not be made durable. The resource was removed.", unknown.getCause());
        removed.addSuppressed(failure);
        throw removed;
      }
      throw failure;
    }
    if (!returnVal) {
      removeFailedResourceCreation(path, announced);
    }
    return returnVal;
  }

  /** @param announced whether the caller's policy was told that the resource is created */
  private void removeFailedResourceCreation(final Path path, final boolean announced) {
    // User-store admission can fail after the database session opens, before bootstrap owns it.
    final T shared = resourceStore.getOpenResourceSession(path);
    if (shared != null) {
      shared.close();
    }
    discardInMemoryResourceState(path);
    AbstractResourceSession.forgetCommitRecovery(path);
    if (Files.exists(path)) {
      removePersistentResourceDirectory(path);
    }
    if (announced) {
      ResourceAccessScope.removed(dbConfig.getDatabaseFile(), path.getFileName().toString());
    }
  }

  private boolean isReservedReplacement(final String name) {
    final String source = DerivedIndexMaintainer.isDerivedResourceName(name)
        ? name.substring(0, name.length() - DerivedIndexMaintainer.SUFFIX.length())
        : name;
    return reservedReplacements.containsKey(source);
  }

  /**
   * Refuse reserved resource names: derived-index names for a user store, retirement tombstones
   * (TXN-615, TXN-616), and replacement names not reserved by this database (TXN-405).
   */
  private void requireCreatableResourceName(final ResourceConfiguration resourceConfig, final boolean hasUserStore) {
    if (hasUserStore && DerivedIndexMaintainer.isDerivedResourceName(canonicalResourceName(resourceConfig.getName()))) {
      throw new SirixUsageException("Derived resource names are reserved");
    }
    if (InMemoryResources.isRetiredResourceName(canonicalResourceName(resourceConfig.getName()))) {
      throw new SirixUsageException("Resource names containing " + InMemoryResources.RETIRED_MARKER + " are reserved");
    }
    final String name = canonicalResourceName(resourceConfig.getName());
    if (ReplacementNames.isReplacementName(name) && !isReservedReplacement(name)) {
      throw new SirixUsageException("Resource names of a replacement are reserved: " + name);
    }
  }

  /** Refuse valid-time paths an XML resource cannot have (CONF-112); JSON paths are not checked. */
  private void requireValidTimePathsOfModel(final ResourceConfiguration resourceConfig) {
    final ValidTimeConfig validTimeConfig = resourceConfig.getValidTimeConfig();
    if (validTimeConfig != null && dbConfig.getDatabaseType() == DatabaseType.XML) {
      XmlValidTimePaths.of(validTimeConfig);
    }
  }

  /**
   * Create the resource directory and its folder structure.
   *
   * @return {@code false} as soon as any part cannot be created; the caller removes what was made
   */
  private boolean createResourceStructure(final ResourceConfiguration resourceConfig, final Path path) {
    try {
      Files.createDirectory(path);
    } catch (UnsupportedOperationException | IOException | SecurityException e) {
      return false;
    }
    for (final ResourceConfiguration.ResourcePaths resourcePath : ResourceConfiguration.ResourcePaths.values()) {
      final Path toCreate = path.resolve(resourcePath.getPath());
      try {
        if (resourcePath.isFolder()) {
          Files.createDirectory(toCreate);
          if (resourcePath == ResourceConfiguration.ResourcePaths.ENCRYPTION_KEY) {
            createAndStoreKeysetIfNeeded(resourceConfig, toCreate);
          }
        } else {
          Files.createFile(toCreate);
        }
      } catch (UnsupportedOperationException | IOException | SecurityException e) {
        return false;
      }
    }
    return true;
  }

  void createAndStoreKeysetIfNeeded(final ResourceConfiguration resConfig, final Path createdPath) {
    final Path encryptionKeyPath = createdPath.resolve("encryptionKey.json");
    if (resConfig.byteHandlePipeline.getComponents().contains(new Encryptor(createdPath.getParent()))) {
      try {
        Files.createFile(encryptionKeyPath);
        final KeysetHandle handle =
            KeysetHandle.generateNew(PredefinedStreamingAeadParameters.AES256_CTR_HMAC_SHA256_4KB);
        final String keysetJson = TinkJsonProtoKeysetFormat.serializeKeyset(handle, InsecureSecretKeyAccess.get());
        Files.writeString(encryptionKeyPath, keysetJson);
        // Without its keyset no page of the resource can be read again (TXN-616).
        DurableFiles.forceFile(encryptionKeyPath);
        DurableFiles.syncDirectory(createdPath);
      } catch (final GeneralSecurityException | IOException e) {
        throw new IllegalStateException(e);
      }
    }
  }

  private boolean bootstrapResource(final ResourceConfiguration resConfig,
      final @Nullable ResourceStore<? extends ResourceSession<? extends NodeReadOnlyTrx, ? extends NodeTrx>> userStore,
      final @Nullable ImportedCommit bootstrap) {
    final String resourceName = resConfig.getResource().getFileName().toString();
    try (final ResourceSession<? extends NodeReadOnlyTrx, ? extends NodeTrx> resourceTrxManager = userStore == null
        ? beginResourceSession(resourceName)
        : beginUserResourceSession(resourceName, userStore).session();
        final NodeTrx wtx = resourceTrxManager.beginNodeTrx(AfterCommitState.CLOSE)) {
      final var useCustomCommitTimestamps = resConfig.customCommitTimestamps();
      if (bootstrap != null) {
        ((InternalNodeTrx<?>) wtx).commitImported(bootstrap);
      } else if (useCustomCommitTimestamps) {
        wtx.commit(null, Instant.EPOCH);
      } else {
        wtx.commit();
      }
      return true;
    } catch (final SirixException e) {
      logger.error(e.getMessage(), e);
      return false;
    }
  }

  @Override
  public boolean isOpen() {
    return !isClosed;
  }

  @Override
  public Database<T> removeResource(final String name) {
    notifications.assertNotInCallback();
    final String canonicalName = canonicalResourceName(name);
    ResourceAccessScope.checkResourceRemoval(dbConfig.getDatabaseFile(), canonicalName);
    assertNotClosed();
    // Before the open-session check, whose sessions may be the backup's own, and before any wait.
    backupPins.requireNotPinned(canonicalName);
    assertNoOpenResourceSessions(
        dbConfig.getDatabaseFile().resolve(DatabaseConfiguration.DatabasePaths.DATA.getFile()).resolve(canonicalName));
    try (var gate = MutationGate.acquireResource(dbConfig.getDatabaseFile(), canonicalName);
        var retirement = notifications.retire()) {
      final boolean present = Files.exists(resourceDirectory(canonicalName));
      final Database<T> database = removeResourceInternal(canonicalName);
      if (present) {
        ResourceAccessScope.removed(dbConfig.getDatabaseFile(), canonicalName);
      }
      return database;
    }
  }

  /**
   * Admit the writer of {@code canonicalName} so that the bound policy decides on its removal. A
   * refused admission closes the session this opened, so a refusal leaves the resource exactly as
   * open as it was; an accepted one leaves the session, and the writer on it, for the removal below
   * to close.
   *
   * @param canonicalName the canonical name of the resource being removed
   * @throws RuntimeException if the policy refuses the removal; the removal is abandoned
   */
  private void admitRemovalWriter(final String canonicalName) {
    final OpenedSession<T> opened = beginResourceSession(canonicalName, null);
    try {
      // Beginning the writer is the admission the policy decides on, and nothing is written on it.
      // Closing this session rolls the writer back and frees the write permit, so the writer needs
      // no close of its own: the removal below closes the session it accepted, and the refusal
      // path closes the session it opened.
      opened.session().beginNodeTrx();
    } catch (final RuntimeException | Error refusal) {
      if (opened.newlyAcquired()) {
        opened.session().close();
      }
      throw refusal;
    }
  }

  private void assertNoOpenResourceSessions(final Path resourceFile) {
    if (resourceSessions.containsAnyEntry(resourceFile)) {
      throw new IllegalStateException("Open resource sessions found, must be closed first: " + resourceSessions);
    }
  }

  private synchronized Database<T> removeResourceInternal(final String name) {
    ResourceAccessScope.checkResourceRemoval(dbConfig.getDatabaseFile(), canonicalResourceName(name));
    assertAcceptingResources();
    final String canonicalName = canonicalResourceName(name);
    final Path resourceFile =
        dbConfig.getDatabaseFile().resolve(DatabaseConfiguration.DatabasePaths.DATA.getFile()).resolve(canonicalName);

    // A backup may have started while this drop waited for its gate. Listing and pinning share this
    // monitor, so none can pin the resource from here on.
    backupPins.requireNotPinned(canonicalName);
    // Check that no running resource sessions are opened.
    assertNoOpenResourceSessions(resourceFile);

    // TXN-311: a policy that decides on this removal decides here, on the resource's own writer.
    // This monitor keeps a session from being opened and the gate keeps a second removal out, so
    // the head the writer is based on is the head the lines below destroy. A refusal leaves the
    // resource as it is: the writer rolls back and nothing below has run.
    if (ResourceAccessScope.checksRemoval(dbConfig.getDatabaseFile(), canonicalName)
        && !hiddenInMemoryLeftovers.contains(canonicalName) && Files.exists(resourceFile)) {
      admitRemovalWriter(canonicalName);
    }

    if (derivedMaintainer != null) {
      derivedMaintainer.remove(resourceFile);
    }
    final T shared = resourceStore.getOpenResourceSession(resourceFile);
    if (shared != null) {
      shared.close();
    }

    if (hiddenInMemoryLeftovers.contains(canonicalName) || knownInMemoryResources.containsKey(resourceFile)
        || hasKnownInMemorySource(resourceFile)
        || (Files.isDirectory(resourceFile) && InMemoryResources.isInMemoryOwned(resourceFile))) {
      // TXN-615 clause 8: an IN_MEMORY resource's state and footprint go the retirement way.
      retireInMemoryResource(resourceFile, canonicalName);
      return this;
    }

    // spec: TXN-616 -- the companion goes first. What ends in between leaves the resource, which makes
    // its companion anew; a companion without its resource would hold the name for ever.
    final Path companion = derivedCompanion(resourceFile);
    if (!DerivedIndexMaintainer.isDerivedResourceName(canonicalName) && Files.exists(companion)) {
      removeResourceInternal(companion.getFileName().toString());
    }

    if (Files.exists(resourceFile) && (DerivedIndexMaintainer.isDerivedResourceName(canonicalName)
        || ResourceConfiguration.ResourcePaths.compareStructure(resourceFile) == 0)) {
      // If file is existing and folder is a Sirix-dataplace, delete it.
      // CRITICAL FIX: Clear BufferManager caches for this resource BEFORE deletion
      // This prevents cache pollution when resource is removed and recreated with same IDs
      try {
        final var resourceConfig = ResourceConfiguration.deserialize(resourceFile);
        long databaseId = dbConfig.getDatabaseId();
        long resourceId = resourceConfig.getCacheIdentity();

        if (bufferManager != null) {
          bufferManager.clearCachesForResource(databaseId, resourceId);
        }
        AbstractResourceSession.invalidateRevisionInfoCache(databaseId, resourceId);
      } catch (Exception e) {
        // If deserialization fails, resource config might be corrupt - continue with deletion
        logger.warn("Could not deserialize resource config for cache clearing: {}", e.getMessage());
      }

      // The resource's files are deleted below — a recreated resource at this path must get its
      // fresh superblock validated again.
      SuperblockValidator.invalidateUnder(resourceFile);

      // Projection decode cache is keyed by resource path — a recreated
      // resource must never be served the removed store's decoded columns.
      ProjectionIndexCatalog.invalidateUnder(resourceFile.toAbsolutePath().toString());

      removePersistentResourceDirectory(resourceFile);
      AbstractResourceSession.forgetCommitRecovery(resourceFile);

      forgetResource(resourceFile, canonicalName);
    } else if (Files.notExists(resourceFile)) {
      DurableFiles.syncDirectory(resourceFile.getParent());
      AbstractResourceSession.forgetCommitRecovery(resourceFile);
      DurabilityFence.discardUnder(resourceFile);
      forgetResource(resourceFile, canonicalName);
    }
    return this;
  }

  /**
   * Remove a persistent resource directory so that a crash can never bring it back (TXN-616): rename
   * it to a reserved tombstone name and make that rename durable, then delete the tombstone. A crash
   * before the rename leaves the intact resource; after it, a tombstone that no listing shows and
   * that the next open deletes. A failed deletion still reports the failure, but leaves only such a
   * tombstone.
   */
  private void removePersistentResourceDirectory(final Path resourceFile) {
    final Path tombstone = resourceFile.resolveSibling(InMemoryResources.RETIRED_MARKER + UUID.randomUUID());
    moveDirectory(resourceFile, tombstone);
    DurabilityFence.discardUnder(tombstone);
    SirixFiles.recursiveRemove(tombstone);
  }

  // -----------------------------------------------------------------------------------------------
  // Atomic resource replacement (TXN-405)
  // -----------------------------------------------------------------------------------------------

  @Override
  public ResourceReplacement beginResourceReplacement(final String resourceName) {
    assertAcceptingResources();
    final String target = canonicalResourceName(requireNonNull(resourceName, "resourceName"));
    if (DerivedIndexMaintainer.isDerivedResourceName(target) || ReplacementNames.isReplacementName(target)
        || InMemoryResources.isRetiredResourceName(target)) {
      throw new SirixUsageException("Internal resources cannot be replaced", target);
    }
    // A replacement writes the target: a request-scoped policy answers for it before anything is
    // staged.
    ResourceAccessScope.checkResourceReplacement(dbConfig.getDatabaseFile(), target);
    if (backupPins.isPinned(target)) {
      throw new SirixUsageException(BackupPinRegistry.refusal(target), target); // without waiting for the hold
    }
    // The hold spans staging, writing and the publish, so a concurrent store, replacement or
    // removal of the same name waits rather than racing the swap.
    final MutationGate.Handle gate = MutationGate.acquireResource(dbConfig.getDatabaseFile(), target);
    boolean handedOver = false;
    try {
      if (!existsResource(target)) {
        throw new SirixUsageException("Resource could not be replaced (since it does not exist?)", target);
      }
      final Path targetPath = resourceDirectory(target);
      if (knownInMemoryResources.containsKey(targetPath) || InMemoryResources.isInMemoryOwned(targetPath)) {
        // An IN_MEMORY resource's committed state lives in this process keyed by its path, so it
        // does not move with the directory and there is nothing to publish atomically (TXN-615).
        throw new SirixUsageException("An in-memory resource cannot be replaced", target);
      }
      requireReplaceable(targetPath, target);
      final String staged = ReplacementNames.stagedName(target);
      reservedReplacements.put(staged, target);
      handedOver = true;
      return new StagedReplacement(target, staged, gate);
    } finally {
      if (!handedOver) {
        gate.close();
      }
    }
  }

  /** One staged replacement: it owns the target's hold and the staging resource until it is done. */
  private final class StagedReplacement implements ResourceReplacement {
    private final String target;
    private final String staged;
    private final MutationGate.Handle gate;
    private boolean published;
    private boolean closed;

    private StagedReplacement(final String target, final String staged, final MutationGate.Handle gate) {
      this.target = target;
      this.staged = staged;
      this.gate = gate;
    }

    @Override
    public String stagedResourceName() {
      return staged;
    }

    @Override
    public String targetResourceName() {
      return target;
    }

    @Override
    public void publish() {
      publishStaged(false, 0L, 0);
    }

    @Override
    public void publish(final long expectedIncarnationId, final int expectedHeadRevision) {
      publishStaged(true, expectedIncarnationId, expectedHeadRevision);
    }

    private void publishStaged(final boolean conditional, final long expectedIncarnationId,
        final int expectedHeadRevision) {
      if (closed || published) {
        throw new SirixUsageException("The replacement of this resource is already finished", target);
      }
      publishResourceReplacement(target, staged, conditional, expectedIncarnationId, expectedHeadRevision);
      published = true;
    }

    @Override
    public void close() {
      if (closed) {
        return;
      }
      closed = true;
      try {
        if (!published && replacementFailure.get() == null) {
          discardStagedResource(staged);
        }
      } finally {
        reservedReplacements.remove(staged);
        gate.close();
      }
    }
  }

  /**
   * Begin to add resources that appear together (TXN-407).
   *
   * @param creator creates a resource as {@link #createResource(ResourceConfiguration)} does, for the
   *        user of the caller's handle
   */
  ResourceCreation beginResourceCreation(final Predicate<ResourceConfiguration> creator) {
    assertAcceptingResources();
    return new StagedCreation(creator);
  }

  @Override
  public ResourceCreation beginResourceCreation() {
    return beginResourceCreation(this::createResource);
  }

  /** The resources of one store: it owns the holds of their names until it is closed. */
  private final class StagedCreation implements ResourceCreation {
    private final Predicate<ResourceConfiguration> creator;
    private final List<Creation> creations = new ArrayList<>(1);
    private final List<MutationGate.Handle> gates = new ArrayList<>(1);
    private boolean published;
    private boolean closed;

    private StagedCreation(final Predicate<ResourceConfiguration> creator) {
      this.creator = creator;
    }

    @Override
    public @Nullable String stage(final String resourceName, final Function<String, ResourceConfiguration> settings) {
      final String target = admit(resourceName);
      return create(target, settings, MutationGate.acquireResource(dbConfig.getDatabaseFile(), target));
    }

    @Override
    public @Nullable String stageIfFree(final String resourceName,
        final Function<String, ResourceConfiguration> settings) {
      final String target = admit(resourceName);
      final MutationGate.Handle gate = MutationGate.tryAcquireResource(dbConfig.getDatabaseFile(), target);
      return gate == null
          ? null
          : create(target, settings, gate);
    }

    /** Ask for the name the resource will have: the internal one says nothing to the caller. */
    private String admit(final String resourceName) {
      requireUnfinished();
      final String target = canonicalResourceName(requireNonNull(resourceName, "resourceName"));
      if (DerivedIndexMaintainer.isDerivedResourceName(target) || ReplacementNames.isReplacementName(target)
          || InMemoryResources.isRetiredResourceName(target)) {
        throw new SirixUsageException("The resource name is reserved", target);
      }
      ResourceAccessScope.checkResource(dbConfig.getDatabaseFile(), target, true);
      return target;
    }

    private @Nullable String create(final String target, final Function<String, ResourceConfiguration> settings,
        final MutationGate.Handle gate) {
      String internal = ReplacementNames.creationName(target);
      boolean created = false;
      try {
        if (isTaken(target)) {
          return null;
        }
        ResourceConfiguration configuration = settings.apply(internal);
        if (configuration.getStorageType() == StorageType.IN_MEMORY) {
          internal = target;
          configuration = settings.apply(target);
        } else {
          reservedReplacements.put(internal, target);
        }
        if (!creator.test(configuration)) {
          throw new SirixIOException("Could not create resource '" + target + "'");
        }
        creations.add(new Creation(internal, target));
        gates.add(gate);
        created = true;
        return internal;
      } finally {
        if (!created) {
          reservedReplacements.remove(internal);
          gate.close();
        }
      }
    }

    private boolean isTaken(final String target) {
      for (final Creation creation : creations) {
        if (creation.target().equals(target)) {
          return true;
        }
      }
      return existsResource(target);
    }

    @Override
    public List<String> publish() {
      requireUnfinished();
      final List<Creation> moved = new ArrayList<>(creations.size());
      final List<String> names = new ArrayList<>(creations.size());
      for (final Creation creation : creations) {
        names.add(creation.target());
        if (!creation.internal().equals(creation.target())) {
          moved.add(creation);
        }
      }
      if (!moved.isEmpty()) {
        publishCreation(moved);
      }
      published = true;
      return names;
    }

    private void requireUnfinished() {
      if (closed || published) {
        throw new SirixUsageException("The creation of these resources is already finished");
      }
    }

    @Override
    public void close() {
      if (closed) {
        return;
      }
      closed = true;
      RuntimeException failure = null;
      for (int i = creations.size() - 1; i >= 0; i--) {
        final String internal = creations.get(i).internal();
        try (var gate = gates.get(i)) {
          // A database that must be opened again decides then what becomes of them.
          if (!published && replacementFailure.get() == null) {
            discardStagedResource(internal);
          }
        } catch (final RuntimeException discard) {
          if (failure == null) {
            failure = discard;
          } else {
            failure.addSuppressed(discard);
          }
        } finally {
          reservedReplacements.remove(internal);
        }
      }
      if (failure != null) {
        throw failure;
      }
    }
  }

  /**
   * Give the resources of a store their names, all or none (TXN-407). One rename is a decision by
   * itself; for more, the record in the first resource is the decision, and that resource is renamed
   * last.
   */
  private void publishCreation(final List<Creation> creations) {
    try (var retirement = notifications.retire()) {
      synchronized (this) {
        assertAcceptingResources();
        boolean recorded = creations.size() > 1;
        for (final Creation creation : creations) {
          final Path resource = resourceDirectory(creation.internal());
          final Path companion = derivedCompanion(resource);
          closeResourceFamily(resource);
          requirePublishableResource(resource);
          if (Files.exists(companion)) {
            requirePublishableResource(companion);
            recorded = true;
          }
          if (Files.exists(resourceDirectory(creation.target()))) {
            throw new SirixUsageException("The name of the new resource is taken", creation.target());
          }
        }
        final Creation first = creations.getFirst();
        try {
          if (recorded) {
            ReplacementNames.writeCreationRecord(resourceDirectory(first.internal()), creations);
          }
          completeCreation(creations);
        } catch (final RuntimeException failure) {
          withdrawCreation(creations, failure);
          throw failure;
        }
        if (recorded) {
          forgetCreationRecord(resourceDirectory(first.target()));
        }
        for (final Creation creation : creations) {
          ResourceAccessScope.published(dbConfig.getDatabaseFile(), creation.internal(),
              resourceDirectory(creation.target()));
        }
      }
    }
  }

  /** Carry out what is left of the renames, the first resource last: it holds the record. */
  private void completeCreation(final List<Creation> creations) {
    for (int i = creations.size() - 1; i >= 0; i--) {
      final Creation creation = creations.get(i);
      final Path internal = resourceDirectory(creation.internal());
      final Path companion = derivedCompanion(internal);
      if (Files.exists(internal)) {
        moveResource(creation.internal(), creation.target());
      } else if (Files.exists(companion)) {
        // A withdrawal was interrupted between the two: it moves the companion first.
        moveDirectory(companion, derivedCompanion(resourceDirectory(creation.target())));
      }
    }
  }

  /** Nothing of the store is visible afterwards; otherwise the next open carries it out. */
  private void withdrawCreation(final List<Creation> creations, final RuntimeException failure) {
    if (replacementFailure.get() != null) {
      return;
    }
    try {
      for (final Creation creation : creations) {
        if (!Files.exists(resourceDirectory(creation.internal()))) {
          moveResource(creation.target(), creation.internal());
        }
      }
      ReplacementNames.removeCreationRecord(resourceDirectory(creations.getFirst().internal()));
    } catch (final RuntimeException restorationFailure) {
      failure.addSuppressed(restorationFailure);
      replacementFailure.set(failure);
    }
  }

  /** The resources are published. A record that stays names no internal resource any more. */
  private void forgetCreationRecord(final Path resource) {
    try {
      ReplacementNames.removeCreationRecord(resource);
    } catch (final SirixIOException e) {
      logger.warn("The record of a finished store stays and has no effect: {}", e.getMessage());
    }
  }

  /**
   * Publish the staged content over its target: record the decision, move the replaced resource
   * aside, move the staged one into its place and remove what the replacement superseded. A failure
   * before the record leaves the replaced resource in place. A live relocation failure attempts
   * restoration before releasing the monitor; a crash leaves a recorded decision for the next open to
   * resolve (TXN-405).
   *
   * <p>
   * A {@code conditional} publish compares the target's own durable state against the expectation
   * first, inside this monitor and before the first step of the publish, so the comparison and the
   * publish it guards cannot be separated by a commit (REST-217).
   * </p>
   */
  private void publishResourceReplacement(final String target, final String staged, final boolean conditional,
      final long expectedIncarnationId, final int expectedHeadRevision) {
    try (var retirement = notifications.retire()) {
      synchronized (this) {
        assertAcceptingResources();
        final Path stagedPath = resourceDirectory(staged);
        if (!Files.exists(stagedPath) || ResourceConfiguration.ResourcePaths.compareStructure(stagedPath) != 0) {
          throw new SirixUsageException("No content was staged for the replacement of", target);
        }
        requireReplaceable(resourceDirectory(target), target);
        if (conditional) {
          requireUnchangedTarget(target, expectedIncarnationId, expectedHeadRevision);
        }
        closeResourceFamily(stagedPath);
        requirePersistentStaging(stagedPath);
        requirePublishableResource(stagedPath);
        if (Files.exists(derivedCompanion(stagedPath))) {
          requirePublishableResource(derivedCompanion(stagedPath));
        }
        closeResourceFamily(resourceDirectory(target));
        ReplacementNames.writePublishMarker(resourceDirectory(target), target);
        ReplacementNames.writePublishMarker(stagedPath, target);
        completeResourceReplacement(staged, target);
      }
    }
  }

  /**
   * Refuse a conditional publish whose target moved on since the precondition was decided (REST-217).
   * Both values are read from the target's own durable state — the incarnation id from its settings,
   * the most recent revision from its uber-page beacon, or from the fence while its last commit or
   * truncation is uncertain (TXN-705 clause 3) — which is what a session would report. The caller
   * holds the monitor, so nothing can commit between the comparison and the publish; once per
   * conditional publish, never per node.
   */
  private void requireUnchangedTarget(final String target, final long expectedIncarnationId,
      final int expectedHeadRevision) {
    final ResourceConfiguration config = ResourceConfiguration.deserialize(resourceDirectory(target));
    final long incarnationId = config.getIncarnationId();
    final int headRevision;
    try (final UberPage beaconRoot = InterruptedFirstCommitRecovery.probeUberPage(config);
        final UberPage publishedRoot = DurabilityFence.openingRoot(config.resourcePath, beaconRoot)) {
      headRevision = publishedRoot.getRevisionNumber();
    }
    if (incarnationId == expectedIncarnationId && headRevision == expectedHeadRevision) {
      return;
    }
    throw new SirixPreconditionFailedException(
        WritePrecondition.resourceUnchanged(expectedIncarnationId, expectedHeadRevision),
        incarnationId == expectedIncarnationId
            ? SirixPreconditionFailedException.Failure.TARGET_CHANGED
            : SirixPreconditionFailedException.Failure.INCARNATION_MISMATCH,
        incarnationId, headRevision);
  }

  /**
   * Carry a recorded publish through, from any point in its sequence: this runs both for a live
   * publish and for one the recovery scan finds recorded on disk.
   */
  private void completeResourceReplacement(final String staged, final String target) {
    final Path stagedPath = resourceDirectory(staged);
    final Path targetPath = resourceDirectory(target);
    reconcileReplacementCompanions(stagedPath, target);
    final String superseded = Files.exists(targetPath)
        ? ReplacementNames.supersededName(target)
        : null;
    try {
      if (superseded != null) {
        if (ReplacementNames.readPublishMarker(targetPath) == null) {
          ReplacementNames.writePublishMarker(targetPath, target);
        }
        moveResource(target, superseded);
      }
      moveResource(staged, target);
    } catch (final RuntimeException failure) {
      if (replacementFailure.get() == null) {
        try {
          if (superseded != null && Files.exists(resourceDirectory(superseded))) {
            moveResource(superseded, target);
          }
          if (Files.exists(targetPath)) {
            ReplacementNames.removePublishMarker(stagedPath);
            ReplacementNames.removePublishMarker(targetPath);
          }
        } catch (final RuntimeException restorationFailure) {
          failure.addSuppressed(restorationFailure);
          replacementFailure.set(failure);
        }
      }
      throw failure;
    }
    ReplacementNames.removePublishMarker(targetPath);
    removeSupersededResources(target);
    reservedReplacements.remove(staged);
  }

  private void reconcileReplacementCompanions(final Path staged, final String target) {
    reconcileResourceCompanion(staged);
    final Path targetPath = resourceDirectory(target);
    if (Files.exists(targetPath)) {
      reconcileResourceCompanion(targetPath);
      return;
    }
    final Path companion = derivedCompanion(targetPath);
    if (!Files.exists(companion)) {
      return;
    }
    final UUID identity = ResourceConfiguration.deserialize(companion).resourceUuid;
    for (final Path resource : resourceDirectoryEntries()) {
      final String name = resource.getFileName().toString();
      if (ReplacementNames.isSupersededName(name) && !DerivedIndexMaintainer.isDerivedResourceName(name)) {
        final var record = ReplacementNames.readPublishRecord(resource);
        if (record != null && target.equals(record.target()) && identity.equals(record.companion())) {
          reconcileResourceCompanion(resource);
          return;
        }
      }
    }
    throw new SirixIOException("Replacement companion has no recorded owner: " + companion);
  }

  private void reconcileResourceCompanion(final Path source) {
    final var record = ReplacementNames.readPublishRecord(source);
    if (record == null) {
      return;
    }
    final Path companion = derivedCompanion(source);
    if (Files.exists(companion)) {
      if (ResourceConfiguration.deserialize(companion).resourceUuid.equals(record.companion())) {
        return;
      }
      throw new SirixIOException("Replacement companion has another owner: " + companion);
    }
    if (record.companion() == null) {
      return;
    }
    for (final Path candidate : resourceDirectoryEntries()) {
      if (DerivedIndexMaintainer.isDerivedResourceName(candidate.getFileName().toString())
          && record.companion().equals(ResourceConfiguration.deserialize(candidate).resourceUuid)) {
        forgetResourcePath(candidate, candidate.getFileName().toString());
        moveDirectory(candidate, companion);
        return;
      }
    }
    throw new SirixIOException("Missing replacement companion for " + source);
  }

  private void requirePublishableResource(final Path resource) {
    final DurabilityFence fence =
        DurabilityFence.of(resource.resolve(ResourceConfiguration.ResourcePaths.DATA.getPath()));
    final CommitOutcomeUnknownException unknown = fence.unknownOutcome(true);
    if (unknown != null) {
      throw unknown;
    }
    fence.requireSettledHistory();
  }

  private void requirePersistentStaging(final Path stagedPath) {
    if (ResourceConfiguration.deserialize(stagedPath).storageType == StorageType.IN_MEMORY
        || knownInMemoryResources.containsKey(stagedPath) || InMemoryResources.isInMemoryOwned(stagedPath)) {
      throw new SirixUsageException("An in-memory resource cannot be published", stagedPath.toString());
    }
  }

  /** Discard an unpublished staging resource and its derived state. Nobody has seen it. */
  private void discardStagedResource(final String staged) {
    ResourceAccessScope.removed(dbConfig.getDatabaseFile(), staged);
    try (var retirement = notifications.retire()) {
      synchronized (this) {
        final Path stagedPath = resourceDirectory(staged);
        if (Files.notExists(stagedPath)) {
          return;
        }
        closeResourceFamily(stagedPath);
        if (knownInMemoryResources.containsKey(stagedPath) || InMemoryResources.isInMemoryOwned(stagedPath)) {
          retireInMemoryResource(stagedPath, staged);
        } else {
          removeResourceDirectory(stagedPath);
        }
      }
    }
  }

  /**
   * Rename one resource, with the derived resource paired with it, dropping the state this process
   * caches under the old path first: a directory rename moves content that path-keyed caches, buffers
   * and locks would otherwise still answer for.
   */
  private void moveResource(final String from, final String to) {
    final Path fromPath = resourceDirectory(from);
    final Path toPath = resourceDirectory(to);
    final Path fromDerived = derivedCompanion(fromPath);
    final Path toDerived = derivedCompanion(toPath);
    final long id = ResourceConfiguration.deserialize(fromPath).getID();
    final boolean hasDerived = Files.exists(fromDerived);
    try {
      forgetResourcePath(fromPath, from);
      if (hasDerived) {
        forgetResourcePath(fromDerived, fromDerived.getFileName().toString());
        forgetResourcePath(toDerived, toDerived.getFileName().toString());
        moveDirectory(fromDerived, toDerived);
      }
      forgetResourcePath(toPath, to);
      moveDirectory(fromPath, toPath);
      biMapForcePut(id, to);
    } catch (final RuntimeException failure) {
      try {
        if (Files.notExists(fromPath) && Files.exists(toPath)) {
          moveDirectory(toPath, fromPath);
        }
        if (hasDerived && Files.notExists(fromDerived) && Files.exists(toDerived)) {
          moveDirectory(toDerived, fromDerived);
        }
        biMapForcePut(id, from);
      } catch (final RuntimeException restorationFailure) {
        failure.addSuppressed(restorationFailure);
        replacementFailure.set(failure);
      }
      throw failure;
    }
  }

  /**
   * Rename one resource directory to an absent sibling name, durable on return (TXN-616): after a
   * crash the old name holds the complete resource or the new name does, never both and never half of
   * either, which is what makes the publish of a replacement recoverable from disk alone.
   */
  private void moveDirectory(final Path from, final Path to) {
    try {
      try {
        DurableFiles.rename(from, to);
      } finally {
        if (Files.notExists(from) && Files.exists(to)) {
          DurabilityFence.moveUnder(from, to);
        }
      }
    } catch (final IOException e) {
      throw new SirixIOException("Could not move resource " + from + " to " + to, e);
    }
  }

  /** Drop every cached state and registration keyed by one resource path. */
  private void forgetResourcePath(final Path resourceFile, final String canonicalName) {
    if (Files.exists(resourceFile)) {
      discardResourceState(resourceFile);
    }
    AbstractResourceSession.forgetCommitRecovery(resourceFile);
    forgetResource(resourceFile, canonicalName);
  }

  /** Retire a source and its companion before recording publication or discarding staging. */
  private void closeResourceFamily(final Path resourceFile) {
    if (derivedMaintainer != null) {
      derivedMaintainer.remove(resourceFile);
    }
    closeResourceSessions(resourceFile);
    closeResourceSessions(derivedCompanion(resourceFile));
  }

  private void closeResourceSessions(final Path resourceFile) {
    final Set<ResourceSession<?, ?>> users = resourceSessions.asMap().get(resourceFile);
    if (users != null) {
      for (final ResourceSession<?, ?> session : new ArrayList<>(users)) {
        session.close();
      }
    }
    final T shared = resourceStore.getOpenResourceSession(resourceFile);
    if (shared != null) {
      shared.close();
    }
  }

  /** Remove every resource a published replacement of {@code target} superseded. */
  private void removeSupersededResources(final String target) {
    for (final Path resource : resourceDirectoryEntries()) {
      final String name = resource.getFileName().toString();
      if (ReplacementNames.isSupersededName(name) && !DerivedIndexMaintainer.isDerivedResourceName(name)
          && !Files.notExists(resource) && target.equals(ReplacementNames.readPublishMarker(resource))) {
        removeResourceDirectory(resource);
      }
    }
  }

  private void removeResourceDirectory(final Path resourceFile) {
    final String name = resourceFile.getFileName().toString();
    final Path derived = derivedCompanion(resourceFile);
    if (!DerivedIndexMaintainer.isDerivedResourceName(name) && Files.exists(derived)) {
      removeResourceDirectory(derived);
    }
    forgetResourcePath(resourceFile, name);
    // The same durable removal ordinary resource removal uses (TXN-616): a crash in the middle
    // leaves a tombstone no listing shows and the next open deletes, never a half-removed resource
    // that recovery could mistake for the only surviving copy of a replaced one.
    removePersistentResourceDirectory(resourceFile);
  }

  /**
   * Publish the stores whose publication was recorded and interrupted (TXN-407). The resource with
   * the record is renamed last, so while something is left to do it has its internal name: no other
   * resource has to be looked at. A record that stayed in a published resource decides nothing any
   * more.
   */
  private void completeRecordedCreations(final List<Path> resources) {
    for (final Path resource : resources) {
      if (ReplacementNames.isCreationName(resource.getFileName().toString())) {
        final List<Creation> creations = ReplacementNames.readCreationRecord(resource);
        if (!creations.isEmpty()) {
          completeCreation(creations);
          ReplacementNames.removeCreationRecord(resourceDirectory(creations.getFirst().target()));
        }
      }
    }
  }

  /**
   * Resolve what an interrupted publish left on disk, once per database open (TXN-405): a staged
   * resource whose publish was recorded is published, one without a record is discarded, and a
   * superseded resource is removed when its target is back or restored when it is the only copy. The
   * resources of an interrupted store are published if that was recorded, and discarded otherwise
   * (TXN-407).
   */
  synchronized void recoverInterruptedReplacements() {
    final List<Path> entries = resourceDirectoryEntries();
    completeRecordedCreations(entries);
    for (final Path resource : entries) {
      final String name = resource.getFileName().toString();
      if (ReplacementNames.isCreationName(name)) {
        // What was recorded has its own name by now.
        if (Files.exists(resource, LinkOption.NOFOLLOW_LINKS)) {
          removeResourceDirectory(resource);
        }
        continue;
      }
      if (!ReplacementNames.isStagedName(name) || DerivedIndexMaintainer.isDerivedResourceName(name)) {
        continue;
      }
      final String recordedTarget = ReplacementNames.readPublishMarker(resource);
      if (recordedTarget == null) {
        // Nothing was decided: the content was never published, so it never existed.
        removeResourceDirectory(resource);
      } else {
        completeResourceReplacement(name, recordedTarget);
      }
    }
    for (final Path resource : resourceDirectoryEntries()) {
      final String name = resource.getFileName().toString();
      if (!ReplacementNames.isSupersededName(name) || DerivedIndexMaintainer.isDerivedResourceName(name)) {
        continue;
      }
      final String target = ReplacementNames.readPublishMarker(resource);
      if (target == null) {
        throw new SirixIOException("Missing replacement target record in " + resource);
      }
      if (Files.exists(resourceDirectory(target))) {
        // The publish got through: what it moved aside is the history it replaced.
        removeResourceDirectory(resource);
      } else {
        // The replaced resource was moved aside and no replacement was published: it comes back.
        reconcileResourceCompanion(resource);
        moveResource(name, target);
      }
    }
    for (final Path resource : resourceDirectoryEntries()) {
      final String name = resource.getFileName().toString();
      if (!ReplacementNames.isReplacementName(name)
          && Files.exists(resource.resolve(ReplacementNames.PUBLISH_MARKER_FILE))) {
        ReplacementNames.removePublishMarker(resource);
      }
    }
  }

  private Path dataDirectory() {
    return dbConfig.getDatabaseFile().resolve(DatabaseConfiguration.DatabasePaths.DATA.getFile());
  }

  private Path resourceDirectory(final String canonicalName) {
    return dataDirectory().resolve(canonicalName);
  }

  private Path derivedCompanion(final Path resourceFile) {
    return resourceFile.resolveSibling(resourceFile.getFileName() + DerivedIndexMaintainer.SUFFIX);
  }

  private List<Path> resourceDirectoryEntries() {
    final Path data = dataDirectory();
    try (final Stream<Path> entries = Files.list(data)) {
      return entries.toList();
    } catch (final IOException e) {
      throw new SirixIOException("Could not list the resources of " + dbConfig.getDatabaseFile(), e);
    }
  }

  private void requireReplaceable(final Path resourceFile, final String name) {
    // A replacement drops the resource it supersedes (TXN-614).
    if (backupPins.isPinned(name)) {
      throw new SirixUsageException(BackupPinRegistry.refusal(name), name);
    }
    if (resourceSessions.containsAnyEntry(resourceFile)) {
      throw new SirixUsageException(
          "Resource '" + name + "' is held by open resource sessions, which must be closed first", name);
    }
  }

  /** Drop what this process caches for a resource's content, before its files go. */
  private void discardResourceState(final Path resourceFile) {
    // CRITICAL FIX: Clear BufferManager caches for this resource BEFORE deletion
    // This prevents cache pollution when resource is removed and recreated with same IDs
    try {
      final ResourceConfiguration known = knownInMemoryResources.get(resourceFile);
      final ResourceConfiguration resourceConfig = known != null
          ? known
          : ResourceConfiguration.deserialize(resourceFile);
      long databaseId = dbConfig.getDatabaseId();
      long resourceId = resourceConfig.getCacheIdentity();

      if (bufferManager != null) {
        bufferManager.clearCachesForResource(databaseId, resourceId);
      }
      AbstractResourceSession.invalidateRevisionInfoCache(databaseId, resourceId);
    } catch (Exception e) {
      // If deserialization fails, resource config might be corrupt - continue with deletion
      logger.warn("Could not deserialize resource config for cache clearing: {}", e.getMessage());
    }

    // The resource's files are deleted below — a recreated resource at this path must get its
    // fresh superblock validated again.
    SuperblockValidator.invalidateUnder(resourceFile);

    // Projection decode cache is keyed by resource path — a recreated
    // resource must never be served the removed store's decoded columns.
    ProjectionIndexCatalog.invalidateUnder(resourceFile.toAbsolutePath().toString());
  }

  /** Drop process-wide resource caches and registrations. */
  private void forgetResource(final Path resourceFile, final String canonicalName) {
    this.writeLocks.removeWriteLock(resourceFile);

    // Construct the path used as key in the cache repositories
    // This matches the key StorageType uses for both repositories
    final var cacheKey =
        resourceFile.resolve(ResourceConfiguration.ResourcePaths.DATA.getPath()).resolve(IOStorage.FILENAME);

    final var cache = StorageType.CACHE_REPOSITORY.remove(cacheKey);
    if (cache != null) {
      cache.synchronous().invalidateAll();
    }

    // Clear the optimized revision index for this resource
    StorageType.REVISION_INDEX_REPOSITORY.remove(cacheKey);

    // Drop the name<->ID bimap entry — it used to survive removal, so getResourceID(name)
    // kept answering with the dead resource's ID.
    biMapInverseRemove(canonicalName);
  }

  /**
   * Discard the committed state and on-disk footprint of one resource proven to be IN_MEMORY
   * (TXN-615). The state is dropped even when the directory cannot be removed; such a directory stays
   * hidden from this instance. Retirement renames it to {@code $retired-<uuid>}, independently of the
   * original name length.
   *
   * @return the original directory if it could not be renamed, or {@code null} once its public name
   *         is absent; any retained tombstone is tracked in {@code pendingCleanup}
   */
  private @Nullable Path retireInMemoryResource(final Path resourceFile, final String name) {
    rememberCleanup(resourceFile);
    if (!DerivedIndexMaintainer.isDerivedResourceName(name)) {
      final String derivedName = name + DerivedIndexMaintainer.SUFFIX;
      final Path derived = resourceFile.resolveSibling(derivedName);
      if (!resourceDoesNotExist(derived)) {
        removeResourceInternal(derivedName);
        if (!resourceDoesNotExist(derived)) {
          discardInMemoryResourceState(resourceFile);
          hiddenInMemoryLeftovers.add(name);
          return resourceFile;
        }
      }
    }
    discardInMemoryResourceState(resourceFile);
    // Rename first: either the whole directory leaves the name at once, or nothing changed and the
    // settings that prove it in-memory state are still there for the next attempt. A plain
    // recursive delete could empty the directory and then fail to remove it, leaving an unprovable
    // leftover that TXN-615 clause 6 would have to treat as persistent.
    final Path remaining = retireDirectory(resourceFile);
    if (remaining == null) {
      hiddenInMemoryLeftovers.remove(name);
    } else {
      hiddenInMemoryLeftovers.add(name);
    }
    return remaining;
  }

  /** Confirm absence even when an overlong derived name makes an attribute lookup inconclusive. */
  private static boolean resourceDoesNotExist(final Path resourceFile) {
    if (Files.notExists(resourceFile)) {
      return true;
    }
    try (final Stream<Path> siblings = Files.list(resourceFile.getParent())) {
      return siblings.noneMatch(resourceFile::equals);
    } catch (final IOException | UncheckedIOException | SecurityException failure) {
      // An inaccessible parent supplies no proof of absence: retain the source for a retry.
      return false;
    }
  }

  private @Nullable Path retireDirectory(final Path resourceFile) {
    if (Files.notExists(resourceFile)) {
      pendingCleanup.remove(resourceFile);
      return null;
    }
    final Path tombstone = resourceFile.resolveSibling(InMemoryResources.RETIRED_MARKER + UUID.randomUUID());
    try {
      Files.move(resourceFile, tombstone, StandardCopyOption.ATOMIC_MOVE);
    } catch (final IOException | UnsupportedOperationException | SecurityException renameFailure) {
      logger.warn("Could not remove the leftovers of in-memory resource {}", resourceFile, renameFailure);
      return resourceFile;
    }
    pendingCleanup.remove(resourceFile);
    removeTombstones(List.of(tombstone));
    // Only the original name can block recreation or retain a derived resource's source proof.
    // removeTombstones retains failed cleanup in pendingCleanup for close and reopen to report.
    return null;
  }

  private void discardInMemoryResourceState(final Path resourceFile) {
    try {
      discardResourceState(resourceFile);
    } finally {
      RAMStorage.discardUnder(resourceFile);
      forgetResource(resourceFile, resourceFile.getFileName().toString());
      knownInMemoryResources.remove(resourceFile);
    }
  }

  private void rememberCleanup(final Path path) {
    if (pendingCleanup.containsKey(path)) {
      return;
    }
    final String name = path.getFileName().toString();
    if (InMemoryResources.isRetiredResourceName(name)) {
      pendingCleanup.put(path, new CleanupProof(null, null));
      return;
    }
    final Path source = DerivedIndexMaintainer.isDerivedResourceName(name)
        ? path.resolveSibling(name.substring(0, name.length() - DerivedIndexMaintainer.SUFFIX.length()))
        : path;
    final ResourceConfiguration known = knownInMemoryResources.get(source);
    final ResourceConfiguration config = known != null
        ? known
        : ResourceConfiguration.deserialize(source);
    pendingCleanup.put(path, new CleanupProof(source, config.resourceUuid));
  }

  synchronized boolean hasPendingCleanup() {
    return !pendingCleanup.isEmpty();
  }

  synchronized void retryPendingCleanup(final boolean retireOriginals) {
    pendingCleanup.keySet().removeIf(Files::notExists);
    final List<Path> paths = List.copyOf(pendingCleanup.keySet());
    final List<Path> tombstones = new ArrayList<>();
    for (final var entry : pendingCleanup.entrySet()) {
      if (entry.getValue().source() == null) {
        tombstones.add(entry.getKey());
      }
    }
    removeTombstones(tombstones);
    for (int pass = 0; pass < 2; pass++) {
      for (final Path path : paths) {
        final CleanupProof proof = pendingCleanup.get(path);
        if (proof == null) {
          continue;
        }
        final String name = path.getFileName().toString();
        if (proof.source() == null) {
          continue;
        }
        if (DerivedIndexMaintainer.isDerivedResourceName(name) != (pass == 0)) {
          continue;
        }
        if (Files.notExists(path)) {
          pendingCleanup.remove(path);
          continue;
        }
        try {
          if (!Objects.equals(proof.incarnation(), ResourceConfiguration.deserialize(proof.source()).resourceUuid)) {
            pendingCleanup.remove(path);
          } else if (retireOriginals && (pass == 0
              || !pendingCleanup.containsKey(path.resolveSibling(name + DerivedIndexMaintainer.SUFFIX)))) {
            retireDirectory(path);
          }
        } catch (final RuntimeException failure) {
          logger.warn("Could not retry retired resource directory {}", path, failure);
        }
      }
    }
    if (!pendingCleanup.isEmpty()) {
      throw new SirixIOException("Could not remove the leftovers of in-memory resources " + pendingCleanup.keySet());
    }
  }

  private void removeTombstones(final List<Path> tombstones) {
    if (tombstones.isEmpty()) {
      return;
    }
    for (final Path tombstone : tombstones) {
      rememberCleanup(tombstone);
    }
    try {
      DurableFiles.syncDirectory(tombstones.getFirst().getParent());
    } catch (final RuntimeException barrierFailure) {
      logger.warn("Could not publish retired resource directories {}", tombstones, barrierFailure);
      return;
    }
    for (final Path tombstone : tombstones) {
      try {
        SirixFiles.recursiveRemove(tombstone);
      } catch (final RuntimeException removalFailure) {
        logger.warn("Could not delete retired resource directory {}", tombstone, removalFailure);
      }
      if (Files.notExists(tombstone)) {
        pendingCleanup.remove(tombstone);
      }
    }
  }


  /**
   * Discard every IN_MEMORY resource of this database, with its derived state, and remove their
   * on-disk footprint (TXN-615 clauses 3, 6 and 8). Derived resources go first: their source's
   * settings are the proof that they are in-memory state, so a source stays on disk (hidden) while
   * its derived resource could not be removed.
   *
   * @return a scan or original-name retirement failure; tombstones remain in {@code pendingCleanup}
   */
  private synchronized @Nullable SirixIOException retireInMemoryResources() {
    final Path resources = dbConfig.getDatabaseFile().resolve(DatabaseConfiguration.DatabasePaths.DATA.getFile());
    if (Files.notExists(resources)) {
      retirementScanPending = false;
      return null;
    }
    final List<Path> derived = new ArrayList<>();
    final List<Path> sources = new ArrayList<>();
    final List<Path> remaining = new ArrayList<>();
    try {
      collectInMemoryResources(resources, derived, sources, remaining);
    } catch (final IOException | UncheckedIOException | SecurityException e) {
      retirementScanPending = true;
      return new SirixIOException("Could not list the resources of " + dbConfig.getDatabaseFile(), e);
    }
    final Set<String> keptSources = retireDerivedResources(derived, remaining);
    retireSourceResources(sources, keptSources, remaining);
    retirementScanPending = false;
    return remaining.isEmpty()
        ? null
        : new SirixIOException("Could not remove the leftovers of in-memory resources " + remaining);
  }

  /**
   * Sort the entries of the resources folder: retirement tombstones share a publication barrier
   * before cleanup (adding any that remain to {@code remaining}); provably IN_MEMORY resources are
   * remembered for cleanup and collected as derived resources or sources.
   */
  private void collectInMemoryResources(final Path resources, final List<Path> derived, final List<Path> sources,
      final List<Path> remaining) throws IOException {
    final List<Path> tombstones = new ArrayList<>();
    try (final Stream<Path> stream = Files.list(resources)) {
      for (final Path resource : stream.toList()) {
        if (InMemoryResources.isRetiredResourceName(resource.getFileName().toString())) {
          tombstones.add(resource);
        } else if (Files.isDirectory(resource) && InMemoryResources.isInMemoryOwned(resource)) {
          rememberCleanup(resource);
          if (DerivedIndexMaintainer.isDerivedResourceName(resource.getFileName().toString())) {
            derived.add(resource);
          } else {
            sources.add(resource);
          }
        }
      }
    }
    removeTombstones(tombstones);
    for (final Path tombstone : tombstones) {
      if (pendingCleanup.containsKey(tombstone)) {
        remaining.add(tombstone);
      }
    }
  }

  /**
   * Retire the derived resources first, adding original names that remain to {@code remaining}.
   *
   * @return the names of the sources whose settings must stay on disk as proof for a derived resource
   *         that could not leave its name
   */
  private Set<String> retireDerivedResources(final List<Path> derived, final List<Path> remaining) {
    final Set<String> keptSources = new HashSet<>();
    for (final Path resource : derived) {
      final String name = resource.getFileName().toString();
      final Path leftover = retireInMemoryResource(resource, name);
      if (leftover != null) {
        remaining.add(leftover);
        keptSources.add(name.substring(0, name.length() - DerivedIndexMaintainer.SUFFIX.length()));
      }
    }
    return keptSources;
  }

  /**
   * Retire the sources, keeping a kept source's settings as proof while still discarding its state.
   */
  private void retireSourceResources(final List<Path> sources, final Set<String> keptSources,
      final List<Path> remaining) {
    for (final Path resource : sources) {
      final String name = resource.getFileName().toString();
      if (keptSources.contains(name)) {
        // Keep the proof on disk for the derived leftover; the state itself goes now.
        discardInMemoryResourceState(resource);
        hiddenInMemoryLeftovers.add(name);
        remaining.add(resource);
      } else {
        final Path leftover = retireInMemoryResource(resource, name);
        if (leftover != null) {
          remaining.add(leftover);
        }
      }
    }
  }

  /**
   * Remove what IN_MEMORY resources left behind when an earlier instance or process ended without
   * removing it (TXN-615 clause 6). Opening the database is not an error: a directory that cannot be
   * removed is treated as absent, and creating its name retries the removal.
   */
  void retireInMemoryLeftovers() {
    final SirixIOException failure = retireInMemoryResources();
    if (failure != null) {
      logger.warn("In-memory resource leftovers stay hidden in {}", dbConfig.getDatabaseFile(), failure);
    }
  }

  private void ensureInMemoryLeftoversRetired() {
    if (retirementScanPending) {
      synchronized (this) {
        if (retirementScanPending) {
          final SirixIOException failure = retireInMemoryResources();
          if (retirementScanPending) {
            throw requireNonNull(failure);
          }
        }
      }
    }
  }

  @Override
  public synchronized String getResourceName(final long id) {
    assertNotClosed();
    return resourceIDsToResourceNames.get(id);
  }

  @Override
  public synchronized long getResourceID(final String name) {
    assertNotClosed();
    final Long id = resourceNamesToResourceIDs.get(canonicalResourceName(name));
    if (id == null) {
      throw new SirixUsageException("No resource found with name: " + name);
    }
    return id;
  }

  private void assertAcceptingResources() {
    assertNotClosed();
    if (closing) {
      throw new IllegalStateException("Database resource admission is closed for teardown");
    }
  }

  private void assertNotClosed() {
    final RuntimeException failure = replacementFailure.get();
    if (failure != null) {
      throw new IllegalStateException("Database replacement requires recovery on reopen", failure);
    }
    if (isClosed) {
      throw new IllegalStateException("Database is already closed.");
    }
  }

  /**
   * BiMap-style forcePut: removes any existing mapping for either the key or the value, then inserts
   * the new mapping into both forward and inverse maps.
   */
  private void biMapForcePut(final long id, final String name) {
    // Remove existing mapping for this value (name) if present
    final Long existingId = resourceNamesToResourceIDs.remove(name);
    if (existingId != null) {
      resourceIDsToResourceNames.remove(existingId);
    }
    // Remove existing mapping for this key (id) if present
    final String existingName = resourceIDsToResourceNames.remove(id);
    if (existingName != null) {
      resourceNamesToResourceIDs.remove(existingName);
    }
    resourceIDsToResourceNames.put(id, name);
    resourceNamesToResourceIDs.put(name, id);
  }

  /**
   * BiMap-style inverse remove: removes the mapping by name (value in forward map).
   */
  private void biMapInverseRemove(final String name) {
    final Long id = resourceNamesToResourceIDs.remove(name);
    if (id != null) {
      resourceIDsToResourceNames.remove(id);
    }
  }

  @Override
  public DatabaseConfiguration getDatabaseConfig() {
    assertNotClosed();
    return dbConfig;
  }

  @Override
  public synchronized boolean existsResource(final String resourceName) {
    assertNotClosed();
    ensureInMemoryLeftoversRetired();
    final String canonicalName = canonicalResourceName(resourceName);
    final Path resourceFile =
        dbConfig.getDatabaseFile().resolve(DatabaseConfiguration.DatabasePaths.DATA.getFile()).resolve(canonicalName);
    return !hiddenInMemoryLeftovers.contains(canonicalName) && !InMemoryResources.isRetiredResourceName(canonicalName)
        && Files.exists(resourceFile) && ResourceConfiguration.ResourcePaths.compareStructure(resourceFile) == 0;
  }

  @Override
  public synchronized List<Path> listResources() {
    assertNotClosed();
    ensureInMemoryLeftoversRetired();
    try (final Stream<Path> stream =
        Files.list(dbConfig.getDatabaseFile().resolve(DatabaseConfiguration.DatabasePaths.DATA.getFile()))) {
      return stream.filter(path -> {
        final String name = canonicalResourceName(path.getFileName().toString());
        return !DerivedIndexMaintainer.isDerivedResourceName(name) && !InMemoryResources.isRetiredResourceName(name)
            && !ReplacementNames.isReplacementName(name) && !hiddenInMemoryLeftovers.contains(name);
      }).toList();
    } catch (final IOException e) {
      throw new SirixIOException(e);
    }
  }

  BackupPinRegistry backupPins() {
    return backupPins;
  }

  /**
   * Lists the visible resources and pins the persistent ones for {@code pins}. Creating, dropping and
   * publishing a resource hold the same monitor, so the listing and its pins are one step to them.
   */
  synchronized BackupPins.Listing pinPersistentResources(final BackupPins pins) {
    final List<Path> added = new ArrayList<>();
    final List<String> inMemory = new ArrayList<>();
    for (final Path resource : listResources()) {
      if (!Files.isDirectory(resource)) {
        continue; // stray non-directory entry below resources/ — not a resource
      }
      final String name = resource.getFileName().toString();
      if (InMemoryResources.isInMemoryOwned(resource)) {
        inMemory.add(name);
      } else if (pins.pin(name)) {
        added.add(resource);
      }
    }
    return new BackupPins.Listing(added, inMemory);
  }

  @Override
  public Transaction beginTransaction() {
    throw new UnsupportedOperationException("Multi-resource transactions are not yet implemented. "
        + "Use beginNodeTrx() on individual ResourceSession instances instead.");
  }

  @Override
  public void close() {
    assertCanClose();
    try (DatabaseNotifications.Retirement ignored = notifications.retire()) {
      synchronized (this) {
        closing = true;
      }
      closeQuiescent();
    }
  }

  void assertCanClose() {
    notifications.assertNotInCallback();
    resourceStore.assertCanClose();
  }

  DatabaseNotifications getNotifications() {
    return notifications;
  }

  private void closeQuiescent() {
    if (isClosed) {
      retryPendingCleanup(true);
      return;
    }

    logger.trace("Close local database instance.");
    if (derivedMaintainer != null) {
      derivedMaintainer.close();
    }
    // A failing teardown throws here and discards nothing: the instance stays open, owned and
    // complete, and a retry finishes the work (TXN-101, TXN-503, TXN-615 clause 7).
    final List<ResourceSession<?, ?>> users = new ArrayList<>();
    final Path data = dbConfig.getDatabaseFile().resolve(DatabaseConfiguration.DatabasePaths.DATA.getFile());
    synchronized (this) {
      for (final var entry : resourceSessions.asMap().entrySet()) {
        if (data.equals(entry.getKey().getParent())) {
          users.addAll(entry.getValue());
        }
      }
    }
    Throwable failure = null;
    for (final ResourceSession<?, ?> session : users) {
      try {
        session.close();
      } catch (final RuntimeException | Error next) {
        failure = ShardedPageCache.retainCleanupFailure(failure, next);
      }
    }
    ShardedPageCache.rethrowCleanupFailure(failure);
    try {
      resourceStore.close();
      transactionManager.close();
    } catch (final RuntimeException | Error teardownFailure) {
      // User sessions have drained; a backend failure leaves the committed instance usable.
      // Earlier user-session refusal keeps admission closed until those live owners finish.
      synchronized (this) {
        closing = false;
      }
      throw teardownFailure;
    }
    // spec: TXN-705 clause 5 -- every session and writer of this open instance has ended, and with
    // them every fence of an unknown commit outcome: the next open takes the outcome from the files.
    DurabilityFence.discardUnder(
        dbConfig.getDatabaseFile().resolve(DatabaseConfiguration.DatabasePaths.DATA.getFile()));
    notifications.close();

    // TXN-615 clauses 3 and 7: no session is live any more. Discard every IN_MEMORY resource and its
    // on-disk footprint; the instance ends even if removing leftovers fails.
    SirixIOException retirementFailure = null;
    try {
      for (final Path path : knownInMemoryResources.keySet()) {
        if (!Files.notExists(path)) {
          rememberCleanup(path);
        }
      }
      retirementFailure = retireInMemoryResources();
    } finally {
      try {
        for (final Path path : List.copyOf(knownInMemoryResources.keySet())) {
          discardInMemoryResourceState(path);
        }
        RAMStorage.discardUnder(dbConfig.getDatabaseFile().resolve(DatabaseConfiguration.DatabasePaths.DATA.getFile()));
      } finally {
        isClosed = true;
        Databases.freeAllocatedMemory();
      }
    }
    if (retirementFailure != null) {
      throw retirementFailure;
    }
    pendingCleanup.keySet().removeIf(Files::notExists);
    if (!pendingCleanup.isEmpty()) {
      throw new SirixIOException("Could not remove the leftovers of in-memory resources " + pendingCleanup.keySet());
    }
  }



  @Override
  public String toString() {
    return ToStringHelper.of(this).add("dbConfig", dbConfig).toString();
  }
}
