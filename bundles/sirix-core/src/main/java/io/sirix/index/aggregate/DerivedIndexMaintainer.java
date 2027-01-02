package io.sirix.index.aggregate;

import io.sirix.access.trx.node.InternalNodeTrx;
import io.sirix.access.trx.node.InternalResourceSession;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.CommitsInProgress;
import io.sirix.api.StorageEngineReader;
import io.sirix.api.StorageEngineWriter;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.exception.SirixRevisionInUseException;
import io.sirix.index.IndexDef;
import io.sirix.index.IndexDefs;
import io.sirix.index.IndexType;
import io.sirix.index.Indexes;
import io.sirix.cache.PageContainer;
import io.sirix.page.KeyValueLeafPage;
import io.sirix.index.changelog.ChangeLogSlab;
import io.sirix.index.changelog.ChangeLogStorage;
import io.sirix.index.changelog.TemporalAggregateSummaryFolds;
import it.unimi.dsi.fastutil.ints.Int2ObjectOpenHashMap;
import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.TreeSet;
import java.util.Arrays;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentSkipListMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.LockSupport;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.IntConsumer;

/** One database-owned worker. Source publication does nothing but unpark this thread. */
public final class DerivedIndexMaintainer implements AutoCloseable {
  public static final String SUFFIX = "$derived";
  private static final Logger LOGGER = LoggerFactory.getLogger(DerivedIndexMaintainer.class);
  /**
   * The lag from which on the maintainer yields to nobody: one full batch of
   * {@code Resource.advance}.
   */
  private static final int BATCH_REVISIONS = 8;
  private static final DerivedIndex AGGREGATE = new TemporalAggregateDerivedIndex();
  /** How long a close waits for the work in progress (TXN-618). */
  private static final Duration STOP_LIMIT = Duration.ofSeconds(30);
  private final ConcurrentHashMap<Path, Resource> resources = new ConcurrentHashMap<>();
  private final Thread worker;
  private final Duration stopLimit;
  private final CommitsInProgress commitsInProgress;
  /** Callers that wait for the maintenance of any resource: the one worker serves them all. */
  private final AtomicInteger callersWaiting = new AtomicInteger();
  private volatile boolean stopped;
  private volatile boolean paused;

  public DerivedIndexMaintainer(final String databaseName, final CommitsInProgress commitsInProgress) {
    this(databaseName, commitsInProgress, STOP_LIMIT);
  }

  /** For tests that need a close to give up sooner. */
  DerivedIndexMaintainer(final String databaseName, final CommitsInProgress commitsInProgress,
      final Duration stopLimit) {
    this.commitsInProgress = Objects.requireNonNull(commitsInProgress);
    this.stopLimit = Objects.requireNonNull(stopLimit);
    worker = Thread.ofPlatform().daemon().name("sirix-derived-" + databaseName).unstarted(this::run);
    worker.start();
  }

  public static boolean isDerivedResourceName(final String name) {
    return name.regionMatches(true, name.length() - SUFFIX.length(), SUFFIX, 0, SUFFIX.length());
  }

  public static boolean enabled(final ResourceConfiguration configuration) {
    return !configuration.aggregateKernel();
  }

  /** Validate the restart marker before a database installs an existing derived resource. */
  public static void validateSnapshot(final JsonResourceSession derived) {
    try (StorageEngineReader reader = derived.beginStorageEngineReader()) {
      validateSnapshot(reader);
    }
  }

  private static void validateSnapshot(final StorageEngineReader reader) {
    final int frontier = DerivedRevisionMapping.frontier(reader);
    if (frontier > 0 && DerivedRevisionMapping.read(reader, frontier) == null) {
      throw new IllegalStateException("Derived frontier has no durable mapping");
    }
  }

  public static void validateBackupSnapshot(final StorageEngineReader reader, final int sourceHead) {
    Objects.requireNonNull(reader);
    if (sourceHead < 0) {
      throw new IllegalArgumentException("Source head must be nonnegative");
    }
    validateSnapshot(reader);
    // The validated frontier names one of these mappings, so this also bounds the frontier.
    for (final DerivedRevisionMapping mapping : DerivedRevisionMapping.readAll(reader)) {
      if (mapping.sourceRevision() > sourceHead) {
        throw new IllegalStateException("Derived mapping exceeds the copied source head " + sourceHead);
      }
    }
  }

  public synchronized Resource register(final JsonResourceSession source, final JsonResourceSession derived) {
    Objects.requireNonNull(source);
    Objects.requireNonNull(derived);
    if (stopped) {
      throw new IllegalStateException("Derived maintainer is closed");
    }
    try {
      if (!Files.isSameFile(source.getResourcePath().resolveSibling(source.getResourcePath().getFileName() + SUFFIX),
          derived.getResourcePath())) {
        throw new IllegalArgumentException("Derived resource must be the source's hidden sibling");
      }
    } catch (final IOException exception) {
      throw new IllegalArgumentException("Could not resolve derived resource identity", exception);
    }
    final Resource resource = new Resource(source, derived);
    if (resources.putIfAbsent(source.getResourcePath(), resource) != null) {
      throw new IllegalStateException("Source is already registered with the derived maintainer");
    }
    ((InternalResourceSession<?, ?>) source).addRevisionSignal(resource);
    LockSupport.unpark(worker);
    return resource;
  }

  public void remove(final Path source) {
    final Resource resource = resources.remove(source);
    if (resource != null) {
      resource.close();
    }
  }

  /** Deterministic control for embedded operators and tests; publication continues while paused. */
  public void pause() {
    paused = true;
    LockSupport.unpark(worker);
    for (final Resource resource : resources.values()) {
      resource.historyLock.lock();
      try {
        // Acquiring the lock waits for maintenance already in progress to finish.
      } finally {
        resource.historyLock.unlock();
      }
    }
  }

  public void resume() {
    paused = false;
    LockSupport.unpark(worker);
  }

  private void run() {
    while (!stopped) {
      boolean progressed = false;
      if (!paused) {
        for (final Resource resource : resources.values()) {
          if (stopped || paused) {
            break;
          }
          progressed |= resource.advance(false);
        }
      }
      if (!progressed) {
        LockSupport.parkNanos(this, Duration.ofSeconds(1).toNanos());
      }
    }
  }

  /**
   * Ends a wait of the worker for commits in progress, and keeps it from starting one, until undone.
   */
  private void hurryWorker() {
    callersWaiting.incrementAndGet();
    LockSupport.unpark(worker);
  }

  /**
   * Keeps the syncs of the next durable step out of the commits in progress (TXN-620). A summary fold
   * does not call it: it runs only while a full batch is pending.
   */
  private void yieldToCommitsInProgress() {
    if (!endsYield()) {
      commitsInProgress.awaitAnnounced(this::endsYield);
    }
  }

  private boolean endsYield() {
    if (stopped || paused || callersWaiting.get() != 0) {
      return true;
    }
    for (final Resource resource : resources.values()) {
      if (resource.failure == null && resource.lag() >= BATCH_REVISIONS) {
        return true;
      }
    }
    return false;
  }

  /**
   * Ends the worker, then releases what it used. A close that fails has released nothing and can be
   * repeated.
   *
   * @throws IllegalStateException if the worker has not ended in time, or the caller was interrupted
   */
  @Override
  public synchronized void close() {
    stopped = true;
    LockSupport.unpark(worker);
    final boolean ended;
    try {
      // spec: TXN-618 -- the wait itself answers. A thread that has ended can still be isAlive() for a
      // moment: the JVM sets its state before it clears what isAlive reads.
      ended = worker.join(stopLimit);
    } catch (final InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new IllegalStateException("Interrupted stopping derived maintainer", e);
    }
    if (!ended) {
      throw new IllegalStateException("Derived maintainer did not stop; sessions remain open");
    }
    for (final Resource resource : resources.values()) {
      resource.close();
    }
    resources.clear();
  }

  /** Source-specific availability and failure state, shared by all source user sessions. */
  public final class Resource implements AutoCloseable, IntConsumer {
    private final JsonResourceSession source;
    private final JsonResourceSession derived;
    private final ConcurrentSkipListMap<Integer, DerivedRevisionMapping> mappings = new ConcurrentSkipListMap<>();
    private final ReentrantLock historyLock = new ReentrantLock();
    private final Condition progress = historyLock.newCondition();
    private @Nullable JsonNodeTrx writer;
    private volatile int maintained;
    private volatile int poisonedRevision = -1;
    private volatile @Nullable Throwable failure;
    private volatile boolean closed;
    private boolean initialized;
    private volatile long documentPagesWritten;

    public long documentPagesWritten() {
      return documentPagesWritten;
    }

    private int writerSourceRevision;
    private int processingRevision = 1;
    private int lastFoldRevision;
    private boolean truncatePending;
    private boolean foldRequired;
    private final Int2ObjectOpenHashMap<TreeSet<byte[]>> pendingFolds = new Int2ObjectOpenHashMap<>();

    private Resource(final JsonResourceSession source, final JsonResourceSession derived) {
      this.source = Objects.requireNonNull(source);
      this.derived = Objects.requireNonNull(derived);
    }

    @Override
    public void accept(final int revision) {
      LockSupport.unpark(worker);
    }

    public int maintainedRevision() {
      return maintained;
    }

    /**
     * Wait for the durable frontier, not an exact historical mapping. Batch interiors still use bounded
     * query-time catch-up. Returns false on timeout; failure and shutdown are errors.
     */
    public boolean awaitRevision(final int revision, final Duration timeout) throws InterruptedException {
      Objects.requireNonNull(timeout);
      if (revision < 1 || revision > source.getMostRecentRevisionNumber() || timeout.isNegative()) {
        throw new IllegalArgumentException("Await requires a committed revision and nonnegative timeout");
      }
      final long budget;
      try {
        budget = timeout.toNanos();
      } catch (final ArithmeticException overflow) {
        throw new IllegalArgumentException("Await timeout exceeds the supported nanosecond range", overflow);
      }
      final long start = System.nanoTime();
      hurryWorker();
      try {
        return awaitFrontier(revision, budget, start);
      } finally {
        callersWaiting.decrementAndGet();
      }
    }

    private boolean awaitFrontier(final int revision, final long budget, final long start) throws InterruptedException {
      if (!historyLock.tryLock(budget, TimeUnit.NANOSECONDS)) {
        return false;
      }
      try {
        for (;;) {
          if (closed || stopped) {
            throw new IllegalStateException("Derived maintainer is closed");
          }
          if (failure != null) {
            throw new IllegalStateException("Derived maintenance failed", failure);
          }
          if (maintained >= revision) {
            return true;
          }
          final long remaining = budget - (System.nanoTime() - start);
          if (remaining <= 0) {
            return false;
          }
          // Shutdown first joins the worker before closing resources. Periodically observe its
          // stop flag as well as notifications, without making source commits signal a condition.
          progress.awaitNanos(Math.min(remaining, TimeUnit.MILLISECONDS.toNanos(100)));
        }
      } finally {
        historyLock.unlock();
      }
    }

    public int lag() {
      return Math.max(0, source.getMostRecentRevisionNumber() - maintained);
    }

    public int poisonedRevision() {
      return poisonedRevision;
    }

    public @Nullable Throwable failure() {
      return failure;
    }

    public void pause() {
      DerivedIndexMaintainer.this.pause();
    }

    public void resume() {
      DerivedIndexMaintainer.this.resume();
    }

    /** Used only by truncation and by a backup copier, never by normal source commits. */
    public void lockHistory() {
      hurryWorker();
      try {
        historyLock.lock();
      } finally {
        callersWaiting.decrementAndGet();
      }
    }

    /**
     * Bounded {@link #lockHistory()} for a copier that must not race a derived commit (TXN-613). Every
     * base publication, aggregate fold, summary fold and rewind holds this lock, so holding it means
     * the derived resource's files are at rest. {@code false} means derived maintenance did not become
     * quiescent within {@code timeout}; a backup refuses rather than copy a store that is being
     * written.
     *
     * @param timeout how long to wait for in-flight derived maintenance to finish
     * @return {@code true} if the history lock is now held by the calling thread
     * @throws InterruptedException if the calling thread is interrupted while waiting
     */
    public boolean tryLockHistory(final Duration timeout) throws InterruptedException {
      Objects.requireNonNull(timeout);
      if (timeout.isNegative()) {
        throw new IllegalArgumentException("Quiescence requires a nonnegative timeout");
      }
      final long budget;
      try {
        budget = timeout.toNanos();
      } catch (final ArithmeticException overflow) {
        throw new IllegalArgumentException("Quiescence timeout exceeds the supported nanosecond range", overflow);
      }
      hurryWorker();
      try {
        return historyLock.tryLock(budget, TimeUnit.NANOSECONDS);
      } finally {
        callersWaiting.decrementAndGet();
      }
    }

    /**
     * Whether a part of the derived history still has to go. Before the first pass of the maintenance
     * nobody has looked; then this call looks, and removes what has to go unless somebody reads it.
     * {@code spec: TXN-613}
     */
    public boolean hasPendingTruncate() {
      if (!historyLock.isHeldByCurrentThread()) {
        throw new IllegalStateException("Backup validation must hold the derived history lock");
      }
      if (!initialized && !closed && poisonedRevision < 0) {
        callersWaiting.incrementAndGet(); // the caller holds writers, so this does not wait for commits
        try {
          initializeFrontier();
          rewindToFrontier();
        } catch (final SirixRevisionInUseException refused) {
          LOGGER.debug("Derived rewind postponed for {}", source.getResourcePath(), refused);
        } catch (final RuntimeException | Error exception) {
          poison(exception);
        } finally {
          callersWaiting.decrementAndGet();
        }
      }
      return truncatePending;
    }

    public void unlockHistory() {
      historyLock.unlock();
    }

    public void truncate(final int revision) {
      if (!historyLock.isHeldByCurrentThread()) {
        throw new IllegalStateException("Truncation must hold the derived history lock");
      }
      mappings.tailMap(revision, false).clear();
      maintained = Math.min(maintained, revision);
      truncatePending = true;
      failure = null;
      poisonedRevision = -1;
    }

    public @Nullable StorageEngineReader openReader(final StorageEngineReader sourceReader) {
      if (closed || poisonedRevision >= 0 || sourceReader.getRevisionNumber() < 1) {
        return null;
      }
      try {
        DerivedRevisionMapping mapping = mappings.get(sourceReader.getRevisionNumber());
        if (mapping != null) {
          if (mapping.projection() < 0 || !mapping.matches(sourceReader)) {
            return null;
          }
        } else {
          mapping = loadMapping(sourceReader);
          if (mapping == null) {
            return null;
          }
        }
        return derived.beginStorageEngineReader(mapping.indexRevision());
      } catch (final RuntimeException unavailable) {
        LOGGER.warn("Derived revision unavailable for {} at {}", source.getResourcePath(),
            sourceReader.getRevisionNumber(), unavailable);
        return null;
      }
    }

    /** Greatest durable mapping at or before the source view, including cold cache misses. */
    public @Nullable DerivedIndexSnapshot openCatchUpSnapshot(final StorageEngineReader sourceReader) {
      final int revision = sourceReader.getRevisionNumber();
      if (closed || poisonedRevision >= 0 || revision < 1) {
        return null;
      }
      DerivedRevisionMapping selected = mappings.get(revision);
      if (selected == null) {
        // A cached floor is not necessarily the durable floor after eviction or cold startup.
        try (StorageEngineReader latest = derived.beginStorageEngineReader()) {
          selected = DerivedRevisionMapping.floor(latest, revision);
        }
      }
      if (selected == null || selected.projection() < 0 || !selected.matchesIdentity(sourceReader)) {
        return null;
      }
      return new DerivedIndexSnapshot(derived.beginStorageEngineReader(selected.indexRevision()),
          selected.sourceRevision());
    }

    /**
     * The caller owns this immutable publication and validates each folded range against its source.
     */
    public StorageEngineReader openSummaryReader() {
      return derived.beginStorageEngineReader();
    }

    /**
     * Fold a bounded summary batch without advancing the aggregate base (also useful to embedded
     * operators).
     */
    public boolean foldNextSummaryBatch() {
      if (!paused) {
        throw new IllegalStateException("Pause the maintainer before explicit summary folding");
      }
      historyLock.lock();
      try {
        if (closed || stopped || failure != null) {
          throw new IllegalStateException("Derived summary maintenance is unavailable", failure);
        }
        if (!initialized) {
          initializeFrontier();
        }
        if (truncatePending) {
          rewindToFrontier();
        }
        try {
          return foldSummaries();
        } catch (final RuntimeException | Error exception) {
          poison(exception);
          throw exception;
        }
      } finally {
        historyLock.unlock();
      }
    }

    private boolean foldSummaries() {
      try (StorageEngineReader sourceReader = source.beginStorageEngineReader();
          StorageEngineReader derivedReader = derived.beginStorageEngineReader()) {
        final int frontier = Math.max(maintained, TemporalAggregateSummaryFolds.frontier(derivedReader, sourceReader));
        if (frontier >= sourceReader.getRevisionNumber()) {
          return false;
        }
        if (writer == null) {
          writer = derived.beginNodeTrx();
        }
        final int last = (int) Math.min(sourceReader.getRevisionNumber(), (long) frontier + 8);
        processingRevision = frontier + 1;
        TemporalAggregateSummaryFolds.advance(writer.getStorageEngineWriter(), sourceReader, frontier + 1, last);
        // The aggregate base is unchanged, but its new mapping keeps the fold publication durable
        // across restart/rewind. No source transaction or source publication listener does this work.
        final DerivedRevisionMapping base = mapping(maintained);
        if (base != null) {
          final DerivedRevisionMapping replacement = new DerivedRevisionMapping(base.sourceRevision(),
              writer.getRevisionNumber(), base.projection(), base.timestamp(), base.identityHigh(), base.identityLow());
          replacement.write(writer.getStorageEngineWriter());
          writer.commit("summary fold through src=" + last);
          mappings.put(maintained, replacement);
        } else {
          writer.commit("summary fold through src=" + last);
        }
        return true;
      }
    }

    private @Nullable DerivedRevisionMapping loadMapping(final StorageEngineReader sourceReader) {
      DerivedRevisionMapping mapping = null;
      final boolean locked = historyLock.tryLock();
      try (StorageEngineReader latest = derived.beginStorageEngineReader()) {
        final List<DerivedRevisionMapping> window =
            DerivedRevisionMapping.readWindow(latest, sourceReader.getRevisionNumber());
        for (final DerivedRevisionMapping adjacent : window) {
          if (adjacent.sourceRevision() == sourceReader.getRevisionNumber()) {
            mapping = adjacent;
            break;
          }
        }
        if (mapping == null || mapping.projection() < 0 || !mapping.matches(sourceReader)) {
          return null;
        }
        cacheMappingWindow(window, locked);
        return mapping;
      } finally {
        if (locked) {
          historyLock.unlock();
        }
      }
    }

    private void cacheMappingWindow(final List<DerivedRevisionMapping> window, final boolean locked) {
      if (locked && initialized && !truncatePending) {
        try (StorageEngineReader current = source.beginStorageEngineReader()) {
          for (final DerivedRevisionMapping adjacent : window) {
            if (adjacent.sourceRevision() <= maintained && adjacent.matchesIdentity(current)) {
              mappings.putIfAbsent(adjacent.sourceRevision(), adjacent);
            }
          }
        }
        while (mappings.size() > DerivedRevisionMapping.CACHE_CAPACITY) {
          mappings.pollFirstEntry();
        }
      }
    }

    /** Drain a paused resource on the calling thread, for deterministic embedded maintenance. */
    public void drain() {
      if (!paused) {
        throw new IllegalStateException("Pause the maintainer before draining a resource");
      }
      while (maintainNextBatch()) {
        // Each bounded batch releases its reader before taking the next published range.
      }
      if (failure != null) {
        throw new IllegalStateException("Derived maintenance failed", failure);
      }
    }

    /**
     * While paused, advances a bounded base batch with eligible summary folding, or folds idle parts.
     */
    public boolean maintainNextBatch() {
      if (!paused) {
        throw new IllegalStateException("Pause the maintainer before explicit maintenance");
      }
      return maintainNextBatch(8);
    }

    /** Advances at most the requested number of base revisions, with eligible folding, while paused. */
    public boolean maintainNextBatch(final int maxRevisions) {
      if (!paused || maxRevisions < 1 || maxRevisions > 8) {
        throw new IllegalArgumentException("Paused maintenance requires a batch size from 1 through 8");
      }
      return advance(true, maxRevisions);
    }

    /** Whether a pass made progress; after one that did not, the worker waits before it tries again. */
    boolean advance(final boolean manual) {
      return advance(manual, 8);
    }

    private boolean advance(final boolean manual, final int maxRevisions) {
      historyLock.lock();
      try {
        if (closed || (paused && !manual) || stopped || poisonedRevision >= 0) {
          return false;
        }
        return maintain(manual, maxRevisions);
      } catch (final SirixRevisionInUseException refused) {
        // Only the rewind truncates. It stays pending and maintenance healthy: the next pass retries,
        // as someone still reads a derived revision that has to go.
        if (manual) {
          throw refused;
        }
        LOGGER.debug("Derived rewind postponed for {}", source.getResourcePath(), refused);
      } catch (final RuntimeException | Error exception) {
        poison(exception);
      } finally {
        historyLock.unlock();
      }
      return false;
    }

    private boolean maintain(final boolean manual, final int maxRevisions) {
      if (!initialized) {
        initializeFrontier();
      }
      if (truncatePending) {
        rewindToFrontier();
      }
      if (maintained >= source.getMostRecentRevisionNumber()) {
        return fold();
      }
      // Preserve the existing bounded point representation even under continuous publications.
      // A fold is its own commit, never part of a catch-up transaction.
      if (!pendingFolds.isEmpty() && (foldRequired || maintained - lastFoldRevision >= 64)) {
        fold();
      }
      if (writer == null) {
        writer = derived.beginNodeTrx();
      }
      final boolean advanced = applyBatch(manual, maxRevisions);
      if (source.getMostRecentRevisionNumber() - maintained > 8) {
        foldSummaries();
        foldSummaries();
      }
      return advanced;
    }

    private void poison(final Throwable exception) {
      poisonedRevision = processingRevision;
      failure = exception;
      progress.signalAll();
      if (writer != null) {
        try {
          ((InternalNodeTrx<?>) writer).abort();
        } catch (final RuntimeException cleanup) {
          exception.addSuppressed(cleanup);
        }
        writer = null;
      }
      LOGGER.error("Derived maintenance poisoned for {} at source revision {}", source.getResourcePath(),
          poisonedRevision, exception);
    }

    private void initializeFrontier() {
      final int latest = source.getMostRecentRevisionNumber();
      try (StorageEngineReader reader = derived.beginStorageEngineReader()) {
        int candidate = Math.min(DerivedRevisionMapping.frontier(reader), latest);
        while (candidate > 0) {
          final DerivedRevisionMapping mapping = DerivedRevisionMapping.read(reader, candidate);
          if (mapping != null) {
            try (StorageEngineReader sourceReader = source.beginStorageEngineReader(candidate)) {
              if (mapping.matches(sourceReader)) {
                mappings.put(candidate, mapping);
                maintained = candidate;
                break;
              }
            }
          }
          candidate--;
        }
      }
      writerSourceRevision = -1;
      truncatePending = true;
      initialized = true;
    }

    @SuppressWarnings("NonAtomicVolatileUpdate") // All frontier writers hold historyLock.
    private void rewindToFrontier() {
      DerivedRevisionMapping frontier = mapping(maintained);
      while (maintained > 0 && frontier == null) {
        frontier = mapping(--maintained);
      }
      mappings.tailMap(maintained, false).clear();
      final int indexRevision = frontier == null
          ? 0
          : frontier.indexRevision();
      if (derived.getMostRecentRevisionNumber() > indexRevision) {
        if (writer == null) {
          writer = derived.beginNodeTrx();
        }
        yieldToCommitsInProgress();
        writer.truncateTo(indexRevision);
        writer.close();
        writer = null;
      }
      pendingFolds.clear();
      foldRequired = false;
      writerSourceRevision = maintained;
      truncatePending = false;
    }

    private boolean applyBatch(final boolean manual, final int maxRevisions) {
      final int first = maintained + 1;
      final int latest = source.getMostRecentRevisionNumber();
      int entries = 0;
      int revision = first;
      int projection = -1;
      for (int count = 0; count < maxRevisions && entries < 100_000 && !stopped && (!paused || manual)
          && revision <= latest; count++, revision++) {
        final AppliedRevision applied = applyRevision(revision);
        entries += applied.entries();
        projection = applied.projection();
        if (applied.catalogueChanged()) {
          revision++;
          break;
        }
      }
      if (revision == first) {
        return false;
      }
      final int last = revision - 1;
      publishBatch(first, last, projection);
      // Reserve room for an interior-base replay and another batch after a crash. This is
      // a separate durable transaction, after the catch-up commit has completed.
      if (foldRequired) {
        fold();
      }
      return true;
    }

    private void publishBatch(final int first, final int last, final int projection) {
      final JsonNodeTrx transaction = Objects.requireNonNull(writer);
      try (JsonNodeReadOnlyTrx reader = source.beginNodeReadOnlyTrx(last)) {
        final DerivedRevisionMapping mapping =
            DerivedRevisionMapping.of(reader.getStorageEngineReader(), transaction.getRevisionNumber(), projection);
        mapping.write(transaction.getStorageEngineWriter());
        recordDocumentPages(transaction.getStorageEngineWriter());
        yieldToCommitsInProgress();
        transaction.commit(first == last
            ? "src=" + last
            : "src=" + first + ".." + last);
        mappings.put(last, mapping);
        while (mappings.size() > DerivedRevisionMapping.CACHE_CAPACITY) {
          mappings.pollFirstEntry();
        }
        maintained = last;
        progress.signalAll();
      }
    }

    private @Nullable DerivedRevisionMapping mapping(final int revision) {
      final DerivedRevisionMapping cached = mappings.get(revision);
      if (cached != null || revision == 0) {
        return cached;
      }
      try (StorageEngineReader reader = derived.beginStorageEngineReader()) {
        final DerivedRevisionMapping mapping = DerivedRevisionMapping.read(reader, revision);
        if (mapping == null) {
          return null;
        }
        try (StorageEngineReader current = source.beginStorageEngineReader(revision)) {
          return mapping.matches(current)
              ? mapping
              : null;
        }
      }
    }

    private record AppliedRevision(int entries, int projection, boolean catalogueChanged) {
    }

    private AppliedRevision applyRevision(final int revision) {
      processingRevision = revision;
      final JsonNodeTrx transaction = Objects.requireNonNull(writer);
      try (JsonNodeReadOnlyTrx reader = source.beginNodeReadOnlyTrx(revision)) {
        final Indexes sourceIndexes = source.getRtxIndexController(revision).getIndexes();
        final List<IndexDef> definitions = new ArrayList<>();
        final Int2ObjectOpenHashMap<ChangeLogSlab> slabs = new Int2ObjectOpenHashMap<>();
        int base = revision - 1;
        int entries = 0;
        int identityProjection = -1;
        for (final IndexDef definition : sourceIndexes.getIndexDefs()) {
          if (definition.isTemporalAggregateIndex()) {
            definitions.add(definition);
            final int projection = definition.getTemporalAggregateSpec().projectionId();
            if (!slabs.containsKey(projection)) {
              final ChangeLogSlab slab = ChangeLogStorage.read(reader.getStorageEngineReader(), projection, revision);
              if (!slabs.isEmpty() && base != slab.baseRevision()) {
                throw new IllegalStateException("Projection logs disagree about source base revision");
              }
              base = slab.baseRevision();
              entries += slab.entries().size();
              slabs.put(projection, slab);
            }
            identityProjection = identityProjection < 0
                ? projection
                : Math.min(identityProjection, projection);
          }
        }
        if (writerSourceRevision != base) {
          restoreBase(transaction, base);
        }
        processingRevision = revision;
        final boolean catalogueChanged = mirrorDeclarations(transaction, reader, sourceIndexes, definitions, slabs);
        writerSourceRevision = revision;
        return new AppliedRevision(entries, identityProjection, catalogueChanged);
      }
    }

    private void restoreBase(final JsonNodeTrx transaction, final int base) {
      pendingFolds.clear();
      foldRequired = false;
      lastFoldRevision = base;
      int mappedBase = base;
      DerivedRevisionMapping mapping = mapping(mappedBase);
      while (mappedBase > 0 && mapping == null) {
        mapping = mapping(--mappedBase);
      }
      transaction.revertTo(mapping == null
          ? 0
          : mapping.indexRevision());
      writerSourceRevision = mappedBase;
      // Interior revisions of a batch have no standalone snapshot. Replay their durable
      // slabs only on this rare revert path; query-time tail catch-up is separate work.
      for (int replay = mappedBase + 1; replay <= base; replay++) {
        applyRevision(replay);
      }
      // Reverting a snapshot also reverts its mapping tree. Preserve published branches.
      try (StorageEngineReader latest = derived.beginStorageEngineReader()) {
        for (final DerivedRevisionMapping existing : DerivedRevisionMapping.readAll(latest)) {
          existing.write(transaction.getStorageEngineWriter());
        }
      }
    }

    private boolean mirrorDeclarations(final JsonNodeTrx transaction, final JsonNodeReadOnlyTrx reader,
        final Indexes sourceIndexes, final List<IndexDef> definitions,
        final Int2ObjectOpenHashMap<ChangeLogSlab> slabs) {
      final StorageEngineWriter destination = transaction.getStorageEngineWriter();
      final Indexes target = derived.getWtxIndexController(transaction.getRevisionNumber()).getIndexes();
      boolean catalogueChanged = false;
      for (final IndexDef previous : target.getIndexDefs()) {
        if (definitions.stream().noneMatch(previous::hasSameDefinition)) {
          target.removeIndex(previous);
          pendingFolds.remove(previous.getID());
          if (pendingFolds.isEmpty()) {
            foldRequired = false;
          }
          catalogueChanged = true;
        }
      }
      for (final IndexDef definition : definitions) {
        final IndexDef projection = Objects.requireNonNull(
            sourceIndexes.getIndexDef(definition.getTemporalAggregateSpec().projectionId(), IndexType.PROJECTION));
        final IndexDef previous = target.getIndexDef(definition.getID(), IndexType.TEMPORAL_AGGREGATE);
        if (previous == null) {
          catalogueChanged = true;
          AGGREGATE.build(destination, reader, definition, sourceIndexes);
          target.add(IndexDefs.createTemporalAggregateIdxDef(projection.getProjectionRootPath(),
              definition.getTemporalAggregateSpec(), definition.getID()));
        } else {
          AGGREGATE.applySlab(destination, definition, sourceIndexes, source.getResourceConfig(),
              slabs.get(projection.getID()), (key, partCount) -> {
                pendingFolds.computeIfAbsent(definition.getID(), ignored -> new TreeSet<>(Arrays::compareUnsigned))
                            .add(key);
                foldRequired |= partCount > TemporalAggregateParts.MAX_PARTS - 24;
              });
        }
      }
      return catalogueChanged;
    }

    @SuppressWarnings("NonAtomicVolatileUpdate") // Called only by maintenance holding historyLock.
    private void recordDocumentPages(final StorageEngineWriter destination) {
      if (TemporalAggregateStorage.workDiagnosticsEnabled()) {
        long pages = 0;
        for (final PageContainer container : destination.getLog().getList()) {
          if (container.getModified() instanceof KeyValueLeafPage page && page.getIndexType() == IndexType.DOCUMENT) {
            pages++;
          }
        }
        documentPagesWritten += pages;
      }
    }

    private boolean fold() {
      if (pendingFolds.isEmpty() || writer == null) {
        return false;
      }
      processingRevision = maintained;
      final JsonNodeTrx transaction = writer;
      final Indexes indexes = derived.getWtxIndexController(transaction.getRevisionNumber()).getIndexes();
      for (final var entry : pendingFolds.int2ObjectEntrySet()) {
        final IndexDef definition = indexes.getIndexDef(entry.getIntKey(), IndexType.TEMPORAL_AGGREGATE);
        if (definition != null) {
          AGGREGATE.fold(transaction.getStorageEngineWriter(), definition, entry.getValue());
        }
      }
      try (JsonNodeReadOnlyTrx sourceReader = source.beginNodeReadOnlyTrx(maintained)) {
        final DerivedRevisionMapping previous = Objects.requireNonNull(mapping(maintained));
        final DerivedRevisionMapping mapping = DerivedRevisionMapping.of(sourceReader.getStorageEngineReader(),
            transaction.getRevisionNumber(), previous.projection());
        mapping.write(transaction.getStorageEngineWriter());
        recordDocumentPages(transaction.getStorageEngineWriter());
        yieldToCommitsInProgress();
        transaction.commit("fold src=" + maintained);
        mappings.put(maintained, mapping);
        while (mappings.size() > DerivedRevisionMapping.CACHE_CAPACITY) {
          mappings.pollFirstEntry();
        }
      }
      pendingFolds.clear();
      foldRequired = false;
      lastFoldRevision = maintained;
      return true;
    }

    @Override
    public void close() {
      lockHistory();
      try {
        closed = true;
        progress.signalAll();
        ((InternalResourceSession<?, ?>) source).removeRevisionSignal(this);
        if (writer != null) {
          // spec: TXN-706 clause 7 -- a writer that a failed cleanup or barrier ended refuses a rollback.
          ((InternalNodeTrx<?>) writer).abort();
          writer = null;
        }
      } finally {
        historyLock.unlock();
      }
    }
  }
}
