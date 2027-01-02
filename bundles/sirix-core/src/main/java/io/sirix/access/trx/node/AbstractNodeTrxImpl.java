package io.sirix.access.trx.node;

import io.sirix.utils.CommitTimestamps;

import io.sirix.utils.ReplayWorkDiagnostics;
import io.sirix.utils.Utf8;
import io.sirix.utils.WorkerTermination;
import io.sirix.cache.ShardedPageCache;
import io.sirix.diff.DiagnosticDiffMap;
import io.sirix.utils.ToStringHelper;
import io.sirix.access.DatabaseNotifications.RetirementInProgressException;
import io.sirix.access.User;
import io.sirix.access.trx.page.CommitStallTime;
import io.sirix.access.trx.node.json.InternalJsonNodeReadOnlyTrx;
import io.sirix.access.ResourceAccessScope;
import io.sirix.api.ChangeBasis;
import io.sirix.api.NodeCursor;
import io.sirix.api.NodeReadOnlyTrx;
import io.sirix.api.NodeTrx;
import io.sirix.api.PostCommitHook;
import io.sirix.api.PreCommitHook;
import io.sirix.api.StorageEngineWriter;
import io.sirix.api.WritePrecondition;
import io.sirix.axis.IncludeSelf;
import io.sirix.axis.PostOrderAxis;
import io.sirix.diff.DiffTuple;
import io.sirix.exception.CommitOutcomeUnknownException;
import io.sirix.exception.SirixException;
import io.sirix.exception.SirixIOException;
import io.sirix.exception.SirixPreconditionFailedException;
import io.sirix.exception.SirixPreconditionFailedException.Failure;
import io.sirix.exception.SirixUsageException;
import io.sirix.exception.SirixThreadedException;
import io.sirix.index.ChangeListener;
import io.sirix.index.IndexType;
import io.sirix.io.StorageType;
import io.sirix.index.Indexes;
import io.sirix.index.path.summary.PathSummaryReader;
import io.sirix.index.path.summary.PathSummaryWriter;
import io.sirix.node.SirixDeweyID;
import io.sirix.node.interfaces.DataRecord;
import io.sirix.node.interfaces.FlyweightNode;
import io.sirix.node.interfaces.Node;
import io.sirix.node.interfaces.StructNode;
import io.sirix.node.interfaces.immutable.ImmutableNode;
import io.sirix.page.UberPage;
import io.sirix.settings.Fixed;
import it.unimi.dsi.fastutil.longs.Long2LongOpenHashMap;
import it.unimi.dsi.fastutil.longs.Long2ObjectMap;
import it.unimi.dsi.fastutil.longs.Long2ObjectOpenHashMap;
import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.Semaphore;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;

import static io.sirix.utils.Preconditions.checkArgument;
import static java.nio.file.Files.deleteIfExists;
import static java.util.Objects.requireNonNull;

/**
 * Abstract implementation for {@link InternalNodeTrx}. Same-database callback lifecycle reentry
 * rejects before locks. Pre-hooks run synchronously; post notifications use the database dispatcher
 * and independent committed read views. Mutation acquisition never waits for notification delivery.
 * Writer close enters outside T and releases T before scheduler termination and atomic permit
 * release; session/database teardown owns bounded notification retirement.
 *
 * @author Joao Sousa
 */
public abstract class AbstractNodeTrxImpl<R extends NodeReadOnlyTrx & NodeCursor, W extends NodeTrx & NodeCursor, NF extends NodeFactory, N extends ImmutableNode, IN extends InternalNodeReadOnlyTrx<N>>
    implements InternalNodeTrx<W>, NodeCursor {

  private static final Logger LOGGER = LoggerFactory.getLogger(AbstractNodeTrxImpl.class);

  /** The message of a commit that no caller asked for. */
  private static final String AUTO_COMMIT = "autoCommit";

  /** Static-final branch: disabled production runs pay neither clocks nor counter updates. */
  private static final boolean HFT_TELEMETRY_ENABLED = Boolean.getBoolean("sirix.hft.telemetry");

  /** Maximum configured node count; the following mutation rotates an exact-size predecessor. */
  private final int maxNodeCount;

  /**
   * Active count threshold. Async storage-only epochs are capped independently of the configured
   * logical auto-commit threshold; other commit modes use {@link #maxNodeCount} unchanged.
   */
  private final int autoCommitNodeCountThreshold;

  /**
   * {@code true} if transaction is auto-committing (by count or by delay), {@code false} otherwise.
   * Auto-committing enables async fsync for better throughput.
   */
  private final boolean isAutoCommitting;

  /**
   * Scheduled executor service.
   */
  private final ScheduledExecutorService commitScheduler;

  /** The milliseconds between two timed commits; zero if the transaction makes none. */
  private final long timedCommitMillis;

  private final int transactionId;

  /**
   * Hash kind of Structure.
   */
  private final HashType hashType;

  /**
   * {@link InternalJsonNodeReadOnlyTrx} reference.
   */
  protected final IN nodeReadOnlyTrx;
  private final R typeSpecificTrx;

  /**
   * The resource session.
   */
  protected final InternalResourceSession<R, W> resourceSession;

  /**
   * {@link PathSummaryWriter} instance.
   */
  protected PathSummaryWriter<R> pathSummaryWriter;

  /**
   * {@link NodeFactory} to be able to create nodes.
   */
  protected NF nodeFactory;

  /**
   * Determines if a path summary should be built and kept up-to-date or not.
   */
  protected final boolean buildPathSummary;

  /**
   * Collects update operations in no particular order.
   */
  protected final Long2ObjectMap<DiffTuple> updateOperationsUnordered;

  /**
   * Held by every change, commit and close, so that a close frees nothing a change still writes to.
   * The outermost change takes it; what it calls only counts. {@code spec: TXN-506}
   */
  protected final TransactionExecutionLock lock;

  /**
   * Transaction state.
   */
  private volatile State state;

  /**
   * Whether this writer accepts nothing but its close: after a cleanup failure behind the commit
   * point, an unknown commit outcome, a truncation that left the history in doubt, or a pipelined
   * commit that failed in the background. {@code spec: TXN-307, TXN-705, TXN-707}
   */
  private volatile boolean postDurableFailureTerminal;

  /**
   * Whether this writer has told its caller that the commit outcome is unknown. A close that follows
   * such a report does not repeat it; a close without one completes and then reports.
   * {@code spec: TXN-705} clause 4
   */
  private volatile boolean commitOutcomeUnknownReported;

  private volatile @Nullable Throwable rollbackOnlyCause;

  /**
   * After commit state: keep open or close.
   */
  private final AfterCommitState afterCommitState;

  /**
   * Whether this transaction bounds its intent log with storage-only epochs; see
   * {@link #supportsStorageEpochRotation(AfterCommitState, StorageType)}.
   */
  private final boolean storageEpochRotationSupported;

  /**
   * Modification counter.
   */
  private long modificationCount;

  /**
   * Monotonic visible-state sequence used to validate transaction-local cursor fast paths. Unlike
   * {@link #modificationCount}, this value is never reset at an intermediate flush.
   */
  private long mutationSequence;

  /** The value of {@link #mutationSequence} at the last commit or rollback (QRY-814). */
  private long committedMutationSequence;

  /**
   * The newest revision when this writer was taken: only this writer has committed since (QRY-814).
   */
  private int headWhenTaken;

  /**
   * The revision the changes of this writer start from (QRY-814). An intermediate commit does not end
   * a change, so it stays; an explicit commit ends it.
   */
  private int baseRevision;

  /**
   * Monotonic sequence of changes to document order and transaction lineage.
   */
  private long structuralMutationSequence;

  @Override
  public final long getMutationSequence() {
    return mutationSequence;
  }

  @Override
  public final long getStructuralMutationSequence() {
    return structuralMutationSequence;
  }

  protected final void markStructuralMutation() {
    structuralMutationSequence++;
  }

  /**
   * One-shot marker for a cursor that was just rebound to a newly inserted document node.
   *
   * <p>
   * Streaming shredders commonly call {@code moveTo(insertedNodeKey)} immediately after an insert
   * even though the insert contract already leaves the cursor on that node. A write cursor normally
   * must resolve every move through the transaction-intent log: an async flush can replace the active
   * modified page while the frozen predecessor remains open. The marker makes only the provably safe
   * immediate self-move skippable. A subsequent mutation changes {@link #mutationSequence}; an async
   * page flush advances the transaction-log generation; a commit/revert replaces
   * {@link #storageEngineWriter}; and the type-specific transaction additionally verifies that the
   * physical cursor still has this key. The first explicit {@code moveTo} consumes the marker
   * regardless of whether it qualifies. Consuming the marker only approves reuse of the physical
   * binding; the caller must still invoke
   * {@link InternalNodeReadOnlyTrx#prepareForApprovedSelfMove()} before reporting success.
   * </p>
   */
  private long freshlyInsertedCursorNodeKey = Long.MIN_VALUE;
  private long freshlyInsertedCursorMutationSequence;
  private int freshlyInsertedCursorLogGeneration;
  @Nullable
  private StorageEngineWriter freshlyInsertedCursorWriter;

  /**
   * The storage engine writer.
   */
  protected StorageEngineWriter storageEngineWriter;

  /**
   * The {@link IndexController} used within the resource session this {@link NodeTrx} is bound to.
   */
  protected IndexController<R, W> indexController;

  /**
   * The node to revisions index (when a node has changed)
   */
  protected final RecordToRevisionsIndex nodeToRevisionsIndex;

  /**
   * Collection holding pre-commit hooks.
   */
  private final List<PreCommitHook> preCommitHooks = new ArrayList<>();

  /**
   * Collection holding post-commit hooks.
   */
  private final List<PostCommitHook> postCommitHooks = new ArrayList<>();

  /**
   * Hashes nodes.
   */
  protected AbstractNodeHashing<N, R> nodeHashing;

  /**
   * Descendant-count maintenance where no hash walk carries the counts (TXN-902). One instance for
   * the transaction's lifetime; each node-hashing instance is bound to it.
   */
  protected final DescendantCountMaintenance countMaintenance;

  /**
   * Descendant-count maintenance of the path-summary nodes (TXN-901); each path writer is bound to
   * it.
   */
  private final DescendantCountMaintenance pathCountMaintenance;

  /**
   * The transaction states.
   */
  private enum State {
    RUNNING,

    COMMITTING,

    COMMITTED,

    CLOSED
  }

  protected AbstractNodeTrxImpl(final ThreadFactory threadFactory, final HashType hashType, final IN nodeReadOnlyTrx,
      final R typeSpecificTrx, final InternalResourceSession<R, W> resourceSession,
      final AfterCommitState afterCommitState, final AbstractNodeHashing<N, R> nodeHashing,
      final PathSummaryWriter<R> pathSummaryWriter, final NF nodeFactory,
      final RecordToRevisionsIndex nodeToRevisionsIndex, final TransactionExecutionLock transactionLock,
      final Duration afterCommitDelay, final int maxNodeCount) {
    // Do not accept negative values.
    checkArgument(maxNodeCount >= 0, "Negative argument for maxNodeCount is not accepted.");
    checkArgument(!afterCommitDelay.isNegative(), "After commit delay cannot be negative");
    checkArgument(afterCommitDelay.isZero() || afterCommitDelay.toMillis() > 0,
        "After commit delay cannot be shorter than a millisecond");
    this.lock = requireNonNull(transactionLock);
    this.commitScheduler = lock.newScheduler(threadFactory);
    this.timedCommitMillis = afterCommitDelay.toMillis();
    this.hashType = hashType;
    this.nodeReadOnlyTrx = requireNonNull(nodeReadOnlyTrx);
    this.transactionId = nodeReadOnlyTrx.getId();
    this.typeSpecificTrx = typeSpecificTrx;
    this.resourceSession = requireNonNull(resourceSession);
    this.afterCommitState = requireNonNull(afterCommitState);
    this.storageEpochRotationSupported =
        supportsStorageEpochRotation(afterCommitState, resourceSession.getResourceConfig().getStorageType());
    this.nodeHashing = requireNonNull(nodeHashing);
    final boolean storesCounts = resourceSession.getResourceConfig().hasDescendantCounts();
    this.countMaintenance = DescendantCountMaintenance.forDocument(this, storesCounts, hashType);
    this.pathCountMaintenance = DescendantCountMaintenance.forPathSummary(this, storesCounts);
    this.nodeHashing.setCountMaintenance(countMaintenance);
    this.buildPathSummary = resourceSession.getResourceConfig().withPathSummary;
    this.nodeFactory = requireNonNull(nodeFactory);
    this.pathSummaryWriter = pathSummaryWriter;
    if (pathSummaryWriter != null) {
      pathSummaryWriter.setCountMaintenance(pathCountMaintenance);
    }
    this.indexController =
        resourceSession.getWtxIndexController(nodeReadOnlyTrx.getStorageEngineReader().getRevisionNumber());
    this.nodeToRevisionsIndex = requireNonNull(nodeToRevisionsIndex);

    this.updateOperationsUnordered = ReplayWorkDiagnostics.ENABLED
        ? new DiagnosticDiffMap()
        : new Long2ObjectOpenHashMap<>();

    this.storageEngineWriter = (StorageEngineWriter) nodeReadOnlyTrx.getStorageEngineReader();
    this.headWhenTaken = storageEngineWriter.getRevisionToRepresent();
    this.baseRevision = headWhenTaken;
    storageEngineWriter.setStorageEpochSpilling(
        storageEpochRotationSupported && afterCommitState != AfterCommitState.KEEP_OPEN_ASYNC_FLUSH);

    // Only auto commit by node modifications if it is more then 0.
    this.maxNodeCount = maxNodeCount;
    this.autoCommitNodeCountThreshold = autoCommitNodeCountThreshold(maxNodeCount, afterCommitState);
    this.isAutoCommitting = maxNodeCount > 0 || !afterCommitDelay.isZero();
    this.modificationCount = 0L;

    this.state = State.RUNNING;
  }

  @Override
  public final void startTimedCommits() {
    if (timedCommitMillis > 0) {
      commitScheduler.scheduleWithFixedDelay(() -> {
        try {
          runLocked(this::commitForTimer);
        } catch (final RetirementInProgressException refused) {
          LOGGER.debug("Timed commit deferred while database notifications retire");
        }
      }, timedCommitMillis, timedCommitMillis, TimeUnit.MILLISECONDS);
    }
  }

  /**
   * One tick of the timed auto-commit. The scheduler ends the schedule when a tick fails, and nobody
   * sees the exception. The failure is therefore logged, and an unknown outcome stays untold: the
   * next operation of the owner, or its close, reports it. {@code spec: TXN-705} clause 4
   */
  // An Error leaves the outcome as unreported as an exception does. The scheduler keeps what is
  // rethrown
  // to itself, so it is logged here as well.
  @SuppressWarnings({"java:S1181", "java:S2139"})
  private void commitForTimer() {
    if (isClosed() || rollbackOnlyCause != null) {
      return;
    }
    final boolean reported = commitOutcomeUnknownReported;
    final int base = baseRevision;
    try {
      commit(AUTO_COMMIT, null);
      baseRevision = base;
    } catch (final RetirementInProgressException refused) {
      throw refused;
    } catch (final RuntimeException | Error failure) {
      commitOutcomeUnknownReported = reported;
      LOGGER.error("A timed commit failed; this transaction makes no further timed commit", failure);
      throw failure;
    }
  }

  /**
   * Whether a transaction in this mode bounds its intent log with storage-only epochs on this
   * backend.
   *
   * <p>
   * A storage epoch writes the record pages the transaction can no longer change out of memory before
   * its final commit; it publishes no revision and leaves the logical transaction untouched. Without
   * it a plain write transaction holds every record page it touched until commit, so a bulk load
   * needs memory proportional to everything it has loaded. The epoch appends through the file-channel
   * writer and is therefore available exactly where {@link AfterCommitState#KEEP_OPEN_ASYNC_FLUSH} is
   * accepted: on the FILE_CHANNEL and MEMORY_MAPPED backends. Its page bound is the writer's
   * {@code isStorageEpochLogBoundaryReached()}, sized from the off-heap budget rather than the small
   * import bound of the async-flush mode. {@link AfterCommitState#KEEP_OPEN_ASYNC_COMMIT} owns its
   * own pipelined revision epochs and keeps them, except where nothing may be published:
   * {@link #isLoadStepDue()}.
   * </p>
   */
  static boolean supportsStorageEpochRotation(final AfterCommitState afterCommitState, final StorageType storageType) {
    requireNonNull(afterCommitState);
    requireNonNull(storageType);
    if (afterCommitState == AfterCommitState.KEEP_OPEN_ASYNC_COMMIT) {
      return false;
    }
    return storageType == StorageType.FILE_CHANNEL || storageType == StorageType.MEMORY_MAPPED;
  }

  /** Resolve the bounded storage-epoch threshold without changing any other commit mode. */
  static int autoCommitNodeCountThreshold(final int maxNodeCount, final AfterCommitState afterCommitState) {
    checkArgument(maxNodeCount >= 0, "Negative argument for maxNodeCount is not accepted.");
    requireNonNull(afterCommitState);
    if (afterCommitState != AfterCommitState.KEEP_OPEN_ASYNC_FLUSH) {
      return maxNodeCount;
    }
    // The async-flush epoch is a MEMORY bound on the intent log, not a commit cadence: it stays
    // armed even when the caller requested no count-based auto-commit (maxNodeCount == 0, the
    // beginNodeTrx(AfterCommitState) overload) — otherwise the log grows unbounded for the whole
    // import and its pages cannot be evicted before the final commit.
    return maxNodeCount == 0
        ? AfterCommitState.MAX_ASYNC_FLUSH_NODE_COUNT
        : Math.min(maxNodeCount, AfterCommitState.MAX_ASYNC_FLUSH_NODE_COUNT);
  }

  protected abstract W self();

  protected void assertRunning() {
    if (state != State.RUNNING) {
      // spec: TXN-705 clause 3 -- a fenced writer reports the unknown outcome, not its state.
      assertNotTerminal();
      throw new IllegalStateException("Transaction state is not running: " + state);
    }
    assertNotRollbackOnly();
  }

  @Override
  public final void markRollbackOnly(final Throwable cause) {
    resourceSession.assertNotInCommitCallback();
    rollbackOnlyCause = requireNonNull(cause);
  }

  private void assertNotRollbackOnly() {
    assertNotTerminal();
    if (rollbackOnlyCause != null) {
      throw new SirixUsageException(
          "Transaction is rollback-only after a failed atomic operation or a truncation; rollback is required: ",
          rollbackOnlyCause.toString());
    }
  }

  private void assertNotTerminal() {
    // spec: TXN-705 clause 3 -- every write is refused with the report of the first failure.
    reportUnknownCommitOutcome();
    if (postDurableFailureTerminal) {
      // spec: TXN-705 clause 3 -- a failed truncation refuses every write as well; the close, which
      // must succeed, does not come here.
      resourceSession.requireSettledHistory();
      reportBackgroundCommitFailure();
      throw new IllegalStateException("Transaction is terminal after a durable commit cleanup failure");
    }
  }

  /** Throws the report if this writer is terminal because a commit's outcome is unknown. */
  private void reportUnknownCommitOutcome() {
    if (postDurableFailureTerminal) {
      final CommitOutcomeUnknownException unknown = resourceSession.unknownCommitOutcome();
      if (unknown != null) {
        commitOutcomeUnknownReported = true;
        throw unknown;
      }
    }
  }

  /**
   * Makes this writer terminal if an unknown commit outcome fences its resource: it then refuses
   * every write and commits, retries, rolls back and forces nothing. {@code spec: TXN-705}
   *
   * @return whether the resource is fenced
   */
  private boolean terminalIfCommitOutcomeUnknown() {
    if (!resourceSession.isCommitOutcomeUnknown()) {
      return false;
    }
    postDurableFailureTerminal = true;
    state = State.COMMITTED;
    return true;
  }

  @Override
  public Optional<User> getUser() {
    return getResourceSession().getUser();
  }

  @Override
  public W setBulkInsertion(final boolean bulkInsertion) {
    nodeHashing.setBulkInsert(bulkInsertion);
    // A caller that switches bulk insertion on itself (the REST streaming shredder) inserts record
    // by record and runs no pass over its records afterwards. Hashes and counts therefore stay
    // maintained per insert while the switch is on, with or without an auto-commit threshold:
    // otherwise a transaction without one would commit zero hashes and counts (TXN-901).
    nodeHashing.setAutoCommit(bulkInsertion);
    return self();
  }

  /**
   * Get the current node.
   *
   * @return {@link Node} implementation
   */
  protected N getCurrentNode() {
    return nodeReadOnlyTrx.getCurrentNode();
  }

  /**
   * Counts without hashes, after a streaming import: stores the count of every container in the
   * subtree at the cursor, in one postorder pass, and leaves the cursor on the subtree root. The
   * records were inserted with count 0 while per-insert maintenance was switched off.
   *
   * @return the subtree's counted size: its root's count plus one
   */
  protected final long storeImportedSubtreeCounts() {
    final long rootKey = nodeReadOnlyTrx.getNodeKey();
    long size = 1;
    // Counted records seen below each container whose own turn is still to come: at most one entry
    // per level, and one map per imported subtree, so a pass that fails leaves nothing behind.
    final Long2LongOpenHashMap importedCounts = new Long2LongOpenHashMap();
    final PostOrderAxis axis = new PostOrderAxis(this, IncludeSelf.YES);
    while (axis.hasNext()) {
      final long key = axis.nextLong();
      // Children come before their parent: the entry is complete when its container is reached.
      final long count = importedCounts.remove(key);
      if (key == rootKey) {
        size = count + 1;
      } else {
        importedCounts.addTo(nodeReadOnlyTrx.getParentKey(), count + 1);
      }
      if (count != 0) {
        // Prepared for modification, the record is changed in place and serialized with its page.
        final StructNode container = storageEngineWriter.prepareRecordForModification(key, IndexType.DOCUMENT, -1);
        container.setDescendantCount(count);
        DescendantCountDiagnostics.containerCountModified(key);
        flushChangedPagesIfDue();
        // The wider count field may have moved the record inside its page: bind the cursor anew.
        nodeReadOnlyTrx.moveTo(key);
      }
    }
    moveTo(rootKey);
    return size;
  }

  @Override
  public final void beginChange() {
    lock.lock();
  }

  @Override
  public final void letWaitingGoFirst() {
    lock.letWaitingGoFirst();
  }

  @Override
  public final boolean pauseChange() {
    return lock.pause();
  }

  @Override
  public final void resumeChange() {
    lock.resume();
  }

  @Override
  public final void endChange() {
    lock.unlock();
  }

  @Override
  public void runLocked(final Runnable runnable) {
    lock.lock();
    try {
      runnable.run();
    } finally {
      lock.unlock();
    }
  }

  /**
   * An XML pending-update list owns this scope through final text normalization. The public contract
   * is defined by {@code XmlNodeTrx.beginAtomicOperation()}; the lock excludes timed publication.
   */
  public final void beginAtomicOperation() {
    lock.lock();
    try {
      nodeReadOnlyTrx.assertNotClosed();
      awaitPendingAsyncCommit();
      assertRunning();
      if (publicationScopeDepth == 0) {
        publicationScopeOwner = Thread.currentThread();
      }
      publicationScopeDepth++;
    } catch (final RuntimeException | Error failure) {
      lock.unlock();
      throw failure;
    }
  }

  @SuppressWarnings("ReferenceEquality") // Scope ownership requires the exact thread instance.
  public final void endAtomicOperation() {
    if (publicationScopeDepth == 0 || publicationScopeOwner != Thread.currentThread()) {
      throw new IllegalStateException("Publication scopes must be balanced on the owning thread");
    }
    try {
      if (--publicationScopeDepth == 0) {
        publicationScopeOwner = null;
      }
    } finally {
      lock.unlock();
    }
  }

  /**
   * {@inheritDoc}
   *
   * <p>
   * Hot path of a conditional write: the gates read two fields and the pending revision root this
   * writer already holds, and the predicates move this transaction's own cursor. No axis, no stack,
   * no boxing and no lock beyond the transaction's own; the only allocation is the exception of a
   * refused check.
   * </p>
   */
  @Override
  public final void checkPrecondition(final WritePrecondition precondition) {
    requireNonNull(precondition, "precondition");
    lock.lock();
    try {
      // Also refuses a closed writer: closing ends the running state.
      assertRunning();
      requireEvaluable(precondition);

      final long currentIncarnationId = resourceSession.getResourceConfig().getIncarnationId();
      // The writer appends at the head: the revision it writes is the head's successor.
      final int headRevision = getRevisionNumber() - 1;
      final Failure failure = evaluate(precondition, currentIncarnationId, headRevision);
      if (failure != null) {
        throw new SirixPreconditionFailedException(precondition, failure, currentIncarnationId, headRevision);
      }
    } finally {
      lock.unlock();
    }
  }

  /**
   * Refuse a precondition this resource kind cannot evaluate within the TXN-311 bound, before any
   * gate, so the refusal does not depend on the resource's state.
   *
   * @param precondition the precondition about to be evaluated
   * @throws UnsupportedOperationException if the target cannot be evaluated
   */
  protected void requireEvaluable(final WritePrecondition precondition) {}

  /**
   * Whether a record the current node owns outside the child axis was modified after
   * {@code revision}. The cursor is on the node when called and must be on it again on return.
   *
   * @param revision the token revision
   * @return {@code true} if such a record carries a later modification stamp
   */
  protected boolean ownedRecordsChangedSince(final int revision) {
    return false;
  }

  private @Nullable Failure evaluate(final WritePrecondition precondition, final long currentIncarnationId,
      final int headRevision) {
    final int revision = precondition.revision();
    if (precondition.incarnationId() != currentIncarnationId) {
      return Failure.INCARNATION_MISMATCH;
    }
    if (revision > headRevision) {
      return Failure.REVISION_AFTER_HEAD;
    }
    // FMT-209: every revision root carries the last-revert revision forward, and a revert this
    // writer has not committed yet already marked its pending root.
    if (revision < storageEngineWriter.getActualRevisionRootPage().getLastRevertRevision()) {
      return Failure.REVISION_BEFORE_LAST_REVERT;
    }
    return switch (precondition.targetKind()) {
      case RESOURCE -> resourceFailure(revision, headRevision);
      case SUBTREE -> subtreeFailure(precondition.nodeKey(), revision, headRevision);
      case INSERTION_POINT -> insertionPointFailure(precondition, revision, headRevision);
    };
  }

  private static @Nullable Failure resourceFailure(final int revision, final int headRevision) {
    return headRevision > revision
        ? Failure.TARGET_CHANGED
        : null;
  }

  private @Nullable Failure subtreeFailure(final long rootKey, final int revision, final int headRevision) {
    if (rootKey == Fixed.DOCUMENT_NODE_KEY.getStandardProperty()) {
      // The document root keeps no modification stamp (VER-206), so removing its last child would be
      // invisible to the walk below: the whole document root is the resource-level case.
      return resourceFailure(revision, headRevision);
    }
    final long savedKey = getNodeKey();
    try {
      if (!moveTo(rootKey)) {
        return Failure.TARGET_ABSENT;
      }
      // Cheaper equivalent evidence (TXN-311): no record is stamped later than the head, and a
      // writer that has not mutated holds no pending stamp, so a token at the head has nothing
      // to find below a target that exists.
      if (revision == headRevision && mutationSequence == 0L) {
        return null;
      }
      return subtreeChangedSince(rootKey, revision)
          ? Failure.TARGET_CHANGED
          : null;
    } finally {
      moveTo(savedKey);
    }
  }

  /**
   * Preorder over the subtree the cursor is on, by cursor moves alone, stopping at the first record
   * stamped after {@code revision}.
   */
  private boolean subtreeChangedSince(final long rootKey, final int revision) {
    while (true) {
      if (getLastModifiedRevisionNumber() > revision || ownedRecordsChangedSince(revision)) {
        return true;
      }
      if (hasFirstChild()) {
        moveToFirstChild();
        continue;
      }
      // Climb to the nearest record with an unvisited right sibling, never past the subtree root.
      while (true) {
        if (getNodeKey() == rootKey) {
          return false;
        }
        if (hasRightSibling()) {
          moveToRightSibling();
          break;
        }
        moveToParent();
      }
    }
  }

  private @Nullable Failure insertionPointFailure(final WritePrecondition precondition, final int revision,
      final int headRevision) {
    final long parentKey = precondition.parentKey();
    final WritePrecondition.InsertionSide side = requireNonNull(precondition.side());
    final long savedKey = getNodeKey();
    try {
      if (!moveTo(parentKey)) {
        return Failure.TARGET_ABSENT;
      }
      final long neighbourKey;
      if (side.isChildSide()) {
        if (!hasFirstChild()) {
          // Only an empty container is decided by its own stamp: becoming empty or non-empty
          // relinks its first child. The document root keeps no stamp, so it is decided as the
          // whole resource.
          return parentKey == Fixed.DOCUMENT_NODE_KEY.getStandardProperty()
              ? resourceFailure(revision, headRevision)
              : changedSince(revision);
        }
        neighbourKey = side == WritePrecondition.InsertionSide.FIRST_CHILD
            ? getFirstChildKey()
            : getLastChildKey();
      } else {
        if (!moveTo(precondition.nodeKey())) {
          return Failure.TARGET_ABSENT;
        }
        if (getParentKey() != parentKey || getLastModifiedRevisionNumber() > revision) {
          return Failure.TARGET_CHANGED;
        }
        // A missing sibling reads as the null key.
        neighbourKey = side == WritePrecondition.InsertionSide.LEFT_SIBLING
            ? getLeftSiblingKey()
            : getRightSiblingKey();
      }
      // An absent neighbour needs no evidence from a non-empty parent: the unchanged anchor's own
      // link on the insertion side proves the position is still the end of the child list.
      if (neighbourKey == Fixed.NULL_NODE_KEY.getStandardProperty()) {
        return null;
      }
      // The neighbour was read from the head's own links, so it exists and is a child of the parent.
      moveTo(neighbourKey);
      return changedSince(revision);
    } finally {
      moveTo(savedKey);
    }
  }

  private @Nullable Failure changedSince(final int revision) {
    return getLastModifiedRevisionNumber() > revision
        ? Failure.TARGET_CHANGED
        : null;
  }

  @Override
  public W commit(@Nullable final String commitMessage, @Nullable final Instant commitTimestamp) {
    resourceSession.assertNotInCommitCallback();
    nodeReadOnlyTrx.assertNotClosed();
    assertNotRollbackOnly();
    if (commitTimestamp != null && !resourceSession.getResourceConfig().customCommitTimestamps()) {
      throw new IllegalStateException("Custom commit timestamps are not enabled for the resource.");
    }
    if (commitTimestamp != null) {
      // VER-201: reject an instant that is not representable in epoch microseconds here, before any
      // commit work starts, so the writer stays usable. Primitive conversion, so no allocation.
      CommitTimestamps.toEpochMicros(commitTimestamp);
    }

    if (commitMessage != null) {
      Utf8.check(commitMessage);
    }

    // Public commit() is always a final (non-intermediate) commit.
    return commitInternal(commitMessage, commitTimestamp, false, false);
  }

  @Override
  public final void commitImported(final ImportedCommit commit) {
    requireNonNull(commit);
    if (commit.reverted()) {
      storageEngineWriter.getActualRevisionRootPage().markRevertPublished();
    }
    storageEngineWriter.adoptCommitCredentials(commit.author(), commit.message());
    commitInternal(null, commit.committed(), false, false);
  }

  /** Internal sequential coordinator entry point, with explicit pre-publication failure evidence. */
  public final void commitForCoordinator() {
    commitInternal(null, null, false, true);
  }

  /** A failure from the coordinator entry point before storage commit was entered. */
  public static final class PrePublicationCommitFailure extends SirixException {
    private static final long serialVersionUID = 1L;

    private PrePublicationCommitFailure(final Throwable cause) {
      super(cause);
    }
  }

  /** A known durable commit whose terminal writer refuses truncation before changing history. */
  public final boolean hasTerminalDurableCommit() {
    // A writer that is terminal because its commit outcome is unknown, because its commit failed in the
    // background, or because a truncation failed, has no known durable commit.
    return postDurableFailureTerminal && asyncCommitFailure == null && !resourceSession.isCommitOutcomeUnknown()
        && !resourceSession.isHistoryInDoubt();
  }

  // ==================== ASYNC COMMIT PIPELINE (KEEP_OPEN_ASYNC_COMMIT) ====================
  // Depth-1 pipeline state. Lives on the NODE transaction (not the page writer) because every
  // async-commit epoch creates a NEW page writer; the pipeline outlives each of them.

  /** One background hardening in flight at most; acquired by phase 1, released after phase 2. */
  private final Semaphore asyncCommitPermit = new Semaphore(1);

  private volatile @Nullable Throwable asyncCommitFailure;

  /** What the slot is taken by after phase 1; the last one stays until the next is handed over. */
  private volatile @Nullable BackgroundCommit backgroundCommit;

  /** One object for every commit of this writer. */
  private final Consumer<BackgroundCommit> backgroundPart = this::runBackgroundPart;

  private @Nullable Indexes pendingIndexCatalogue;

  @Nullable
  static volatile Consumer<String> asyncCommitTestHook;

  private static void notifyAsyncCommitTestHook(final String stage) {
    final Consumer<String> hook = asyncCommitTestHook;
    if (hook != null) {
      hook.accept(stage);
    }
  }

  /**
   * Drain the async-commit pipeline: wait for a pending background hardening and surface its failure.
   * Called before any synchronous commit, rollback, or close.
   */
  @Override
  // Acknowledgement is post-durable cleanup, including when a diagnostic raises an Error.
  @SuppressWarnings("java:S1181")
  public final void awaitPendingAsyncCommit() {
    resourceSession.assertNotInCommitCallback();
    lock.lock();
    try {
      acquireAsyncCommitSlot();
      asyncCommitPermit.release();
      // spec: TXN-705 clause 2 -- a normal return says that the commit is durable, so an unknown outcome
      // is reported by every wait, however often it was reported before.
      reportUnknownCommitOutcome();
      if (postDurableFailureTerminal) {
        reportBackgroundCommitFailure();
      }
      final Indexes predecessor = pendingIndexCatalogue;
      if (predecessor != null) {
        pendingIndexCatalogue = null;
        try {
          notifyAsyncCommitTestHook("before-catalogue-acknowledgement");
          indexController.getIndexes().acknowledgePersisted(predecessor);
        } catch (final RuntimeException | Error acknowledgementFailure) {
          completeCommitAfterPostDurableCleanupFailure(resourceSession.getMostRecentRevisionNumber(),
              acknowledgementFailure);
        }
      }
    } finally {
      lock.unlock();
    }
  }

  /** Tells the database that a commit is on its way to its syncs. {@code spec: TXN-620} */
  private int announceCommit() {
    return resourceSession.getNotifications().getCommitsInProgress().announce();
  }

  private void withdrawCommit(final int announcement) {
    if (announcement != BackgroundCommit.WITHDRAWN) {
      resourceSession.getNotifications().getCommitsInProgress().release(announcement);
    }
  }

  /**
   * Takes the async slot, which is free once the background part of the last pipelined commit has
   * ended. A part that no thread has started runs here; one that stands still, or whose thread has
   * ended without finishing it, is given up. If the thread of a part that was given up may still be
   * inside it, the slot stays with it, and the call ends with the error of the part.
   * {@code spec: TXN-707}
   */
  private void acquireAsyncCommitSlot() {
    if (asyncCommitPermit.tryAcquire()) {
      return;
    }
    BackgroundCommit pending = backgroundCommit;
    // Interrupts wait: neither may one that is pending close the channels under the commit, nor may one
    // end a wait whose outcome the caller has to learn.
    boolean interrupted = Thread.interrupted();
    try {
      if (pending != null && pending.claim()) {
        runBackgroundPart(pending);
      }
      final long stallNanos = CommitStallTime.nanos();
      final long lookNanos = CommitStallTime.lookNanos(stallNanos);
      BackgroundCommit.@Nullable Step step = null;
      long stepNanos = System.nanoTime();
      while (true) {
        if (pending != null && pending.isFinished()) {
          // The slot is free in a moment, or taken by the page writes of a commit on another thread.
          pending = null;
        }
        notifyAsyncCommitTestHook("slot-look");
        if (pending != null && pending.isAbandoned()) {
          // Nobody gives the slot back.
          giveUpBackgroundCommit(pending, pending.step(), "its thread has ended");
          retireAbandonedBackgroundCommit(pending);
          return;
        }
        final BackgroundCommit.@Nullable Step reached = pending == null
            ? null
            : pending.step();
        final long now = System.nanoTime();
        if (reached != step) {
          step = reached;
          stepNanos = now;
        }
        if (pending != null && pending.isGivenUp()) {
          reportBackgroundCommitFailure();
          // Nothing to report: the part has ended after all, and gives the slot back.
          continue;
        }
        if (now - stepNanos >= stallNanos) {
          final String reason = "it made no progress for " + TimeUnit.NANOSECONDS.toMillis(stallNanos) + " ms";
          if (pending == null) {
            throw new SirixIOException("Another thread commits through this transaction: " + reason);
          }
          notifyAsyncCommitTestHook("slot-give-up");
          // If the part has gone on or finished by now, the next look sees it.
          giveUpBackgroundCommit(pending, reached, reason);
          continue;
        }
        try {
          if (asyncCommitPermit.tryAcquire(lookNanos, TimeUnit.NANOSECONDS)) {
            return;
          }
        } catch (final InterruptedException _) {
          interrupted = true;
        }
      }
    } finally {
      if (interrupted) {
        Thread.currentThread().interrupt();
      }
    }
  }

  /**
   * Ends the wait for a background part, which goes on to no further step, and this writer. Nothing
   * happens if the part has left the step meanwhile.
   */
  private void giveUpBackgroundCommit(final BackgroundCommit pending, final BackgroundCommit.Step stalled,
      final String reason) {
    if (pending.isGivenUp()) {
      return;
    }
    final SirixIOException failure = new SirixIOException("The background part of the commit of revision "
        + pending.revision() + " was given up in step " + stalled + ": " + reason);
    // The part cannot pass on to its next step or finish in here, so whoever sees it given up sees why.
    // If the outcome is unknown, the call that reports it fences the resource, and so does the part if
    // it goes on; the storage writer stays open until one of them has.
    synchronized (pending) {
      if (!pending.giveUp(stalled)) {
        return;
      }
      if (stalled != BackgroundCommit.Step.DURABLE) {
        asyncCommitFailure = failure;
      }
      postDurableFailureTerminal = true;
      state = State.COMMITTED;
    }
    withdrawCommit(pending.takeAnnouncement());
    LOGGER.error("Pipelined commit given up; this transaction accepts nothing but its close.", failure);
  }

  /** Does for a thread that ended inside the background part what the part does at its end. */
  // The thread is gone and so is its slot: whatever the cleanup does, the writer has to be released.
  @SuppressWarnings("java:S1181")
  private void retireAbandonedBackgroundCommit(final BackgroundCommit pending) {
    try {
      // The marker of the commit is still there: only the hardening that has ended removes it.
      resourceSession.clearPendingRevisionRoot(pending.revision());
      closeCommittingWriter(pending);
    } catch (final RuntimeException | Error failure) {
      LOGGER.error("Cleanup after revision {}, whose background thread has ended, failed.", pending.revision(),
          failure);
    }
  }

  /**
   * Reports what became of a pipelined commit that did not end as it should: its known failure, its
   * unknown outcome, or that its publication has not ended. Returns if there is nothing to report.
   */
  private void reportBackgroundCommitFailure() {
    final BackgroundCommit pending = backgroundCommit;
    final Throwable failure = asyncCommitFailure;
    if (failure != null) {
      pendingIndexCatalogue = null;
      if (pending != null) {
        fenceIfOutcomeUnknown(pending, failure);
        if (!pending.isRunning()) {
          closeCommittingWriter(pending);
        }
      }
      reportUnknownCommitOutcome();
      throw new SirixIOException("Async commit hardening failed", failure);
    }
    if (pending != null && pending.isGivenUp() && !pending.isFinished()) {
      throw new SirixIOException("Revision " + pending.revision()
          + " is durable, but the thread that publishes it stands still or has ended; close the transaction");
    }
  }

  /**
   * Fences the resource if the pipelined commit failed between the start of its hardening and its
   * commit point and the storage writer has not done so. {@code spec: TXN-705} clause 1
   */
  private void fenceIfOutcomeUnknown(final BackgroundCommit pending, final Throwable failure) {
    if (isOutcomeUnfenced(pending)) {
      notifyAsyncCommitTestHook("before-outcome-fence");
      resourceSession.commitOutcomeUnknown(pending.revision(), pending.commitTimestampMicros(), failure);
    }
  }

  /** Whether the background part must keep this writer open. {@code spec: TXN-707} clause 5 */
  private boolean backgroundCommitNeedsOwner() {
    final BackgroundCommit pending = backgroundCommit;
    // A resource that could not be fenced would admit a writer that forces its files again.
    return pending != null && (pending.isRunning() || asyncCommitFailure != null && isOutcomeUnfenced(pending));
  }

  /** The background part, run by whichever thread has claimed it. It always gives the slot back. */
  // Whatever ends the part ends this writer; there is no caller to throw to.
  @SuppressWarnings("java:S1181")
  private void runBackgroundPart(final BackgroundCommit commit) {
    try {
      hardenAndPublish(commit);
    } catch (final Throwable failure) {
      backgroundCommitFailed(commit, failure);
    } finally {
      commit.finish();
      try {
        notifyAsyncCommitTestHook("part-finished");
      } finally {
        asyncCommitPermit.release();
      }
    }
  }

  /** Records first, without an allocation: whatever fails behind that, the writer is terminal. */
  @SuppressWarnings("java:S1181")
  private void backgroundCommitFailed(final BackgroundCommit commit, final Throwable failure) {
    // A part that was given up has its failure from the call that gave it up, and behind the commit
    // point the commit has not failed.
    if (!commit.isGivenUp() && commit.step() != BackgroundCommit.Step.DURABLE) {
      asyncCommitFailure = failure;
    }
    // spec: TXN-705 -- fence the writer at once: a mutation may come before any wait. The reason goes
    // first, so that a mutation which sees the state also sees what to report.
    postDurableFailureTerminal = true;
    state = State.COMMITTED;
    try {
      notifyAsyncCommitTestHook("failure-recorded");
      fenceIfOutcomeUnknown(commit, failure);
      // An unknown outcome kept it open up to the fence.
      closeCommittingWriter(commit);
    } catch (final Throwable fenceFailure) {
      // The next call that reports the failure tries again; until then no close releases the writer.
      ShardedPageCache.retainCleanupFailure(failure, fenceFailure);
    }
  }

  /**
   * Pipelined intermediate commit: phase 1 (page writes) inline, phase 2 (durability barriers) in the
   * background; the transaction immediately continues on a successor epoch based on the pending uber
   * page. Readers see the revision when the background hardening publishes it.
   */
  // Keep staged ownership and first-failure handling explicit; cleanup must also run after Error.
  @SuppressWarnings("java:S1181")
  private void asyncCommitInternal(final String commitMessage) {
    resourceSession.assertNotInCommitCallback();
    runCommit(() -> {
      nodeReadOnlyTrx.assertNotClosed();
      assertNotRollbackOnly();
      if (publicationScopeDepth != 0) {
        throw new SirixUsageException("Commit is not allowed during an atomic operation.");
      }
      final var preCommitRevision = getRevisionNumber();

      ResourceAccessScope.commitBegins();
      state = State.COMMITTING;

      final Runnable publishUpdateDiffs;
      final List<PostCommitHook> committingHooks;
      int announcement = BackgroundCommit.WITHDRAWN;
      try {
        notifyAsyncCommitTestHook("attempt");
        notifyAsyncCommitTestHook("predecessor-wait");
        awaitPendingAsyncCommit();
        assertNotTerminal();
        applyCollectedCounts();
        if (pathSummaryWriter != null) {
          pathSummaryWriter.flushPendingStats();
        }
        invokePreCommitHooks();
        announcement = announceCommit();

        // Apply commit-time index maintenance (incremental projection
        // updates) while index writes can still ride this commit.
        indexController.applyPendingIndexMaintenance();

        // Drain any pending async flush of THIS writer before serializing.
        storageEngineWriter.awaitPendingAsyncFlush();

        // Freeze presentation data while the committing writer still owns readable pages. Page
        // serialization retires those buffers. Publish the immutable cache only after hardening.
        publishUpdateDiffs = prepareAsyncUpdateDiffs(preCommitRevision);
        committingHooks = List.copyOf(postCommitHooks);
        acquireAsyncCommitSlot();
      } catch (final RuntimeException | Error e) {
        withdrawCommit(announcement);
        resumeAfterKnownFailure();
        throw e;
      }

      final StorageEngineWriter committingWriter = storageEngineWriter;
      final Indexes committingCatalogue = indexController.getIndexes();
      final UberPage pendingUberPage;
      final BackgroundCommit commit;
      try {
        pendingUberPage = committingWriter.commitWritePages(commitMessage, null, true);
        commit = new BackgroundCommit(backgroundPart, committingWriter, pendingUberPage,
            committingWriter.getActualRevisionRootPage().getRevisionTimestampMicros(), announcement, publishUpdateDiffs,
            committingHooks);
      } catch (final RuntimeException | Error e) {
        withdrawCommit(announcement);
        asyncCommitPermit.release();
        // Nothing is durable yet — keep the transaction usable, mirroring commitInternal.
        resumeAfterKnownFailure();
        throw e;
      }

      // Phase 1 succeeded: the epoch will become durable (or the pipeline poisons the trx).
      // Expose the pending revision root so the successor epoch (the only reader that can reach
      // the unpublished revision) resolves it from memory.
      backgroundCommit = commit;
      try {
        resourceSession.putPendingRevisionRoot(pendingUberPage.getRevisionNumber(),
            committingWriter.getActualRevisionRootPage());
        modificationCount = 0L;
        committedMutationSequence = mutationSequence;
        clearUpdateDiffsAfterAsyncCommit();
        reInstantiate(getId(), pendingUberPage.getRevisionNumber(), pendingUberPage);
        pendingIndexCatalogue = committingCatalogue;
        state = State.RUNNING;
      } catch (final RuntimeException | Error failure) {
        hardenAfterForegroundFailure(commit, failure);
        return;
      }

      try {
        notifyAsyncCommitTestHook("before-submission");
        CompletableFuture.runAsync(commit);
      } catch (final RuntimeException | Error failure) {
        hardenAfterForegroundFailure(commit, failure);
      }
    });
  }

  /**
   * After a failure in front of the commit point the transaction goes on, unless it is terminal: an
   * earlier pipelined commit failed, or a durability barrier did. {@code spec: TXN-305, TXN-705}
   */
  private void resumeAfterKnownFailure() {
    state = postDurableFailureTerminal
        ? State.COMMITTED
        : State.RUNNING;
    terminalIfCommitOutcomeUnknown();
  }

  // Retain Error until independent cleanup/worker fencing is complete, then propagate it.
  @SuppressWarnings("java:S1181")
  private void hardenAfterForegroundFailure(final BackgroundCommit commit, final Throwable failure) {
    if (commit.claim()) {
      try {
        hardenAndPublish(commit);
      } catch (final RuntimeException | Error hardeningFailure) {
        backgroundCommitFailed(commit, hardeningFailure);
        if (terminalIfCommitOutcomeUnknown()) {
          // spec: TXN-705 clause 2 -- the unknown outcome is what the caller must learn, whatever kind of
          // failure it has; the foreground failure that led here rides along.
          final CommitOutcomeUnknownException unknown = requireNonNull(resourceSession.unknownCommitOutcome());
          commitOutcomeUnknownReported = true;
          unknown.addSuppressed(failure);
          throw unknown;
        }
        ShardedPageCache.retainCleanupFailure(failure, hardeningFailure);
        asyncCommitFailure = failure;
        ShardedPageCache.rethrowCleanupFailure(failure);
      } finally {
        commit.finish();
        asyncCommitPermit.release();
        state = State.COMMITTED;
      }
    } else {
      // The executor reported a failure and ran the part all the same: it runs once, and its outcome
      // counts.
      try {
        awaitPendingAsyncCommit();
      } catch (final RuntimeException | Error backgroundFailure) {
        ShardedPageCache.retainCleanupFailure(backgroundFailure, failure);
        throw backgroundFailure;
      }
    }
    modificationCount = 0L;
    completeCommitAfterPostDurableCleanupFailure(commit.revision(), failure);
  }

  /**
   * Phase 2 + publication: harden the pending revision, make it visible to readers, and close the
   * superseded page transaction (releasing its writer channels).
   */
  // Keep retirement inside writer ownership and preserve the first failure, including Error.
  @SuppressWarnings("java:S1181")
  private void hardenAndPublish(final BackgroundCommit commit) {
    final StorageEngineWriter committingWriter = requireNonNull(commit.committingWriter());
    final UberPage pendingUberPage = commit.pendingUberPage();
    final Runnable publishUpdateDiffs = commit.publishUpdateDiffs();
    final List<PostCommitHook> hooks = commit.hooks();
    boolean durable = false;
    Throwable failure = null;
    try {
      try {
        notifyAsyncCommitTestHook("before-harden");
        requireNotGivenUp(commit.startHardening(), commit);
        notifyAsyncCommitTestHook("hardening-started");
        committingWriter.hardenCommit(pendingUberPage, true);
      } finally {
        withdrawCommit(commit.takeAnnouncement());
      }
      notifyAsyncCommitTestHook("hardened");
      requireNotGivenUp(commit.reachCommitPoint(), commit);
      durable = true;
      failure = committingWriter.postCommitCleanupFailure();
      resourceSession.setLastCommittedUberPage(pendingUberPage);
      notifyAsyncCommitTestHook("after-publication");
      enqueuePostCommitHooks(hooks, pendingUberPage.getRevisionNumber());
    } catch (final Throwable hardeningFailure) {
      failure = ShardedPageCache.retainCleanupFailure(failure, hardeningFailure);
    }
    try {
      notifyAsyncCommitTestHook("before-pending-root-cleanup");
      resourceSession.clearPendingRevisionRoot(pendingUberPage.getRevisionNumber());
    } catch (final Throwable cleanupFailure) {
      failure = ShardedPageCache.retainCleanupFailure(failure, cleanupFailure);
    }
    try {
      // If the outcome is unknown, this waits for the fence; see backgroundCommitFailed.
      closeCommittingWriter(commit);
    } catch (final Throwable cleanupFailure) {
      failure = ShardedPageCache.retainCleanupFailure(failure, cleanupFailure);
    }
    if (durable) {
      if (failure != null) {
        completeCommitAfterPostDurableCleanupFailure(pendingUberPage.getRevisionNumber(), failure);
        return;
      }
    } else {
      try {
        resourceSession.requireCommitRecovery();
      } catch (final Throwable markerFailure) {
        ShardedPageCache.retainCleanupFailure(failure, markerFailure);
      }
      ShardedPageCache.rethrowCleanupFailure(failure);
    }
    if (publishUpdateDiffs != null) {
      try {
        notifyAsyncCommitTestHook("before-diff-publication");
        publishUpdateDiffs.run();
      } catch (final Throwable diffFailure) {
        completeCommitAfterPostDurableCleanupFailure(pendingUberPage.getRevisionNumber(), diffFailure);
      }
    }
  }

  /**
   * Closes the storage writer of a pipelined commit once. Its close publishes the revision that the
   * beacons name, unless the resource is fenced: the writer of a commit whose outcome is unknown
   * stays open until the resource is.
   */
  private void closeCommittingWriter(final BackgroundCommit commit) {
    if (!isOutcomeUnfenced(commit)) {
      final StorageEngineWriter writer = commit.takeCommittingWriter();
      if (writer != null) {
        writer.close();
      }
    }
  }

  /** Whether the pipelined commit ended between the start of its hardening and its commit point. */
  private boolean isOutcomeUnfenced(final BackgroundCommit commit) {
    return commit.step() == BackgroundCommit.Step.HARDENING && !resourceSession.isCommitOutcomeUnknown();
  }

  private static void requireNotGivenUp(final boolean goesOn, final BackgroundCommit commit) {
    if (!goesOn) {
      throw new IllegalStateException("The commit of revision " + commit.revision() + " was given up");
    }
  }

  private @Nullable Runnable prepareAsyncUpdateDiffs(final int revision) {
    if (!resourceSession.getResourceConfig().storeDiffs()) {
      return null;
    }
    try {
      return prepareUpdateDiffsForAsyncCommit(revision);
    } catch (final RuntimeException | Error failure) {
      LOGGER.error("Update-diff preparation failed for pipelined revision {} — the diff file is missing.", revision,
          failure);
      return null;
    }
  }

  /** Borrow the frozen epoch now; return a publication action owning only immutable cache data. */
  protected @Nullable Runnable prepareUpdateDiffsForAsyncCommit(final int revision) {
    return null;
  }

  /** Retire per-epoch cache bookkeeping only after phase 1 succeeds, preserving retry on failure. */
  protected void clearUpdateDiffsAfterAsyncCommit() {}

  /**
   * Internal commit implementation shared by explicit commit() and intermediate auto-commit.
   *
   * @param commitMessage optional commit message
   * @param commitTimestamp optional commit timestamp
   * @param isIntermediateCommit if true, this is an intermediate auto-commit during bulk insert
   * @param coordinator whether to report proven pre-publication failures to the internal facade
   * @return this transaction for chaining
   */
  // Keep staged ownership and first-failure handling explicit; cleanup must also run after Error. Not
  // split: the steps have one order, and this runs for every commit.
  @SuppressWarnings({"java:S1181", "java:S3776"})
  private W commitInternal(@Nullable final String commitMessage, @Nullable final Instant commitTimestamp,
      final boolean isIntermediateCommit, final boolean coordinator) {
    resourceSession.assertNotInCommitCallback();
    runCommit(() -> {
      final int preCommitRevision;
      try {
        // Reading the cached revision also checks that the transaction is open.
        preCommitRevision = nodeReadOnlyTrx.getRevisionNumber();
        assertNotRollbackOnly();
        if (publicationScopeDepth != 0) {
          throw new SirixUsageException("Commit is not allowed during an atomic operation.");
        }
      } catch (final RuntimeException | Error failure) {
        if (coordinator) {
          throw new PrePublicationCommitFailure(failure);
        }
        throw failure;
      }

      // Drain the async-commit pipeline first: the synchronous commit below must build on a
      // hardened predecessor (and a poisoned pipeline must fail loudly, not commit on top of a
      // lost revision).
      awaitPendingAsyncCommit();
      assertNotTerminal();

      ResourceAccessScope.commitBegins();
      state = State.COMMITTING;

      final UberPage uberPage;
      boolean storageCommitStarted = false;
      int announcement = BackgroundCommit.WITHDRAWN;
      try {
        // Flush deferred PathSummary statistics into real PathNodes before
        // commit. Each recordValue() call during the transaction buffered its
        // delta in PathSummaryWriter.pendingStats rather than paying a
        // prepareRecordForModification COW per insert; applying them all here
        // reduces per-shred PathSummary COW traffic by several orders of
        // magnitude on analytical workloads.
        applyCollectedCounts();
        if (pathSummaryWriter != null) {
          pathSummaryWriter.flushPendingStats();
        }

        // Execute pre-commit hooks.
        invokePreCommitHooks();
        announcement = announceCommit();

        // Apply commit-time index maintenance (incremental projection
        // updates) while index writes can still ride this commit. A final
        // commit additionally closes any load-time index build: it is the
        // only signal the transaction gives that no more records follow.
        indexController.applyPendingIndexMaintenance(!isIntermediateCommit);

        // Await any pending async background flush before sync commit
        storageEngineWriter.awaitPendingAsyncFlush();

        storageCommitStarted = true;
        uberPage = storageEngineWriter.commit(commitMessage, commitTimestamp, isAutoCommitting, isIntermediateCommit);
      } catch (final RuntimeException | Error e) {
        // Hardening did not acknowledge durability.
        if (terminalIfCommitOutcomeUnknown()) {
          // spec: TXN-705 -- the outcome is unknown: this writer is terminal instead of RUNNING, so
          // the commit cannot be retried and a rollback cannot truncate or force the files.
          throw e;
        }
        // A known failure before the commit point (TXN-305). Preserve dirty accounting so close
        // cannot silently discard work (#1061). RUNNING alone does not establish safe reuse after a
        // late storage failure; see the TXN-305 implementation gap.
        state = State.RUNNING;
        if (coordinator && !storageCommitStarted) {
          throw new PrePublicationCommitFailure(e);
        }
        throw e;
      } finally {
        withdrawCommit(announcement);
      }

      // The revision is durable from this point on. Clear the dirty counter only now: resetting
      // it before the storage commit let a failed commit followed by close() silently discard
      // uncommitted work (close() only refuses when modificationCount > 0).
      modificationCount = 0L;
      committedMutationSequence = mutationSequence;
      if (!isIntermediateCommit) {
        baseRevision = uberPage.getRevisionNumber();
      }
      ResourceAccessScope.saved(this);

      // A cleanup step AFTER the commit point may have failed. Revision N exists, so the caller is
      // told the truth — the commit succeeded — and this writer goes terminal instead of back to
      // RUNNING, so the same change cannot be retried into a second revision (#1380). spec: TXN-307
      Throwable postDurableCleanupFailure = null;
      try {
        postDurableCleanupFailure = storageEngineWriter.postCommitCleanupFailure();
        // Remember successfully committed uber page in resource session.
        resourceSession.setLastCommittedUberPage(uberPage);
        notifyAsyncCommitTestHook("after-publication");
        enqueuePostCommitHooks(postCommitHooks, uberPage.getRevisionNumber());
        if (postDurableCleanupFailure != null) {
          completeCommitAfterPostDurableCleanupFailure(uberPage.getRevisionNumber(), postDurableCleanupFailure);
          return;
        }

        if (resourceSession.getResourceConfig().storeDiffs()) {
          notifyAsyncCommitTestHook("before-diff-publication");
          serializeUpdateDiffs(preCommitRevision);
        }

        // Reinstantiate everything.
        if (afterCommitState == AfterCommitState.KEEP_OPEN || afterCommitState == AfterCommitState.KEEP_OPEN_ASYNC_FLUSH
            || afterCommitState == AfterCommitState.KEEP_OPEN_ASYNC_COMMIT) {
          // Use the newly committed revision number, not the pre-commit revision.
          // After commit, uberPage represents the new revision, and we need to
          // create a page transaction that will prepare the NEXT revision.
          final int newlyCommittedRevision = uberPage.getRevisionNumber();
          reInstantiate(getId(), newlyCommittedRevision);
          state = State.RUNNING;
        } else {
          state = State.COMMITTED;
        }
      } catch (final RuntimeException | Error e) {
        completeCommitAfterPostDurableCleanupFailure(uberPage.getRevisionNumber(),
            requireNonNull(ShardedPageCache.retainCleanupFailure(postDurableCleanupFailure, e)));
      }
    });

    return self();
  }

  // Terminal bookkeeping must complete after an Error too; none of it may undo a known success.
  @SuppressWarnings("java:S1181")
  private void completeCommitAfterPostDurableCleanupFailure(final int revision, final Throwable cleanupFailure) {
    postDurableFailureTerminal = true;
    state = State.COMMITTED;
    try {
      resourceSession.requireCommitRecovery();
    } catch (final RuntimeException | Error markerFailure) {
      ShardedPageCache.retainCleanupFailure(cleanupFailure, markerFailure);
    }
    try {
      LOGGER.error("Revision {} is durably committed, but post-commit cleanup failed.", revision, cleanupFailure);
    } catch (final RuntimeException | Error loggingFailure) {
      ShardedPageCache.retainCleanupFailure(cleanupFailure, loggingFailure);
    }
  }

  /**
   * Depth of nested compound structural operations (move, replace, …). While > 0, count-based
   * intermediate auto-commits are suppressed: compound operations internally call public mutators
   * (each running {@link #checkAccessAndCommit()}), and an auto-commit firing between the internal
   * steps would durably persist a structurally inconsistent tree — e.g. a moved subtree already
   * detached from its old position but not yet re-attached (#1062). The counter keeps growing, so the
   * deferred auto-commit fires at the next eligible top-level mutation once the tree is consistent
   * again and any enclosing publication scope has ended. Guarded by the transaction lock like all
   * mutations; no extra synchronization needed.
   */
  private int compoundOperationDepth;

  private int publicationScopeDepth;

  private @Nullable Thread publicationScopeOwner;

  /** Import epochs must own a clean writer so failure cannot discard unrelated mutations. */
  protected final void requireCleanImportEpoch() {
    nodeReadOnlyTrx.assertNotClosed();
    assertRunning();
    if (modificationCount != 0 || compoundOperationDepth != 0 || publicationScopeDepth != 0) {
      throw new IllegalStateException("Identity import requires a clean transaction epoch");
    }
  }

  /**
   * Mark the start of a compound structural operation. Must be balanced with
   * {@link #endCompoundOperation()} in a {@code finally} block so an exception mid-operation cannot
   * leave auto-commits suppressed forever.
   */
  protected final void beginCompoundOperation() {
    compoundOperationDepth++;
    beginCountedOperation();
  }

  /** Mark the end of a compound structural operation (see {@link #beginCompoundOperation()}). */
  protected final void endCompoundOperation() {
    assert compoundOperationDepth > 0 : "unbalanced endCompoundOperation()";
    compoundOperationDepth--;
    endCountedOperation();
  }

  /**
   * Whether a subtree import must maintain hashes and counts per inserted record instead of in one
   * pass after the shredder. Every auto-commit boundary must hold exact hashes and counts: a pass
   * after the shredder cannot repair an intermediate revision that is already published. The same
   * holds inside a bulk mode the caller switched on (see {@link #setBulkInsertion(boolean)}), which
   * inserts record by record and runs no pass afterwards. Both import paths ask here, so the rule has
   * one definition for JSON and XML (TXN-901, TXN-902).
   *
   * @return {@code true} if this transaction commits on its own, by modification count or by time, or
   *         its hashing was switched into a caller-driven bulk mode
   */
  protected final boolean maintainsPerInsert() {
    return isAutoCommitting || nodeHashing.isAutoCommit();
  }

  /**
   * Opens a count bracket: the count deltas of the steps up to the matching
   * {@link #endCountedOperation()} are applied together, once per document container and once per
   * path-summary node whose net count changes (TXN-901, TXN-902). Brackets nest.
   */
  protected final void beginCountedOperation() {
    countMaintenance.begin();
    pathCountMaintenance.begin();
  }

  /**
   * Closes a count bracket and, if it is the outermost one, stores the collected counts. An operation
   * that opens its bracket after its last refusal closes it on its normal path only: a failure inside
   * leaves the operation half done, and the rollback that has to follow discards the bracket.
   */
  protected final void endCountedOperation() {
    countMaintenance.end(storageEngineWriter);
    pathCountMaintenance.end(storageEngineWriter);
  }

  /** A commit inside an open count bracket publishes exact counts: apply what was collected. */
  private void applyCollectedCounts() {
    countMaintenance.applyCollected(storageEngineWriter);
    pathCountMaintenance.applyCollected(storageEngineWriter);
  }

  /** Check admission before preflight reads any of the writer's mutable state. */
  protected final void checkMutationAccess() {
    nodeReadOnlyTrx.assertNotClosed();
    assertRunning();
  }

  /** Rotate and count only after admission and all refusal checks have succeeded. */
  protected final void accountMutation() {
    // Rotate the completed epoch before accounting for the mutation that is about to run. Doing
    // this after incrementing loses that mutation when commit/reset clears modificationCount and
    // lets every successor epoch contain maxNodeCount + 1 actual mutations.
    if (shouldRotateIntermediateEpoch()) {
      rotateIntermediateEpoch();
    }
    mutationSequence++;
    modificationCount++;
  }

  /** Check write access and account for a mutation with no intervening preflight. */
  protected void checkAccessAndCommit() {
    checkMutationAccess();
    accountMutation();
  }

  /** A shredder has already established that its writer is open and running. */
  protected final void checkAccessAndCommitBulk() {
    assertNotRollbackOnly();
    accountMutation();
  }

  /**
   * Keeps the intent log within its bound during the pass that stores the counts and hashes of an
   * import. That pass changes nearly every page of the import once more without a mutation of its
   * own, so {@link #accountMutation()} never sees it. It asks here after each container it stored,
   * when it holds no record of a page. Nothing is published: the pass runs only where no intermediate
   * commit can fall due ({@link #maintainsPerInsert()}).
   *
   * <p>
   * {@code spec: TXN-709}
   * </p>
   */
  protected final void flushChangedPagesIfDue() {
    if (compoundOperationDepth == 0) {
      flushChangedPagesInOperationIfDue();
    }
  }

  /**
   * Keeps the intent log within its bound while the descendants of one subtree are removed. The
   * removal asks here before each of them, with the cursor on it. It is one operation, so no commit
   * can fall in between, also inside of a compound operation: a flush publishes nothing. Records read
   * before may have lost their frame: the caller MUST read the removed root again after its last
   * call.
   *
   * <p>
   * The creation of an index asks as well, before it goes on in the document and after each node of
   * the new index that is complete, also where a bulk load builds it.
   * </p>
   *
   * <p>
   * {@code spec: TXN-309, TXN-710, TXN-711}
   * </p>
   */
  @Override
  public final void flushChangedPagesInOperationIfDue() {
    final boolean asyncFlush = afterCommitState == AfterCommitState.KEEP_OPEN_ASYNC_FLUSH;
    if (asyncFlush
        ? storageEngineWriter.isAsyncFlushLogBoundaryReached()
        : isStorageEpochDue() || isLoadStepDue()) {
      flushIntermediateAsyncEpoch(asyncFlush);
    }
  }

  /**
   * Bulk-assembly epoch driver: account a whole completed record's mutations in one call and rotate
   * the intermediate epoch under EXACTLY the same predicate the per-insert path uses — same count
   * threshold, same TIL page-work boundary, same flush dispatch. The assembler computes its pointers
   * from a stack instead of per-insert bookkeeping, so it accounts at record boundaries; the only
   * semantic difference to the cursor path is that rotation happens AFTER accounting the
   * just-completed record, so an epoch may exceed the threshold by at most one record's node count
   * (records are orders of magnitude smaller than an epoch).
   *
   * @param mutations completed node creations since the previous call; must be positive
   */
  protected final void bulkAccountMutations(final int mutations) {
    if (mutations <= 0) {
      throw new IllegalArgumentException("mutations must be positive: " + mutations);
    }
    assertNotRollbackOnly();
    mutationSequence += mutations;
    modificationCount += mutations;
    if (shouldRotateIntermediateEpoch()) {
      rotateIntermediateEpoch();
    }
  }

  /**
   * Admission for insertion preflight. The subtree shredder already established that the writer is
   * open and running; the per-node insert still checks the terminal and rollback-only states.
   */
  protected final void checkMutationAccessForInsert() {
    if (nodeHashing.isBulkInsert()) {
      assertNotRollbackOnly();
    } else {
      checkMutationAccess();
    }
  }

  /**
   * Position the cursor on the document node created by the current insertion.
   *
   * <p>
   * The node factory's allocation is still the writer's most recent document allocation at this
   * point: insertion preflight ran before creation, while linkage and hash maintenance do not
   * allocate another document node. The internal cursor can therefore bind its own singleton from
   * that exact page slot and avoid a redundant TIL page resolution. Any violated guard takes the
   * ordinary TIL-aware move path.
   * </p>
   */
  protected final void moveToJustInsertedNode(final long nodeKey) {
    if (!nodeReadOnlyTrx.tryMoveToLastAllocatedDocumentNode(storageEngineWriter, nodeKey)) {
      nodeReadOnlyTrx.moveTo(nodeKey);
    }
  }

  /**
   * Mark that a successful insert has left the physical cursor on {@code nodeKey}.
   *
   * <p>
   * The marker is deliberately transaction-local and allocation-free. It does not relax the general
   * rule that write-cursor moves must consult the transaction-intent log.
   * </p>
   */
  protected final void markFreshlyInsertedCursor(final long nodeKey) {
    assert nodeKey >= 0 : "inserted document node keys must be non-negative";
    assert nodeReadOnlyTrx.getNodeKey() == nodeKey : "insert must leave the cursor on the new node";
    freshlyInsertedCursorNodeKey = nodeKey;
    freshlyInsertedCursorMutationSequence = mutationSequence;
    freshlyInsertedCursorLogGeneration = storageEngineWriter.getLog().getCurrentGeneration();
    freshlyInsertedCursorWriter = storageEngineWriter;
  }

  /**
   * Consume and validate the one-shot freshly-inserted cursor marker.
   *
   * <p>
   * A {@code true} result approves skipping only the physical node rebind. The caller remains
   * responsible for applying the normal logical cursor-move side effects through
   * {@link InternalNodeReadOnlyTrx#prepareForApprovedSelfMove()} before returning to its caller.
   * </p>
   *
   * @return {@code true} only when {@code nodeKey} is an immediate self-move in the same mutation
   *         epoch and on the same storage writer
   */
  protected final boolean consumeFreshlyInsertedSelfMove(final long nodeKey) {
    final long markedNodeKey = freshlyInsertedCursorNodeKey;
    final long markedMutationSequence = freshlyInsertedCursorMutationSequence;
    final int markedLogGeneration = freshlyInsertedCursorLogGeneration;
    final StorageEngineWriter markedWriter = freshlyInsertedCursorWriter;

    // Every explicit move consumes the marker. A later move must take the normal TIL-aware path.
    freshlyInsertedCursorNodeKey = Long.MIN_VALUE;
    freshlyInsertedCursorWriter = null;

    return nodeKey == markedNodeKey && mutationSequence == markedMutationSequence && storageEngineWriter == markedWriter
        && storageEngineWriter.getLog().getCurrentGeneration() == markedLogGeneration
        && nodeReadOnlyTrx.getNodeKey() == nodeKey;
  }

  protected final void persistUpdatedRecord(final Node record) {
    NodeRevisions.stamp(record, storageEngineWriter.getRevisionNumber());
    installRecord(record);
  }

  protected final void installRecord(final DataRecord record) {
    if (record instanceof FlyweightNode fn && fn.isWriteSingleton() && fn.getOwnerPage() != null) {
      return; // Bound write singleton — mutations already on heap via inlined setters
    }
    // Ensure the mutated record is stored in the TIL's modified page.
    // For records obtained via prepareRecordForModification(), the page is already
    // in the TIL and the record is in records[] — this is a safe (redundant) setRecord.
    // For records obtained via nodeReadOnlyTrx.getCurrentNode() (e.g., setName/setValue),
    // this ensures the page enters the TIL and the record gets into records[].
    storageEngineWriter.persistRecord(record, IndexType.DOCUMENT, -1);
  }

  /** Test the epoch bounds only at a compound-operation-safe mutation boundary. */
  private boolean shouldRotateIntermediateEpoch() {
    if (compoundOperationDepth != 0) {
      return false;
    }
    if (afterCommitState == AfterCommitState.KEEP_OPEN_ASYNC_FLUSH) {
      // Storage-epoch bounds arm regardless of maxNodeCount: they bound intent-log memory,
      // which grows whether or not the caller asked for count-based auto-commit.
      return modificationCount >= autoCommitNodeCountThreshold || storageEngineWriter.isAsyncFlushLogBoundaryReached();
    }
    return isCountBasedCommitDue() || isStorageEpochDue() || isLoadStepDue();
  }

  /** A count-based auto-commit publishes a revision, so it never splits a publication scope. */
  private boolean isCountBasedCommitDue() {
    return publicationScopeDepth == 0 && maxNodeCount > 0 && modificationCount >= autoCommitNodeCountThreshold;
  }

  /**
   * Whether {@link #accountMutation()} commits a revision before the mutation that is about to run,
   * asked outside of a compound operation. The async-flush mode counts mutations to its next flush,
   * which publishes nothing.
   */
  protected final boolean isCommitDueBeforeMutation() {
    return afterCommitState != AfterCommitState.KEEP_OPEN_ASYNC_FLUSH && isCountBasedCommitDue();
  }

  /**
   * The live intent log has reached its page bound. A storage epoch publishes nothing, so it is due
   * inside a publication scope as well; that is the same rule the async-flush mode already follows.
   */
  private boolean isStorageEpochDue() {
    return storageEpochRotationSupported && storageEngineWriter.isStorageEpochLogBoundaryReached();
  }

  /**
   * The pipelined mode bounds its log by revisions, and a publication scope, a bulk load for one,
   * allows none. In a scope it therefore writes its pages as the async-flush mode does. No commit is
   * in the pipeline then: {@link #beginAtomicOperation()} waited for it. {@code spec: TXN-309}
   */
  private boolean isLoadStepDue() {
    return publicationScopeDepth != 0 && afterCommitState == AfterCommitState.KEEP_OPEN_ASYNC_COMMIT
        && storageEngineWriter.isStorageEpochLogBoundaryReached();
  }

  /** Dispatch the rotation {@link #shouldRotateIntermediateEpoch()} found due. */
  private void rotateIntermediateEpoch() {
    if (afterCommitState == AfterCommitState.KEEP_OPEN_ASYNC_FLUSH) {
      flushIntermediateAsyncEpoch(true);
    } else if (isCountBasedCommitDue()) {
      if (afterCommitState == AfterCommitState.KEEP_OPEN_ASYNC_COMMIT) {
        asyncCommitInternal(AUTO_COMMIT);
      } else {
        LOGGER.debug(
            "AUTO-COMMIT triggered: modificationCount=" + modificationCount + ", maxNodeCount=" + maxNodeCount);
        commitInternal(AUTO_COMMIT, null, true, false);
        LOGGER.debug("AUTO-COMMIT completed");
      }
    } else {
      // A plain transaction keeps its mutation count: it still drives the count-based commit.
      flushIntermediateAsyncEpoch(false);
    }
    assertNotTerminal();
  }

  /**
   * Rotate one bounded intermediate storage epoch: write the live intent log out in the background
   * and continue the logical transaction on a fresh generation.
   *
   * @param resetModificationCount {@code true} in the async-flush mode, whose epoch also counts
   *        mutations; {@code false} for a plain transaction, whose count drives its own auto-commit
   */
  private void flushIntermediateAsyncEpoch(final boolean resetModificationCount) {
    final long started = HFT_TELEMETRY_ENABLED
        ? System.nanoTime()
        : 0L;
    try {
      // A plain transaction spills; the other two modes write into the data file.
      final boolean spills =
          storageEpochRotationSupported && afterCommitState != AfterCommitState.KEEP_OPEN_ASYNC_FLUSH;
      // An import collects its count deltas in one bracket. Store what this epoch collected while its
      // records are still in the intent log: left to the end of the import, the collected deltas grow
      // with the import and every container is read back from storage to store its count (TXN-907).
      applyCollectedCounts();
      if (!spills) {
        // The async-flush import mode streams its index maintenance per epoch (a projection bulk load
        // drains the records it has closed so far; incremental maintenance publishes its dirty set)
        // so that neither the dirty bookkeeping nor the bulk-load row builder grows with the load.
        indexController.notifyBeforePageFlush();
      } else {
        // A storage-only epoch of a plain transaction leaves index maintenance at the commit, where
        // main runs it; listeners only capture the records that maintenance will re-read, while their
        // pages are still in the intent log. Running the whole pass per epoch would move its work
        // onto the applying thread and rewrite the open projection units once per epoch.
        indexController.notifyBeforeStorageEpoch();
      }
      if (!spills) {
        storageEngineWriter.asyncFlush();
      } else {
        storageEngineWriter.asyncFlushStorageEpoch();
      }
      // The rotation retired the previously frozen snapshot: its pages are on disk and their frames
      // are released. The cursor may still be bound to one of them (the mutation that is about to run
      // was positioned before this check), so re-resolve it before anything reads through it.
      nodeReadOnlyTrx.rebindAfterStorageEpochRotation();

      // Keep failure semantics unchanged: the dirty counter is not reset if index maintenance or the
      // async rotation throws.
      if (resetModificationCount) {
        modificationCount = 0;
      }
      // This is a storage-only epoch: the logical transaction and its bulk-insert maintenance mode
      // continue unchanged. Disabling incremental hashing here freezes ancestor hashes and
      // descendant counts at the first epoch boundary because no re-instantiation or postorder
      // repair follows an async flush.
    } finally {
      if (HFT_TELEMETRY_ENABLED) {
        storageEngineWriter.recordAsyncFlushForegroundNanos(Math.max(0L, System.nanoTime() - started));
      }
    }
  }

  protected abstract void serializeUpdateDiffs(int revisionNumber);

  /**
   * Create new instances.
   *
   * @param trxID transaction ID
   * @param revNumber revision number
   */
  private void reInstantiate(final int trxID, final int revNumber) {
    reInstantiate(trxID, revNumber, null);
  }

  /**
   * @param pendingBaseUberPage non-null for pipelined async commits: the phase-1-complete uber page
   *        of the still-hardening revision. The superseded page transaction is DETACHED (closed later
   *        by the background hardening thread), and the successor is based on the pending uber page
   *        instead of {@code lastCommittedUberPage}.
   */
  @SuppressWarnings("ReferenceEquality")
  private void reInstantiate(final int trxID, final int revNumber, final @Nullable UberPage pendingBaseUberPage) {
    final boolean timing = LOGGER.isDebugEnabled();
    final long r0 = timing
        ? System.nanoTime()
        : 0;

    // Save the current cursor position. getNodeKey() reads from a Java field, always valid.
    final long currentNodeKey = nodeReadOnlyTrx.getNodeKey();

    // Closing the predecessor clears its controller. Keep its exact abort owners reachable until
    // successor rebinding succeeds, without copying the snapshot on every commit.
    final ChangeListener[] retiringListeners = indexController.getChangeListenerSnapshot();
    try {
      // Reset page transaction to new uber page.
      if (pendingBaseUberPage == null) {
        resourceSession.closeNodePageWriteTransaction(getId());
      } else {
        resourceSession.detachNodePageWriteTransaction(getId());
      }

      final long r1 = timing
          ? System.nanoTime()
          : 0;

      notifyAsyncCommitTestHook("before-successor");
      storageEngineWriter = resourceSession.createPageTransaction(trxID, revNumber, revNumber,
          InternalResourceSession.Abort.NO, true, pendingBaseUberPage);
      storageEngineWriter.setStorageEpochSpilling(
          storageEpochRotationSupported && afterCommitState != AfterCommitState.KEEP_OPEN_ASYNC_FLUSH);
      nodeReadOnlyTrx.setPageReadTransaction(null);
      nodeReadOnlyTrx.setPageReadTransaction(storageEngineWriter);
      resourceSession.setNodePageWriteTransaction(getId(), storageEngineWriter);

      final long r2 = timing
          ? System.nanoTime()
          : 0;

      nodeFactory = reInstantiateNodeFactory(storageEngineWriter);

      final boolean isBulkInsert = nodeHashing.isBulkInsert();
      final boolean autoCommitHashing = nodeHashing.isAutoCommit();
      nodeHashing = reInstantiateNodeHashing(storageEngineWriter);
      nodeHashing.setCountMaintenance(countMaintenance);
      nodeHashing.setBulkInsert(isBulkInsert);
      nodeHashing.setAutoCommit(autoCommitHashing);

      if (!isBulkInsert) {
        updateOperationsUnordered.clear();
      }

      reInstantiateIndexes(true);

      // Re-read the current node from the new page transaction.
      // FlyweightNode getters read from the page MemorySegment; after closing the old transaction,
      // that MemorySegment is stale. Re-reading creates a fresh node from the new transaction.
      nodeReadOnlyTrx.moveTo(currentNodeKey);

      final long r3 = timing
          ? System.nanoTime()
          : 0;

      if (timing) {
        LOGGER.debug("reInstantiate: close={}ms createPageTrx={}ms rest={}ms total={}ms", ms(r1 - r0), ms(r2 - r1),
            ms(r3 - r2), ms(r3 - r0));
      }
    } catch (final RuntimeException | Error failure) {
      for (final ChangeListener listener : retiringListeners) {
        try {
          listener.transactionAborted();
        } catch (final Throwable cleanupFailure) {
          // Self-suppression is defined by identity, even if a Throwable overrides equals().
          if (cleanupFailure != failure) {
            try {
              failure.addSuppressed(cleanupFailure);
            } catch (final Throwable ignored) {
              // Suppression is diagnostic; allocation failure must remain the primary cause.
            }
          }
        }
      }
      throw failure;
    }
  }

  private static long ms(final long nanos) {
    return nanos / 1_000_000;
  }

  protected abstract AbstractNodeHashing<N, R> reInstantiateNodeHashing(StorageEngineWriter storageEngineWriter);

  protected abstract NF reInstantiateNodeFactory(StorageEngineWriter storageEngineWriter);

  // NullAway cannot correlate the non-null saved snapshot with the flag selecting it.
  @SuppressWarnings("NullAway")
  private void reInstantiateIndexes(final boolean preserveCurrentDefinitions) {
    // Get a new path summary instance.
    if (buildPathSummary) {
      pathSummaryWriter = preserveCurrentDefinitions
          ? PathSummaryWriter.createLazy(storageEngineWriter, resourceSession, nodeFactory, typeSpecificTrx)
          : new PathSummaryWriter<>(storageEngineWriter, resourceSession, nodeFactory, typeSpecificTrx);
      pathSummaryWriter.setCountMaintenance(pathCountMaintenance);
    }

    // Recreate index listeners. Clear first: after rollback/revertTo the
    // revision-keyed controller cache can return a controller that still
    // holds listeners bound to the PREVIOUS (now closed) storage-engine
    // writer / path summary — re-adding without clearing would either
    // duplicate listeners or (for listener types that dedup per definition)
    // keep a stale, possibly spent listener in place of a fresh one.
    final var indexDefs = preserveCurrentDefinitions
        ? indexController.getIndexes().getIndexDefs()
        : null;
    indexController =
        resourceSession.getWtxIndexController(nodeReadOnlyTrx.getStorageEngineReader().getRevisionNumber());
    if (preserveCurrentDefinitions) {
      // A pending predecessor may not have persisted its drops yet. Replace the entire restored
      // catalogue, including empty membership, before creating successor listeners.
      indexController.getIndexes().replaceWith(indexDefs);
    }
    indexController.clearChangeListeners();
    indexController.createIndexListeners(indexController.getIndexes().getIndexDefs(), self());

    nodeToRevisionsIndex.setStorageEngineWriter(storageEngineWriter);
  }

  @Override
  public W rollback() {
    resourceSession.assertNotInCommitCallback();
    lockForLifecycle();
    try {
      rollbackInMemory(false);
      return self();
    } finally {
      lock.unlock();
    }
  }

  /**
   * Discard the changes and go on, on the newest revision.
   *
   * @param closing whether the transaction ends with this call, so that nothing is made ready for a
   *        next change ({@code TXN-506} clause 8)
   */
  @SuppressWarnings("java:S1181")
  private void rollbackInMemory(final boolean closing) {
    nodeReadOnlyTrx.assertNotClosed();
    try {
      // Drain the async-commit pipeline: rolling back on top of an un-hardened (or failed)
      // predecessor epoch is unsound.
      awaitPendingAsyncCommit();
      assertNotTerminal();

      // Retire maintenance state that intentionally spans successful intermediate commits before
      // the writer/TIL carrying its already-published units is discarded. Listener rebinding alone
      // must not do this, because it also happens after a successful intermediate commit.
      indexController.notifyTransactionAbort();

      // Save the current cursor position before closing the old page transaction.
      final long rollbackNodeKey = nodeReadOnlyTrx.getNodeKey();

      // Reset modification counter.
      modificationCount = 0L;

      // Close current page transaction.
      final int trxID = getId();
      final int revNumber;
      if (storageEngineWriter.isClosed()) {
        // A durable commit closed its predecessor before successor construction failed. There
        // is no live writer to abort: recover from the session's already-published durable root.
        // Entering rollback() on that closed predecessor would dereference its cleared caches.
        revNumber = resourceSession.getMostRecentRevisionNumber();
      } else {
        final int revision = getRevisionNumber();
        final UberPage uberPage = storageEngineWriter.rollback();
        revNumber = storageEngineWriter.getUberPage().isBootstrap()
            ? 0
            : Math.min(revision - 1, uberPage.getRevisionNumber());
        resourceSession.setLastCommittedUberPage(uberPage);
      }

      resourceSession.closeNodePageWriteTransaction(getId());
      if (!closing) {
        nodeReadOnlyTrx.setPageReadTransaction(null);
      }

      // Also at a close: the new writer takes the discarded pages out of the file.
      storageEngineWriter =
          resourceSession.createPageTransaction(trxID, revNumber, revNumber, InternalResourceSession.Abort.YES, true);
      if (closing) {
        // The cursor stays on the closed writer: its owner may move it meanwhile, and a move takes no lock.
        resourceSession.setNodePageWriteTransaction(getId(), storageEngineWriter);
        removeCommitFile();
        rollbackOnlyCause = null;
        return;
      }
      storageEngineWriter.setStorageEpochSpilling(
          storageEpochRotationSupported && afterCommitState != AfterCommitState.KEEP_OPEN_ASYNC_FLUSH);
      nodeReadOnlyTrx.setPageReadTransaction(storageEngineWriter);
      resourceSession.setNodePageWriteTransaction(getId(), storageEngineWriter);
      removeCommitFile();

      nodeFactory = reInstantiateNodeFactory(storageEngineWriter);

      // Re-bind nodeHashing to the NEW page transaction: AbstractNodeHashing holds a final
      // reference to its StorageEngineWriter, and the old one was just closed by the abort. Without
      // this, the first post-rollback mutation on a hash-enabled resource would call
      // prepareRecordForModification on the closed writer and throw.
      final boolean isBulkInsert = nodeHashing.isBulkInsert();
      final boolean autoCommitHashing = nodeHashing.isAutoCommit();
      nodeHashing = reInstantiateNodeHashing(storageEngineWriter);
      // The discarded records took their counts with them (TXN-906); nothing collected survives.
      countMaintenance.discard();
      pathCountMaintenance.discard();
      nodeHashing.setCountMaintenance(countMaintenance);
      nodeHashing.setBulkInsert(isBulkInsert);
      nodeHashing.setAutoCommit(autoCommitHashing);

      reInstantiateIndexes(false);

      rollbackOnlyCause = null;
      state = State.RUNNING;

      // Discard update-operation tuples recorded before the rollback: their node keys belong to the
      // aborted revision and must not leak into the next commit's diff (a later commit would
      // otherwise serialize phantom operations that were never committed).
      updateOperationsUnordered.clear();

      // Re-read the current node from the new page transaction (FlyweightNode binding is stale).
      // TXN-401: a node that the discarded revision alone had is gone, the document node never is.
      if (!nodeReadOnlyTrx.moveTo(rollbackNodeKey)) {
        moveToDocumentRoot();
      }
      mutationSequence++;
      committedMutationSequence = mutationSequence;
      baseRevision = revNumber;
      markStructuralMutation();
      afterRollback();
    } catch (final RuntimeException | Error failure) {
      replacementFailed(failure);
      throw failure;
    }
  }

  /**
   * The storage writer of this transaction was given up and its replacement is not complete: only a
   * rollback or a close may follow.
   */
  @SuppressWarnings("java:S1181")
  private void replacementFailed(final Throwable failure) {
    rollbackOnlyCause = failure;
    try {
      resourceSession.requireCommitRecovery();
    } catch (final RuntimeException | Error markerFailure) {
      ShardedPageCache.retainCleanupFailure(failure, markerFailure);
    }
  }

  protected void afterRollback() {}

  /**
   * TXN-401: asked once by every insertion of a whole subtree, before it changes anything. Such an
   * insertion walks from the cursor; from a node that does not exist the walk would not end.
   *
   * @throws IllegalStateException if the cursor stands on no node
   */
  protected final void requireNodeAtCursor() {
    final long nodeKey = nodeReadOnlyTrx.getNodeKey();
    if (storageEngineWriter.getRecord(nodeKey, IndexType.DOCUMENT, -1) == null) {
      throw new IllegalStateException("The cursor stands on no node: revision " + getRevisionNumber() + " has no node "
          + nodeKey + ". Move it to a node before inserting a subtree.");
    }
  }

  private void removeCommitFile() {
    try {
      deleteIfExists(resourceSession.getCommitFile());
    } catch (final IOException e) {
      throw new SirixIOException(e);
    }
  }

  @Override
  @SuppressWarnings("java:S1181")
  public W revertTo(final int revision) {
    resourceSession.assertNotInCommitCallback();
    lock.lock();

    try {
      nodeReadOnlyTrx.assertNotClosed();
      awaitPendingAsyncCommit();
      assertNotTerminal();
      resourceSession.assertAccess(revision);
      try {
        revertInMemory(revision);
      } catch (final RuntimeException | Error failure) {
        // spec: TXN-403 -- the work staged before is gone, so nothing may be committed.
        replacementFailed(failure);
        throw failure;
      }
    } finally {
      lock.unlock();
    }

    return self();
  }

  private void revertInMemory(final int revision) {
    // Revert severs the current write lineage just like rollback; a load-time builder may not
    // resume against the replacement writer with counters from discarded row groups.
    indexController.notifyTransactionAbort();

    // Save the current cursor position before closing the old page transaction.
    final long revertNodeKey = nodeReadOnlyTrx.getNodeKey();

    // Close current page transaction.
    final int trxID = getId();
    final int revNumber = getRevisionNumber();

    // Reset internal transaction state to new uber page.
    resourceSession.closeNodePageWriteTransaction(getId());
    storageEngineWriter =
        resourceSession.createPageTransaction(trxID, revision, revNumber - 1, InternalResourceSession.Abort.NO, true);
    storageEngineWriter.setStorageEpochSpilling(
        storageEpochRotationSupported && afterCommitState != AfterCommitState.KEEP_OPEN_ASYNC_FLUSH);
    // FMT-209: the commit of this revision publishes a revert; it becomes the last-revert revision.
    storageEngineWriter.getActualRevisionRootPage().markRevertPublished();
    nodeReadOnlyTrx.setPageReadTransaction(null);
    nodeReadOnlyTrx.setPageReadTransaction(storageEngineWriter);
    resourceSession.setNodePageWriteTransaction(getId(), storageEngineWriter);

    nodeHashing = reInstantiateNodeHashing(storageEngineWriter);
    // Deliberately redundant today (TXN-906): only the removals leave a count bracket open, they
    // mark the transaction rollback-only, a revert keeps that marker and the rollback discards.
    // The discard stays as a guard for a later bracket site that fails without marking.
    countMaintenance.discard();
    pathCountMaintenance.discard();
    nodeHashing.setCountMaintenance(countMaintenance);

    // Reset node factory.
    nodeFactory = reInstantiateNodeFactory(storageEngineWriter);

    // New index instances.
    reInstantiateIndexes(false);

    // Discard update-operation tuples recorded against the reverted-from revision.
    updateOperationsUnordered.clear();

    // Reset modification counter.
    modificationCount = 0L;

    // Move to document root.
    moveToDocumentRoot();
    mutationSequence++;
    baseRevision = revision;
    markStructuralMutation();
    afterRevert();
  }

  protected void afterRevert() {}

  @Override
  public ChangeBasis basisFor(final int revision, final boolean requested) {
    // A timed commit must not run in between.
    lock.lock();
    try {
      if (revision == baseRevision || revision == getRevisionNumber()) {
        return ChangeBasis.CONTINUES;
      }
      if (!requested && revision < headWhenTaken) {
        return ChangeBasis.OVERTAKEN;
      }
      if (!requested && baseRevision >= headWhenTaken) {
        return ChangeBasis.CONTINUES;
      }
      return mutationSequence == committedMutationSequence && !indexController.getIndexes().differsFromPersisted()
          ? ChangeBasis.REVERTS
          : ChangeBasis.MIXED;
    } finally {
      lock.unlock();
    }
  }

  @Override
  public W addPreCommitHook(final PreCommitHook hook) {
    lock.lock();

    try {
      preCommitHooks.add(requireNonNull(hook));
      return self();
    } finally {
      lock.unlock();
    }
  }

  @Override
  public W addPostCommitHook(final PostCommitHook hook) {
    lock.lock();

    try {
      postCommitHooks.add(requireNonNull(hook));
      return self();
    } finally {
      lock.unlock();
    }
  }

  /**
   * Rolls the resource back to {@code revision}: truncates the data + revisions files, rewrites both
   * uber beacons, resets the session's last-committed uber page, and drops the database's cached
   * pages. Previously a no-op — {@code TransactionImpl}'s atomicity undo silently did nothing. The
   * callback fence and cursor-state contract are documented by {@link NodeTrx#truncateTo(int)}.
   */
  @Override
  public W truncateTo(final int revision) {
    runStorageMaintenance(() -> {
      final int currentRevision = getRevisionNumber();
      checkArgument(revision >= 0 && revision < currentRevision, "revision %s must be in [0, current revision %s).",
          revision, currentRevision);
      storageEngineWriter.truncateTo(revision);
      headWhenTaken = Math.min(headWhenTaken, revision);
    });
    return self();
  }

  // An Error of a truncation leaves the history in doubt as an exception does; it is rethrown.
  @SuppressWarnings("java:S1181")
  @Override
  public final void runStorageMaintenance(final Runnable maintenance) {
    requireNonNull(maintenance);
    resourceSession.assertCanRetire();
    lockForLifecycle();
    try {
      nodeReadOnlyTrx.assertNotClosed();
      awaitPendingAsyncCommit();
      assertNotTerminal();
      final @Nullable InternalNodeTrx<?> previous = resourceSession.enterHistoryRetirement(this);
      try {
        maintenance.run();
      } catch (final RuntimeException | Error failure) {
        if (resourceSession.isHistoryInDoubt()) {
          // spec: TXN-705 clause 3 -- this writer refuses every write from here on; its close still ends it.
          postDurableFailureTerminal = true;
          state = State.COMMITTED;
        }
        throw failure;
      } finally {
        resourceSession.exitHistoryRetirement(previous);
      }
    } finally {
      lock.unlock();
    }
  }

  @Override
  public PathSummaryReader getPathSummary() {
    lock.lock();

    try {
      return pathSummaryWriter.getPathSummary();
    } finally {
      lock.unlock();
    }
  }

  @Override
  public StorageEngineWriter getStorageEngineWriter() {
    nodeReadOnlyTrx.assertNotClosed();
    return (StorageEngineWriter) nodeReadOnlyTrx.getStorageEngineReader();
  }

  @Override
  public Optional<User> getUserOfRevisionToRepresent() {
    return nodeReadOnlyTrx.getUser();
  }

  @Override
  public boolean isClosed() {
    return state == State.CLOSED;
  }

  @Override
  public final boolean commitsByItself() {
    return isAutoCommitting;
  }

  @Override
  public final void assertCanClose() {
    resourceSession.assertNotInCommitCallback();
    lock.assertCanClose();
  }

  /**
   * Waits for the change that runs, at most for the close timeout. {@code spec: TXN-506} clause 2
   *
   * @param toClose whether a change that waits for its input may be taken over, as only a close may
   * @return {@code false} if the transaction was closed meanwhile; then the lock is not held
   */
  private boolean lockWithinTimeout(final boolean toClose) {
    final long nanos = resourceSession.getNotifications().getCloseTimeout().toNanos();
    try {
      final TransactionExecutionLock.Admission admission = toClose
          ? lock.tryLockToClose(nanos)
          : lock.tryLock(nanos);
      return switch (admission) {
        case TAKEN -> true;
        case CLOSED -> false;
        case TIMED_OUT -> throw resourceSession.getNotifications().timeoutFailure();
      };
    } catch (final InterruptedException failure) {
      Thread.currentThread().interrupt();
      throw new SirixThreadedException(failure);
    }
  }

  private void lockForLifecycle() {
    if (!lockWithinTimeout(false)) {
      throw new IllegalStateException("Transaction is already closed.");
    }
  }

  // An Error of a commit tells the caller as much as an exception does; it is rethrown.
  @SuppressWarnings("java:S1181")
  private void runCommit(final Runnable work) {
    lock.lock();
    try {
      work.run();
    } catch (final RuntimeException | Error failure) {
      if (resourceSession.isCommitOutcomeUnknown()) {
        // spec: TXN-705 clause 4 -- the caller learns the outcome now, so a close does not repeat it.
        commitOutcomeUnknownReported = true;
      }
      throw failure;
    } finally {
      lock.unlock();
    }
  }

  private void invokePreCommitHooks() {
    if (preCommitHooks.isEmpty()) {
      return;
    }
    resourceSession.runPreCommitCallback(() -> {
      for (final PreCommitHook hook : preCommitHooks) {
        hook.preCommit(this);
      }
    });
  }

  private void enqueuePostCommitHooks(final List<PostCommitHook> hooks, final int revision) {
    for (final PostCommitHook hook : hooks) {
      resourceSession.enqueueNotification(revision, publishedRevision -> {
        try (R view = resourceSession.beginPostCommitReadOnlyTrx(publishedRevision)) {
          hook.postCommit(view);
        }
      });
    }
  }

  @Override
  public void close() {
    close(false);
  }

  @Override
  public void abort() {
    close(true);
  }

  // Keep staged ownership and first-failure handling explicit; cleanup must also run after Error.
  @SuppressWarnings("java:S1181")
  private void close(final boolean abort) {
    assertCanClose();
    Throwable failure = null;
    try {
      if (lockWithinTimeout(true)) {
        try {
          closeInMemory(abort);
        } catch (final RuntimeException | Error e) {
          failure = e;
        } finally {
          if (isClosed()) {
            lock.close();
          } else {
            lock.endClose();
          }
        }
      }
    } catch (final RuntimeException | Error e) {
      failure = ShardedPageCache.retainCleanupFailure(failure, e);
    }
    if (isClosed()) {
      try {
        WorkerTermination.shutdownAndAwait(commitScheduler, false);
      } catch (final RuntimeException | Error e) {
        failure = ShardedPageCache.retainCleanupFailure(failure, e);
      }
      try {
        resourceSession.closeWriteTransaction(transactionId);
      } catch (final RuntimeException | Error e) {
        failure = ShardedPageCache.retainCleanupFailure(failure, e);
      }
    }
    ShardedPageCache.rethrowCleanupFailure(failure);
  }

  // Each step runs whatever failed before it, in one order.
  @SuppressWarnings({"java:S1181", "java:S3776"})
  private void closeInMemory(final boolean abort) {
    if (isClosed()) {
      return;
    }
    Throwable cleanupFailure = null;
    final boolean outcomeReportedBefore = commitOutcomeUnknownReported;
    try {
      awaitPendingAsyncCommit();
    } catch (final RuntimeException | Error e) {
      if (backgroundCommitNeedsOwner()) {
        // spec: TXN-504, TXN-707 clause 5 -- a close after the thread has ended releases the writer.
        throw e;
      }
      // spec: TXN-705 clause 4 -- a close reports an unknown outcome that nobody was told of, a timed
      // commit's for example, and does not repeat what an earlier operation has reported.
      if (!(outcomeReportedBefore && e instanceof CommitOutcomeUnknownException)) {
        cleanupFailure = e;
      }
    }
    // spec: TXN-705 clause 4 -- a fenced writer closes without a rollback and discards its work.
    final boolean outcomeUnknown = resourceSession.isCommitOutcomeUnknown();
    if (abort && !postDurableFailureTerminal && !outcomeUnknown) {
      try {
        rollbackInMemory(true);
      } catch (final RuntimeException | Error e) {
        cleanupFailure = ShardedPageCache.retainCleanupFailure(cleanupFailure, e);
      }
    }
    if (!abort && modificationCount > 0 && !outcomeUnknown) {
      final SirixUsageException dirty = new SirixUsageException(postDurableFailureTerminal
          ? "The transaction ended after a storage failure; its uncommitted changes are lost."
          : "Must commit/rollback transaction first!");
      cleanupFailure = ShardedPageCache.retainCleanupFailure(cleanupFailure, dirty);
      // spec: TXN-307 -- a pipelined commit can end the writer when it has begun the next revision. That
      // work can be neither committed nor rolled back, so the close reports it and releases the writer.
      if (!postDurableFailureTerminal) {
        ShardedPageCache.rethrowCleanupFailure(cleanupFailure);
      }
    }
    if (cleanupFailure != null || (abort && modificationCount > 0)) {
      try {
        resourceSession.requireCommitRecovery();
      } catch (final RuntimeException | Error e) {
        cleanupFailure = ShardedPageCache.retainCleanupFailure(cleanupFailure, e);
      }
    }
    try {
      indexController.notifyTransactionAbort();
    } catch (final RuntimeException | Error e) {
      cleanupFailure = ShardedPageCache.retainCleanupFailure(cleanupFailure, e);
    }
    if (storageEngineWriter != null && !storageEngineWriter.isClosed()) {
      try {
        storageEngineWriter.close();
      } catch (final RuntimeException | Error e) {
        cleanupFailure = ShardedPageCache.retainCleanupFailure(cleanupFailure, e);
        if (!storageEngineWriter.isClosed()) {
          ShardedPageCache.rethrowCleanupFailure(cleanupFailure);
        }
      }
    }
    try {
      nodeReadOnlyTrx.close();
    } catch (final RuntimeException | Error e) {
      cleanupFailure = ShardedPageCache.retainCleanupFailure(cleanupFailure, e);
    }
    modificationCount = 0L;
    pendingIndexCatalogue = null;
    pathSummaryWriter = null;
    nodeFactory = null;
    try {
      updateOperationsUnordered.clear();
    } catch (final RuntimeException | Error e) {
      cleanupFailure = ShardedPageCache.retainCleanupFailure(cleanupFailure, e);
    }
    try {
      commitScheduler.shutdown();
    } catch (final RuntimeException | Error e) {
      cleanupFailure = ShardedPageCache.retainCleanupFailure(cleanupFailure, e);
    }
    state = State.CLOSED;
    if (cleanupFailure != null) {
      try {
        resourceSession.requireCommitRecovery();
      } catch (final RuntimeException | Error e) {
        cleanupFailure = ShardedPageCache.retainCleanupFailure(cleanupFailure, e);
      }
    }
    ShardedPageCache.rethrowCleanupFailure(cleanupFailure);
  }

  @Override
  public CommitCredentials getCommitCredentials() {
    nodeReadOnlyTrx.assertNotClosed();

    return nodeReadOnlyTrx.getCommitCredentials();
  }

  @Override
  public SirixDeweyID getDeweyID() {
    nodeReadOnlyTrx.assertNotClosed();
    return nodeReadOnlyTrx.getDeweyID();
  }

  @Override
  public boolean equals(final Object o) {
    if (this == o)
      return true;
    if (o == null || getClass() != o.getClass())
      return false;
    final AbstractNodeTrxImpl<?, ?, ?, ?, ?> that = (AbstractNodeTrxImpl<?, ?, ?, ?, ?>) o;
    return nodeReadOnlyTrx.equals(that.nodeReadOnlyTrx);
  }

  @Override
  public int hashCode() {
    return Objects.hash(nodeReadOnlyTrx);
  }

  @Override
  public String toString() {
    return ToStringHelper.of(this)
                         .add("super", super.toString())
                         .add("hashType", this.hashType)
                         .add("nodeReadOnlyTrx", this.nodeReadOnlyTrx)
                         .toString();
  }
}
