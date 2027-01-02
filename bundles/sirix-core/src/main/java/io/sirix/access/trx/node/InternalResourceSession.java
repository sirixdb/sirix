package io.sirix.access.trx.node;

import io.sirix.access.trx.RevisionEpochTracker;
import io.sirix.access.DatabaseNotifications;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.NodeCursor;
import io.sirix.api.NodeReadOnlyTrx;
import io.sirix.api.NodeTrx;
import io.sirix.api.ResourceSession;
import io.sirix.api.StorageEngineReader;
import io.sirix.api.StorageEngineWriter;
import io.sirix.exception.CommitOutcomeUnknownException;
import io.sirix.exception.SirixIOException;
import io.sirix.index.Indexes;
import io.sirix.index.hot.HOTCommitNormalizer;
import io.sirix.io.IOStorage;
import io.sirix.io.Reader;
import io.sirix.page.RevisionRootPage;
import io.sirix.page.UberPage;
import io.sirix.access.trx.page.ResourceShapes;

import java.nio.file.Path;
import org.jspecify.annotations.Nullable;
import java.util.concurrent.locks.Lock;
import java.util.function.IntConsumer;

public interface InternalResourceSession<R extends NodeReadOnlyTrx & NodeCursor, W extends NodeTrx & NodeCursor>
    extends ResourceSession<R, W> {
  /**
   * Abort the write-transaction.
   */
  enum Abort {
    /**
     * Yes, abort.
     */
    YES,

    /**
     * No, don't abort.
     */
    NO
  }

  /**
   * Whether this resource keeps a stored node history (VER-207): it was created with
   * {@code storeNodeHistory} and its writer records the {@code RECORD_TO_REVISIONS} index. Without
   * one the history of a record is read by visiting the revisions themselves.
   */
  boolean storesNodeHistory();

  Reader createReader();

  /**
   * Lazily acquire this session's bounded normalization workspace. Only the exclusive writer may use
   * it, after pending writes finish; normalization clears references before returning. Storage writer
   * replacement across commits/rollbacks does not replace this workspace.
   */
  HOTCommitNormalizer.Scratch getHOTCommitScratch();

  /**
   * Report that a writer of this session made the index catalogue of {@code revision} durable
   * ({@code indexes/<revision>.xml}). The session resolves later catalogue lookups from what its
   * writers reported instead of listing the directory, so every catalogue file a writer creates has
   * to be reported here, after it exists.
   *
   * @param revision the revision the catalogue file is named for
   * @throws IllegalArgumentException if {@code revision} is negative
   */
  void recordSerializedIndexCatalogueRevision(int revision);

  void invalidateIndexCataloguesAfter(int revision);

  /**
   * Replace a catalogue with persisted definitions in effect at {@code revision}, discarding any
   * uncommitted definitions. An absent snapshot inherits the preceding persisted catalogue; an
   * explicitly empty snapshot stops that inheritance.
   *
   * @param revision the greatest revision allowed for the persisted snapshot
   * @param indexes the catalogue to restore
   * @throws IllegalArgumentException if {@code revision} is negative
   * @throws NullPointerException if {@code indexes} is null
   */
  void restoreIndexCatalogue(int revision, Indexes indexes);

  void prepareRevisionIndexForCommit(int revision);

  /** The shape tables of the resource in memory, shared by all sessions of it. */
  ResourceShapes getShapes();

  Path getCommitFile();

  /** Require marker-driven recovery for durable storage; a no-op for {@code IN_MEMORY}. */
  void requireCommitRecovery();

  /**
   * Withdraws {@link #requireCommitRecovery()} after the files hold exactly one durable history.
   *
   * @throws io.sirix.exception.SirixIOException if the marker cannot be removed; the next writer then
   *         recovers, which changes nothing
   */
  void endCommitRecovery();

  /**
   * Fences this resource after a commit whose durability cannot be determined. The first call decides
   * the report; later calls return that first report. {@code spec: TXN-705}
   *
   * @param revision the candidate revision
   * @param commitTimestampMicros the candidate's commit timestamp in epoch microseconds
   * @param cause the failure that made the outcome unknown
   * @return the report to throw, or {@code null} for {@code IN_MEMORY}, which has no durability
   */
  @Nullable
  CommitOutcomeUnknownException commitOutcomeUnknown(int revision, long commitTimestampMicros, Throwable cause);

  /**
   * The report of the unknown commit outcome that fences this resource, for the transaction whose
   * commit it is. A writer admission is refused with another exception. {@code spec: TXN-705}
   *
   * @return a new exception naming the fenced candidate, or {@code null} if the resource is not
   *         fenced
   */
  @Nullable
  CommitOutcomeUnknownException unknownCommitOutcome();

  /**
   * Whether an unknown commit outcome fences this resource. {@code spec: TXN-705}
   *
   * @return {@code true} while the resource refuses writes because of an unknown outcome
   */
  boolean isCommitOutcomeUnknown();

  /**
   * Whether a durability barrier of this resource failed in this open database instance.
   * {@code spec: TXN-705}
   *
   * @return {@code true} once a force or a write-through write of the resource's files failed
   */
  boolean durabilityBarrierFailed();

  /**
   * Leaves the history in doubt: called by a truncation that failed while it wrote the beacons, which
   * may name either history from then on. {@code spec: TXN-705} clause 1
   *
   * @param cause the failure
   */
  void leaveHistoryInDoubt(Throwable cause);

  /**
   * Whether a failed truncation leaves the history of this resource in doubt. {@code spec: TXN-705}
   *
   * @return {@code true} until the open database instance ends
   */
  boolean isHistoryInDoubt();

  /**
   * Refuses a write while the history is in doubt. {@code spec: TXN-705} clause 3
   *
   * @throws SirixIOException if it is
   */
  void requireSettledHistory();

  void assertNotInCommitCallback();

  void assertCanRetire();

  /**
   * Refuses to close this session from inside a change of a writer that would close with it, or of a
   * writer of its resource that commits by itself. {@code spec: TXN-506} clause 6
   *
   * @throws IllegalStateException if this thread is inside such a change or a commit callback
   */
  void assertCanClose();

  DatabaseNotifications getNotifications();

  void runPreCommitCallback(Runnable callback);

  void enqueueNotification(int revision, IntConsumer callback);

  DatabaseNotifications.Retirement retireHistory(int revision);

  /**
   * Whether explicit truncation is refused because of {@link IOStorage#mayRefuseToShortenFiles()}.
   */
  boolean mayRefuseToShortenFiles();

  /**
   * Refuse a truncation to {@code revision} that readers of user sessions block already, before it
   * waits for anything. {@link #beginRevisionRemoval(int)} decides. {@code spec: TXN-404}
   *
   * @throws SirixRevisionInUseException if such a reader holds a later revision
   */
  void requireNoUserReadersAbove(int revision);

  /**
   * Close all revisions after {@code revision} to readers, or refuse because an open reader holds one
   * of them. The caller holds the commit lock and has changed nothing yet. {@code spec: TXN-404}
   *
   * @return the scope of the removal; closing it admits readers again
   * @throws SirixRevisionInUseException if any reader of this resource holds a later revision
   */
  RevisionRemoval beginRevisionRemoval(int revision);

  /** The scope in which revisions are removed. */
  @FunctionalInterface
  interface RevisionRemoval extends AutoCloseable {
    @Override
    void close();
  }

  @Nullable
  InternalNodeTrx<?> enterHistoryRetirement(InternalNodeTrx<?> owner);

  void exitHistoryRetirement(@Nullable InternalNodeTrx<?> previous);

  boolean isHistoryRetirementOwner(InternalNodeTrx<?> owner);

  /**
   * The incarnation id of the resource's configuration, also of a closed session: what a cached query
   * executor keeps stays usable when its session is closed.
   */
  long getIncarnationId();

  /** The configuration that this session was opened with, also of a closed session. */
  ResourceConfiguration getRetainedConfig();

  void assertAccess(int revision);

  StorageEngineWriter createPageTransaction(int trxID, int revision, int i, Abort no, boolean isBoundToNodeTrx);

  /**
   * Variant for pipelined async commits: bases the new page transaction on the given PENDING
   * (phase-1-complete, not yet hardened) uber page instead of {@code lastCommittedUberPage}, and
   * skips the crash-recovery truncate check (the commit marker legitimately exists while the previous
   * epoch hardens in the background). Pass {@code null} for the default behavior.
   */
  StorageEngineWriter createPageTransaction(int trxID, int revision, int i, Abort no, boolean isBoundToNodeTrx,
      UberPage pendingBaseUberPage);

  /**
   * Remove a node-bound page write transaction from the session's map WITHOUT closing it — used by
   * pipelined async commits, where the superseded page transaction is closed by the background
   * hardening thread after the beacon write.
   */
  void detachNodePageWriteTransaction(int transactionID);

  /**
   * Pipelined async commits: register / resolve / clear the PENDING revision root — the
   * phase-1-complete, canonical in-memory root of a revision whose hardening is still running in the
   * background. Readers of the pending revision (only the successor epoch can reach it) resolve it
   * from here, since neither the revisions-file record nor {@code lastCommittedUberPage} exist for it
   * yet. Depth-1 pipeline ⇒ at most one pending entry.
   */
  void putPendingRevisionRoot(int revision, RevisionRootPage rootPage);

  RevisionRootPage getPendingRevisionRoot(int revision);

  void clearPendingRevisionRoot(int revision);

  Lock getCommitLock();

  void setLastCommittedUberPage(UberPage lastUberPage);

  R beginPostCommitReadOnlyTrx(int revision);

  /**
   * Observe durable revisions asynchronously on the database notification dispatcher, ordered per
   * resource. Each invocation has a dispatcher-owned read scope pinned to that revision. Use the
   * supplied revision with independent readers; never borrow a mutable writer cursor. Commit does not
   * wait for delivery. Same-database callback lifecycle reentry rejects before locks/waits. Close
   * drains only to its configured deadline, may abandon queued notifications, and retains active
   * reader ownership on timeout. Failures are reported by the dispatcher and do not veto publication.
   * Delivery is best effort: capacity overflow drops new work without delaying or vetoing commits.
   * The callback receives its committed revision number; resume/replay is not provided.
   */
  void addRevisionListener(IntConsumer listener);

  void removeRevisionListener(IntConsumer listener);

  /**
   * Like {@link #addRevisionListener(IntConsumer)}, for a callback that only needs to know that a
   * revision exists: it gets no read scope, so its delivery never holds a revision open.
   */
  void addRevisionSignal(IntConsumer signal);

  void removeRevisionSignal(IntConsumer signal);

  void closeWriteTransaction(int transactionID);

  void setNodePageWriteTransaction(int transactionID, StorageEngineWriter storageEngineWriter);

  void closeNodePageWriteTransaction(int transactionID);

  void closeReadTransaction(int trxId);

  /**
   * Drop a storage engine reader from the session's bookkeeping. The reader instance is passed so the
   * entry is removed only if it is still mapped to exactly that instance.
   */
  void closePageReadTransaction(int trxId, StorageEngineReader storageEngineReader);

  /**
   * Drop a storage engine writer that is not bound to a node transaction from the session's
   * bookkeeping and release the write lock it holds.
   */
  void closePageWriteTransaction(int transactionID, StorageEngineWriter storageEngineWriter);

  /**
   * Get the revision epoch tracker for MVCC-aware eviction.
   *
   * @return the revision epoch tracker
   */
  RevisionEpochTracker getRevisionEpochTracker();
}
