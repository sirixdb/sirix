/*
 * Copyright (c) 2011, University of Konstanz, Distributed Systems Group All rights reserved.
 *
 * Redistribution and use in source and binary forms, with or without modification, are permitted
 * provided that the following conditions are met: * Redistributions of source code must retain the
 * above copyright notice, this list of conditions and the following disclaimer. * Redistributions
 * in binary form must reproduce the above copyright notice, this list of conditions and the
 * following disclaimer in the documentation and/or other materials provided with the distribution.
 * * Neither the name of the University of Konstanz nor the names of its contributors may be used to
 * endorse or promote products derived from this software without specific prior written permission.
 *
 * THIS SOFTWARE IS PROVIDED BY THE COPYRIGHT HOLDERS AND CONTRIBUTORS "AS IS" AND ANY EXPRESS OR
 * IMPLIED WARRANTIES, INCLUDING, BUT NOT LIMITED TO, THE IMPLIED WARRANTIES OF MERCHANTABILITY AND
 * FITNESS FOR A PARTICULAR PURPOSE ARE DISCLAIMED. IN NO EVENT SHALL <COPYRIGHT HOLDER> BE LIABLE
 * FOR ANY DIRECT, INDIRECT, INCIDENTAL, SPECIAL, EXEMPLARY, OR CONSEQUENTIAL DAMAGES (INCLUDING,
 * BUT NOT LIMITED TO, PROCUREMENT OF SUBSTITUTE GOODS OR SERVICES; LOSS OF USE, DATA, OR PROFITS;
 * OR BUSINESS INTERRUPTION) HOWEVER CAUSED AND ON ANY THEORY OF LIABILITY, WHETHER IN CONTRACT,
 * STRICT LIABILITY, OR TORT (INCLUDING NEGLIGENCE OR OTHERWISE) ARISING IN ANY WAY OUT OF THE USE
 * OF THIS SOFTWARE, EVEN IF ADVISED OF THE POSSIBILITY OF SUCH DAMAGE.
 */

package io.sirix.api;

import io.sirix.access.ResourceConfiguration;
import io.sirix.access.User;
import io.sirix.access.trx.node.IndexController;
import io.sirix.api.xml.XmlNodeReadOnlyTrx;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.exception.CommitOutcomeUnknownException;
import io.sirix.exception.SirixException;
import io.sirix.exception.SirixRevisionPrunedException;
import io.sirix.exception.SirixThreadedException;
import io.sirix.exception.SirixUsageException;
import io.sirix.node.interfaces.DataRecord;
import io.sirix.access.trx.node.AfterCommitState;
import io.sirix.access.trx.node.xml.XmlIndexController;
import io.sirix.index.path.summary.PathSummaryReader;
import io.sirix.index.interval.ValidTimeReadCache;
import org.jspecify.annotations.Nullable;

import java.nio.file.Path;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.TimeUnit;

/**
 * <p>
 * A resource session binds its database handle's user and transactions to shared resource state.
 * There can only be one write transaction across all sessions of a resource. Multiple read-only
 * transactions can coexist concurrently, and every session sees newly committed revisions while
 * existing readers retain their pinned revision.
 * </p>
 *
 * @author Sebastian Graf, University of Konstanz
 * @author Marc Kramis, Seabix GmbH
 * @author Johannes Lichtenberger
 */
public interface ResourceSession<R extends NodeReadOnlyTrx & NodeCursor, W extends NodeTrx & NodeCursor>
    extends AutoCloseable {

  /**
   * Opens an exact derived snapshot for a published source reader, or returns null while unavailable.
   * The caller owns the returned reader. A missing mapping must use the normal exact query route.
   */
  default @Nullable StorageEngineReader openDerivedIndexReader(final StorageEngineReader source) {
    return null;
  }

  /** Optional immutable companion posting-mask cache; custom sessions may leave masks uncached. */
  default @Nullable ValidTimeReadCache getValidTimeReadCache() {
    return null;
  }

  /**
   * Get the resource path.
   *
   * @return the resource path
   */
  Path getResourcePath();

  /**
   * Get the history, that is the metadata informations about the revisions.
   *
   * <p>
   * Loading commit authors and messages requires readable revision roots and fails for pruned
   * revisions. Use {@link #getHistoryTimestampsMicros()} to query timestamps across pruned history.
   *
   * @return the history
   */
  List<RevisionInfo> getHistory();

  /**
   * Get the most recent history entries, subject to the retention behavior of {@link #getHistory()}.
   *
   * @param revisions number of revision informations to retrieve starting with the most recent
   * @return the history
   */
  List<RevisionInfo> getHistory(int revisions);

  /**
   * Get history entries in a range, subject to the retention behavior of {@link #getHistory()}.
   *
   * <p>
   * The bounds are inclusive and may be passed in either order (and may be equal); results are
   * returned newest-first.
   *
   * @param fromRevision one bound of the revision range (must be positive)
   * @param toRevision the other bound of the revision range (must be positive)
   * @return the history
   */
  List<RevisionInfo> getHistory(int fromRevision, int toRevision);

  /**
   * Get the effective commit timestamps (epoch microseconds) of all revisions, newest-first.
   *
   * <p>
   * This is a fast path for callers that only need the timestamps of the history (not the commit
   * author or message). Unlike {@link #getHistory()}, it is served entirely from the in-memory
   * revision index: no {@link StorageEngineReader} is opened, no {@code RevisionRootPage} is read,
   * and no per-revision asynchronous work is scheduled. Covers revisions
   * {@code [1, mostRecentRevision]} (revision {@code 0} is the empty bootstrap, mirroring
   * {@link #getHistory()}). Pruned revisions retain their effective commit timestamps in this result.
   *
   * @return the commit timestamps as epoch microseconds, the stored unit of VER-201, ordered
   *         most-recent revision first (empty if the resource has no committed revisions yet)
   */
  long[] getHistoryTimestampsMicros();

  /**
   * Get the commit timestamps (epoch microseconds) for an inclusive revision range, newest-first.
   *
   * <p>
   * The bounds are inclusive and may be passed in either order (and may be equal). Like
   * {@link #getHistoryTimestampsMicros()} this reads only from the in-memory revision index.
   *
   * @param fromRevision one bound of the revision range (must be positive)
   * @param toRevision the other bound of the revision range (must be positive)
   * @return the commit timestamps as epoch microseconds, ordered most-recent revision first
   */
  long[] getHistoryTimestampsMicros(int fromRevision, int toRevision);

  /**
   * Reports what became of a commit whose outcome was unknown.
   *
   * <p>
   * A commit that throws {@link CommitOutcomeUnknownException} names its candidate revision and its
   * commit timestamp. While the resource is still fenced by that commit, the answer for the candidate
   * and for every later revision number is {@link CommitOutcome#UNKNOWN}: close the database, open it
   * again and ask once more. Otherwise the answer is {@link CommitOutcome#COMMITTED} when the history
   * holds that revision with that commit timestamp, and {@link CommitOutcome#NOT_COMMITTED} when it
   * does not. Ask before writing to the resource again: after a commit that was not committed, the
   * next commit reuses the revision number.
   *
   * <p>
   * This is a read. It does not write, force or repair anything, and it compares the timestamp in the
   * microsecond precision in which commit timestamps are stored. An answer read from the operating
   * system's cache can therefore still be lost when the power fails. The first writer admitted after
   * the reopen writes and forces the accepted revision again; when something outside the database
   * depends on the answer, open and close a write transaction first and then ask.
   *
   * @param revision the candidate revision, from {@link CommitOutcomeUnknownException#getRevision()}
   * @param commitTimestamp its commit timestamp, from
   *        {@link CommitOutcomeUnknownException#getCommitTimestamp()}
   * @return the outcome of that commit
   * @throws IllegalArgumentException if {@code revision} is negative
   * @throws NullPointerException if {@code commitTimestamp} is {@code null}
   * @throws IllegalStateException if this session is closed
   */
  CommitOutcome resolveCommitOutcome(int revision, Instant commitTimestamp);

  /**
   * Get the ascending list of revisions in which the record with the given {@code nodeKey} was
   * created or modified.
   *
   * <p>
   * Without a revert at or before the revision this reads, and for a record created after the last
   * one, this is a single lookup of the {@code RECORD_TO_REVISIONS} node-history index (one
   * lightweight storage reader, no full node transaction). A revert republishes the entries of its
   * target, so the entry stored for an older record names only the writes on the line of commits the
   * revision descends from: completing it (VER-207) reads one revision root and one entry per revert
   * the record is older than, and up to two records of the revision before such a revert. It is the
   * basis for value-history scans that only need to read the revisions in which a value actually
   * changed (the value is unchanged between consecutive entries), rather than every revision.
   *
   * @param nodeKey the stable node key of the record
   * @return the change revisions in ascending order; an empty array when the resource keeps no stored
   *         node history - it was created without {@code storeNodeHistory}, or its writer records
   *         none - or the record has no recorded history
   */
  int[] getRecordChangeRevisions(long nodeKey);

  /**
   * Scan the value history of the record with the given {@code nodeKey}, invoking {@code visitor}
   * once per revision in which the record exists.
   *
   * <p>
   * When the resource keeps a node-history index, only the revisions in which the record actually
   * changed are read (see {@link #getRecordChangeRevisions(long)}) — the value is unchanged in
   * between, so a consumer can treat each visited revision as the start of a run that lasts until the
   * next visited revision. Without the index, every revision is scanned. Either way each revision is
   * read through a lightweight storage reader rather than a full read-only node transaction, avoiding
   * the per-revision transaction-construction cost.
   *
   * <p>
   * Revisions in which the record does not exist (before creation, or after deletion) are skipped.
   * The {@link DataRecord} handed to the visitor is valid only for the duration of the callback.
   *
   * @param nodeKey the stable node key of the record
   * @param visitor the callback invoked for each existing historical version (must not be null)
   */
  void scanRecordHistory(long nodeKey, RecordHistoryVisitor visitor);

  /**
   * Scan the value history of the record with the given {@code nodeKey} as <i>runs</i>: invoke
   * {@code visitor} once per maximal range of revisions over which the record holds the same value.
   *
   * <p>
   * This is the value-at-every-revision view of
   * {@link #scanRecordHistory(long, RecordHistoryVisitor)}: when the node-history index is present,
   * the record is read only once per change (O(changes), not O(revisions)) and each callback reports
   * the inclusive revision range {@code [fromRevision, toRevision]} over which that value holds — so
   * an aggregate over the whole history can be computed as
   * {@code value * (toRevision - fromRevision + 1)} without reading every revision. Without the
   * index, each existing revision is reported as its own single-revision run.
   *
   * <p>
   * Runs in which the record does not exist (before creation, or after deletion) are not reported.
   * The {@link DataRecord} handed to the visitor is valid only for the duration of the callback.
   *
   * @param nodeKey the stable node key of the record
   * @param visitor the callback invoked for each value run (must not be null)
   */
  void scanValueRuns(long nodeKey, RecordRunVisitor visitor);

  /**
   * Get the single node writer if available, wrapped in an {@link Optional}.
   *
   * @return The single node writer if available.
   */
  Optional<W> getNodeTrx();

  /**
   * Number of currently-open read-only or read-write node transactions on this session. Useful for
   * diagnostics and for asserting the absence of resource leaks in tests.
   *
   * @return the number of open node transactions, including the single writer if any
   */
  int activeTrxCount();

  /**
   * Begin a new {@link StorageEngineReader}.
   *
   * @return new {@link StorageEngineReader} instance
   */
  default StorageEngineReader beginStorageEngineReader() {
    return beginStorageEngineReader(getMostRecentRevisionNumber());
  }

  /**
   * Begin a new {@link StorageEngineReader}.
   *
   * @param revision revision number
   * @return new {@link StorageEngineReader} instance
   * @throws IllegalArgumentException if {@code revision < 0}
   */
  StorageEngineReader beginStorageEngineReader(int revision);

  /**
   * Begin a new {@link StorageEngineWriter}.
   *
   * @return new {@link StorageEngineWriter} instance
   * @throws SirixException if Sirix fails to create a new instance
   */
  default StorageEngineWriter beginStorageEngineWriter() {
    return beginStorageEngineWriter(getMostRecentRevisionNumber());
  }

  /**
   * Begin a read-only transaction on the latest committed revision.
   *
   * @return instance of a class, which implements the {@link XmlNodeReadOnlyTrx} interface
   * @throws SirixException if can't begin Read Transaction
   */
  default R beginNodeReadOnlyTrx() {
    return beginNodeReadOnlyTrx(getMostRecentRevisionNumber());
  }

  /**
   * Begin a new {@link StorageEngineWriter}.
   *
   * @param revision revision number
   * @return new {@link StorageEngineWriter} instance
   * @throws SirixException if Sirix fails to create a new instance
   * @throws IllegalArgumentException if {@code revision < 0}
   */
  StorageEngineWriter beginStorageEngineWriter(int revision);

  /**
   * Begin a read-only transaction on the given revision number.
   *
   * @param revision revision to read from denoted by the revision number.
   * @return instance of a class, which implements the {@link XmlNodeReadOnlyTrx} interface
   * @throws SirixRevisionPrunedException if retention has pruned this revision
   * @throws IllegalArgumentException if {@code revision < 0}
   * @throws SirixThreadedException if the thread is interrupted
   * @throws SirixUsageException if the number of read-transactions is exceeded for a defined time
   */
  R beginNodeReadOnlyTrx(int revision);

  /**
   * Begin a read-only transaction at the revision selected by {@link #getRevisionNumber(Instant)}. A
   * pruned selection fails without substituting a retained revision.
   *
   * @param pointInTime the point in time
   * @return a read-only transaction at the selected revision
   * @throws SirixRevisionPrunedException if retention has pruned the selected revision
   * @throws NullPointerException if {@code pointInTime} is {@code null}
   * @throws SirixThreadedException if the thread is interrupted
   * @throws SirixUsageException if the number of read-transactions is exceeded for a defined time
   */
  R beginNodeReadOnlyTrx(Instant pointInTime);

  /**
   * Begin exclusive read/write transaction without auto commit.
   *
   * @param afterCommitState determines if the transaction keeps running after committing or not
   * @return instance of a class, which implements the {@link XmlNodeTrx} interface
   * @throws SirixThreadedException if the thread is interrupted
   * @throws SirixUsageException if the number of write-transactions is exceeded for a defined time
   */
  W beginNodeTrx(AfterCommitState afterCommitState);

  /**
   * Begin exclusive read/write transaction with auto commit.
   *
   * @param maxNodes count of node modifications after which a commit is issued
   * @param afterCommitState determines if the transaction keeps running after committing or not
   * @return instance of a class, which implements the {@link XmlNodeTrx} interface
   * @throws SirixThreadedException if the thread is interrupted
   * @throws SirixUsageException if the number of write-transactions is exceeded for a defined time
   * @throws IllegalArgumentException if {@code maxNodes < 0}
   */
  W beginNodeTrx(int maxNodes, AfterCommitState afterCommitState);

  /**
   * Begin exclusive read/write transaction with auto commit.
   *
   * <p>
   * The commit after a time comes from another thread and puts the cursor back where it stood when
   * that commit began. Move the cursor and change what it stands on inside one
   * {@link NodeTrx#runLocked(Runnable)}; otherwise the commit may undo the move, or the move may
   * fail.
   *
   * @param maxTime time after which a commit is issued
   * @param timeUnit unit used for time
   * @param afterCommitState determines if the transaction keeps running after committing or not
   * @return instance of a class, which implements the {@link XmlNodeTrx} interface
   * @throws SirixThreadedException if the thread is interrupted
   * @throws SirixUsageException if the number of write-transactions is exceeded for a defined time
   * @throws IllegalArgumentException if {@code maxTime < 0}
   * @throws NullPointerException if {@code timeUnit} is {@code null}
   */
  W beginNodeTrx(int maxTime, TimeUnit timeUnit, AfterCommitState afterCommitState);

  /**
   * Begin exclusive read/write transaction with auto commit.
   *
   * <p>
   * The commit after a time comes from another thread and puts the cursor back where it stood when
   * that commit began. Move the cursor and change what it stands on inside one
   * {@link NodeTrx#runLocked(Runnable)}; otherwise the commit may undo the move, or the move may
   * fail.
   *
   * @param maxNodes count of node modifications after which a commit is issued
   * @param maxTime time after which a commit is issued
   * @param timeUnit unit used for time
   * @param afterCommitState determines if the transaction keeps running after committing or not
   * @return instance of a class, which implements the {@link XmlNodeTrx} interface
   * @throws SirixThreadedException if the thread is interrupted
   * @throws SirixUsageException if the number of write-transactions is exceeded for a defined time
   * @throws IllegalArgumentException if {@code maxNodes < 0}
   * @throws NullPointerException if {@code timeUnit} is {@code null}
   */
  W beginNodeTrx(int maxNodes, int maxTime, TimeUnit timeUnit, AfterCommitState afterCommitState);

  /**
   * Begin exclusive read/write transaction without auto commit.
   *
   * <p>
   * While another writer of the resource is open, the call waits for its turn: five seconds at most,
   * and in the order in which the waiting calls came, whichever session they came through. It holds
   * up no other call meanwhile, in particular not the commit of the open writer.
   *
   * @return instance of a class, which implements the {@link XmlNodeTrx} interface
   * @throws SirixThreadedException if the thread is interrupted
   * @throws SirixUsageException if the number of write-transactions is exceeded for a defined time
   */
  W beginNodeTrx();

  /**
   * Begin exclusive read/write transaction with auto commit.
   *
   * @param maxNodes count of node modifications after which a commit is issued
   * @return instance of a class, which implements the {@link XmlNodeTrx} interface
   * @throws SirixThreadedException if the thread is interrupted
   * @throws SirixUsageException if the number of write-transactions is exceeded for a defined time
   * @throws IllegalArgumentException if {@code maxNodes < 0}
   */
  W beginNodeTrx(int maxNodes);

  /**
   * Begin exclusive read/write transaction with auto commit.
   *
   * <p>
   * The commit after a time comes from another thread and puts the cursor back where it stood when
   * that commit began. Move the cursor and change what it stands on inside one
   * {@link NodeTrx#runLocked(Runnable)}; otherwise the commit may undo the move, or the move may
   * fail.
   *
   * @param maxTime time after which a commit is issued
   * @param timeUnit unit used for time
   * @return instance of a class, which implements the {@link XmlNodeTrx} interface
   * @throws SirixThreadedException if the thread is interrupted
   * @throws SirixUsageException if the number of write-transactions is exceeded for a defined time
   * @throws IllegalArgumentException if {@code maxTime < 0}
   * @throws NullPointerException if {@code timeUnit} is {@code null}
   */
  W beginNodeTrx(int maxTime, TimeUnit timeUnit);

  /**
   * Begin exclusive read/write transaction with auto commit.
   *
   * <p>
   * The commit after a time comes from another thread and puts the cursor back where it stood when
   * that commit began. Move the cursor and change what it stands on inside one
   * {@link NodeTrx#runLocked(Runnable)}; otherwise the commit may undo the move, or the move may
   * fail.
   *
   * @param maxNodeCount count of node modifications after which a commit is issued
   * @param timeUnit unit used for time
   * @param maxTime time after which a commit is issued
   * @return instance of a class, which implements the {@link XmlNodeTrx} interface
   * @throws SirixThreadedException if the thread is interrupted
   * @throws SirixUsageException if the number of write-transactions is exceeded for a defined time
   * @throws IllegalArgumentException if {@code maxNodes < 0}
   * @throws NullPointerException if {@code timeUnit} is {@code null}
   */
  W beginNodeTrx(int maxNodeCount, int maxTime, TimeUnit timeUnit);

  /**
   * Open the path summary to allow iteration (basically implementation of {@link XmlNodeReadOnlyTrx}.
   *
   * @param revision revision key to read from
   * @return {@link PathSummaryReader} instance
   * @throws IllegalArgumentException if {@code revision < 0}
   */
  PathSummaryReader openPathSummary(int revision);

  /**
   * Open the path summary to allow iteration (basically implementation of {@link XmlNodeReadOnlyTrx}.
   *
   * @return {@link PathSummaryReader} instance
   * @throws SirixException if can't open path summary
   */
  default PathSummaryReader openPathSummary() {
    return openPathSummary(getMostRecentRevisionNumber());
  }

  /**
   * Get the revision number that was valid at the given point in time using floor semantics.
   *
   * <p>
   * Compares timestamps at microsecond precision, truncating the requested instant toward the past to
   * a whole microsecond. Effective commit timestamps strictly increase, so an exact stored
   * microsecond identifies exactly one revision. A timestamp between revisions selects the earlier
   * revision. A timestamp before all revisions selects the bootstrap revision 0, and one after all
   * revisions selects the most recent revision. Pruned revisions participate in this metadata lookup
   * and may be returned; opening such a revision throws {@link SirixRevisionPrunedException}.
   *
   * @param pointInTime the point in time
   * @return the revision number valid at that time
   * @throws NullPointerException if {@code pointInTime} is {@code null}
   */
  int getRevisionNumber(Instant pointInTime);

  /**
   * Get the revision valid at the given point in time within a committed revision ceiling.
   *
   * <p>
   * Compares timestamps at microsecond precision, truncating the requested instant toward the past to
   * a whole microsecond, and selects the highest revision number at or below {@code revisionCeiling}
   * committed at or before that instant. Effective commit timestamps strictly increase, so an exact
   * stored microsecond belonging to a revision at or below the ceiling identifies that revision.
   * Returns the bootstrap revision 0 if no revision qualifies. Later commits cannot change the result
   * for the same point in time and ceiling; capture {@link #getMostRecentRevisionNumber()} once and
   * reuse it when resolving related timestamps. Pruned revisions participate, both as the ceiling and
   * as the result.
   *
   * @param pointInTime the point in time
   * @param revisionCeiling the inclusive upper bound on committed revision numbers
   * @return the revision number valid at that time, bounded by {@code revisionCeiling}
   * @throws NullPointerException if {@code pointInTime} is {@code null}
   * @throws IllegalArgumentException if the ceiling is negative or exceeds the latest committed
   *         revision
   * @throws IllegalStateException if this resource session is closed
   */
  int getRevisionNumber(Instant pointInTime, int revisionCeiling);

  /**
   * Close this session's transactions, aborting uncommitted writes after fencing their storage
   * workers. Independent cleanup continues after a failure; the first failure is preserved and later
   * failures are suppressed. Unfinished owners and their dependencies remain reachable for retry.
   * Successful close is idempotent. See {@link PostCommitHook#postCommit(NodeReadOnlyTrx)} for
   * notification drain, timeout and callback reentry rules.
   *
   * @throws IllegalStateException if invoked from a callback of this database
   */
  @Override
  void close();

  /**
   * Test if session is closed. Needed for check against database for creation of a new one.
   *
   * @return if session was closed
   */
  boolean isClosed();

  /**
   * Get the most recently commited revision number.
   *
   * @return most recently commited revision number
   */
  int getMostRecentRevisionNumber();

  /**
   * Returns {@link ResourceConfiguration} that is bound to the session.
   *
   * @return {@link ResourceConfiguration} instance bound to session
   */
  ResourceConfiguration getResourceConfig();

  /**
   * Get the index controller.
   *
   * @param <C> Instance of IndexController
   * @param revision the revision number
   * @return the {@link XmlIndexController} instance
   */
  <C extends IndexController<R, W>> C getRtxIndexController(int revision);

  /**
   * Get the index controller.
   *
   * @param <C> The index Controller
   * @param revision the revision
   * @return the {@link XmlIndexController} instance
   */
  <C extends IndexController<R, W>> C getWtxIndexController(int revision);

  /**
   * Get the node reader with the given ID wrapped in an optional.
   *
   * @param ID The ID of the reader.
   * @return The node reader if available.
   */
  Optional<R> getNodeReadTrxByTrxId(Integer ID);

  /**
   * Determines if this resource has a running read-write transaction, of this or another session.
   * Asking does not take the writer's turn from anybody.
   *
   * @return {@code true}, if a running read-write transaction is found, {code false} otherwise
   */
  boolean hasRunningNodeWriteTrx();

  /**
   * Get the user associated with the current resource session.
   *
   * @return the user
   */
  Optional<User> getUser();

  /**
   * Get or create a shared read-only transaction for the calling thread at the given revision. The
   * transaction is cached per thread+revision so that multiple items on the same worker thread share
   * a single cursor.
   *
   * @param revision the revision number to read
   * @return a read-only transaction bound to the current thread and revision
   */
  R getOrCreateSharedReadOnlyTrx(int revision);

  /**
   * Close and remove all shared read-only transactions for the given revision. Called when a
   * thread-safe proxy is closed to free per-worker cursors.
   *
   * @param revision the revision whose shared transactions should be closed
   */
  void closeSharedReadOnlyTrxs(int revision);
}
