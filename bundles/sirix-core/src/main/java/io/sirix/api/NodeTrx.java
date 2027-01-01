package io.sirix.api;

import io.sirix.access.User;
import io.sirix.exception.CommitOutcomeUnknownException;
import io.sirix.exception.SirixException;
import io.sirix.exception.SirixIOException;
import io.sirix.exception.SirixPreconditionFailedException;
import io.sirix.exception.SirixRevisionInUseException;
import io.sirix.exception.SirixRevisionPrunedException;
import io.sirix.exception.SirixUsageException;
import io.sirix.index.path.summary.PathSummaryReader;

import org.jspecify.annotations.Nullable;
import java.time.Instant;
import java.util.Optional;

public interface NodeTrx extends NodeReadOnlyTrx {

  /**
   * Commit all modifications of the exclusive write transaction. Even commit if there are no
   * modification at all. Durability is reported exactly as described for
   * {@link #commit(String, Instant)}.
   *
   * @return NodeTrx return current instance
   * @throws SirixException if this revision couldn't be commited
   */
  default NodeTrx commit() {
    return commit(null);
  }

  /**
   * Commit all modifications of the exclusive write transaction. Even commit if there are no
   * modification at all. The author assignes a commit message. Durability is reported exactly as
   * described for {@link #commit(String, Instant)}.
   *
   * @param commitMessage message of the commit
   * @return NodeTrx return current instance
   * @throws SirixException if this revision couldn't be committed
   */
  default NodeTrx commit(@Nullable String commitMessage) {
    return commit(commitMessage, null);
  }

  /**
   * Commit modifications. Lifecycle reentrancy from pre/post hooks or revision listeners for this
   * database, including another user session, is rejected with IllegalStateException before acquiring
   * execution locks.
   *
   * <p>
   * For persistent storage, what a normal return and a thrown exception say about durability:
   *
   * <ul>
   * <li><b>Normal return</b> — the new revision N is durable. This includes a commit whose cleanup
   * after the commit point failed: the revision exists, so the commit is not reported as failed. The
   * implementation attempts to log the failure and flag the resource for repair; this transaction is
   * then terminal — further mutations and commits are rejected, it cannot be retried or rolled back
   * into a usable state. {@code close()} is clean when no uncommitted successor edits remain;
   * otherwise it discards those edits, releases the writer and reports their loss with a
   * {@link SirixUsageException}. {@code spec: TXN-307}</li>
   * <li><b>Known pre-commit-point failure</b> — an exception for a failure known to precede the
   * commit point means nothing was committed. No revision number is consumed and uncommitted work is
   * retained. Recoverable pre-hook failures permit retry; after a late pre-point storage-write
   * failure, roll back before retrying, once storage is writable again (TXN-706). See the remaining
   * immediate-reuse gap under TXN-305 in the transaction specification.</li>
   * <li><b>Unknown outcome</b> — a {@link CommitOutcomeUnknownException} means that revision N may or
   * may not be durable: a force of the resource's files failed, or the commit failed after hardening
   * had started and before the commit point was known to be crossed. It is not a commit failure, and
   * it is not a {@link SirixIOException}. Do not retry: this transaction and every other writer of
   * the resource refuse to write, commit and roll back with an exception naming the same revision,
   * timestamp and cause; the failed force is never issued again; {@code close()} succeeds and
   * discards the uncommitted work. Close the database, open it again and call
   * {@link ResourceSession#resolveCommitOutcome} with the revision and commit timestamp the exception
   * carries. With an asynchronous auto-commit the exception is thrown by the first operation that
   * waits for the failed commit, which can be a later mutation, {@code commit()} or {@code close()}.
   * After a timed auto-commit it is thrown by the next operation; a {@code close()} completes first.
   * {@code spec: TXN-705}</li>
   * </ul>
   *
   * @param commitMessage optional message
   * @param commitTimeStamp optional configured custom timestamp
   * @return this transaction
   * @throws CommitOutcomeUnknownException if the durability of the commit could not be determined
   */
  NodeTrx commit(@Nullable String commitMessage, @Nullable Instant commitTimeStamp);

  /**
   * Check a conditional write's precondition against the head revision this transaction is based on,
   * before the mutation it guards (JAPI-111, TXN-311). One call guards an update, a delete, a replace
   * or an insert: the {@link WritePrecondition} names which target must be unchanged since the
   * token's revision.
   *
   * <p>
   * This transaction is the resource's single writer, so no other commit can intervene between an
   * accepted check and the mutations that follow it on this transaction. The check reads the head
   * revision only: it never opens the token's revision, so a token revision that retention has pruned
   * is still evaluated. Its work is bounded by the target, one record for a scalar and for an
   * insertion point and the records of the subtree otherwise, and never by the size of the resource
   * or the distance between the token's revision and the head. It decides the same on a resource with
   * and without node hashing; a node hash is never consulted.
   * </p>
   *
   * <p>
   * Every target kind is refused when the token names another incarnation of the resource, a revision
   * after the head, or a revision before the resource's last revert. The check is sound and in these
   * documented cases conservative: a record this transaction itself modified and has not committed
   * counts as changed, as does an uncommitted {@link #revertTo(int)}; a subtree target at the
   * document root and an insertion point under an empty document root are decided as the whole
   * resource, because the document root keeps no modification stamp; and a value, name, link or
   * attribute/namespace membership change of the anchor or of the neighbour on the insertion side
   * refuses an insert even when the position between them is still the same.
   * </p>
   *
   * <p>
   * A refused check leaves this transaction, its cursor, the resource and its history unchanged and
   * consumes no revision number: re-read and retry on the same transaction.
   * </p>
   *
   * @param precondition the token and the target that must be unchanged
   * @throws SirixPreconditionFailedException if the precondition does not hold; it reports the
   *         resource's current incarnation id and head revision
   * @throws IllegalStateException if this transaction is closed or cannot accept writes
   * @throws UnsupportedOperationException if the target cannot be evaluated within the bound above: a
   *         last-child insertion point of an XML resource, which has no last-child insert
   */
  void checkPrecondition(WritePrecondition precondition);

  /**
   * Rollback all modifications of the exclusive write transaction. A failed rollback keeps mutations
   * and commits blocked until rollback successfully reconstructs the transaction. Calling rollback on
   * a closed transaction is rejected before recovery handling. Lifecycle calls from this database's
   * commit hooks/listeners are rejected with IllegalStateException before locking.
   *
   * <p>
   * The cursor stays on the node it stands on if the last committed revision has a node with that
   * key. Otherwise it is moved to the document node. This holds whatever came before the call:
   * uncommitted changes, a failed {@link #commit()} or {@link #commit(String)}, a failed automatic
   * commit, a {@link #truncateTo(int)}, or an operation that left the transaction rollback-only
   * ({@code spec: TXN-401}).
   *
   * @return NodeTrx return current instance
   * @throws SirixException if the changes in this revision couldn't be rollbacked
   */
  NodeTrx rollback();

  /**
   * Mark this transaction as requiring rollback after an atomic operation has failed after partially
   * mutating transaction-owned state. Subsequent mutations and commits are rejected until
   * {@link #rollback()} establishes a fresh lineage.
   *
   * @param cause failure that made the transaction unsafe to continue
   */
  void markRollbackOnly(Throwable cause);

  /**
   * Decides how a change that was evaluated on a revision of this resource can be applied by this
   * writer ({@code spec: QRY-814}). Nothing is changed. This transaction is the resource's single
   * writer, so the answer holds until it commits, reverts or rolls back.
   *
   * @param revision the revision the change was evaluated on
   * @param requested whether that revision was asked for
   *        ({@link NodeReadOnlyTrx#isRevisionRequested()})
   * @return what has to happen before the change
   * @throws CommitOutcomeUnknownException if the outcome of the last commit of this transaction is
   *         unknown
   */
  ChangeBasis basisFor(int revision, boolean requested);

  /**
   * Reverting all changes to the revision defined. This command has to be finalized with a commit.
   * Afterwards the cursor stands on the document node, wherever it stood before.
   *
   * @param revision revert to the revision
   * @return NodeTrx return current instance
   * @throws SirixRevisionPrunedException if retention has pruned the target revision
   */
  NodeTrx revertTo(int revision);

  /**
   * Add a before-publication hook; see {@link PreCommitHook#preCommit(NodeReadOnlyTrx)} for veto
   * timing and lifecycle restrictions.
   *
   * @param hook pre commit hook
   * @return NodeTrx return current instance
   */
  NodeTrx addPreCommitHook(PreCommitHook hook);

  /**
   * Add an after-publication notification; see {@link PostCommitHook#postCommit(NodeReadOnlyTrx)} for
   * cursor ownership, delivery timing, lifecycle restrictions and failure handling.
   *
   * @param hook post commit hook
   * @return NodeTrx return current instance
   */
  NodeTrx addPostCommitHook(PostCommitHook hook);

  /**
   * Run {@code work} while holding this transaction's internal lock — the lock that serializes
   * mutators and commits against a delay-scheduled auto-commit and against a close by another thread.
   * Read-side coordination that touches transaction-owned state (e.g. wtx-visible index serving,
   * which flushes pending index maintenance and navigates the transaction) must run under it, or it
   * races the auto-commit thread. Post-publication notifications run asynchronously with independent
   * committed read views and do not borrow this execution scope. Close must be called after this
   * scope returns, so it cannot join the scheduler under an enclosing lock; a close by another thread
   * waits for the scope, for no longer than the close timeout. {@code spec: TXN-506}
   *
   * @param work the work to run under the transaction's lock
   * @throws IllegalStateException if the transaction is closed; {@code work} does not run then
   */
  default void runLocked(Runnable work) {
    work.run();
  }

  /**
   * Wait until a predecessor asynchronous commit has published its durable append frontier. A normal
   * return says that it has.
   *
   * @throws CommitOutcomeUnknownException on every call while the outcome of that commit is unknown
   */
  void awaitPendingAsyncCommit();

  /**
   * Get the transaction-local sequence of visible state changes.
   *
   * @return the monotonic visible-state sequence
   */
  long getMutationSequence();

  /**
   * Get the transaction-local sequence of document-order changes and lineage resets.
   *
   * @return the monotonic structural-state sequence
   */
  default long getStructuralMutationSequence() {
    return getMutationSequence();
  }

  /**
   * Truncate to a revision: remove every later one for good.
   *
   * <p>
   * While any reader of this process holds a revision that would be removed, the call fails at once
   * and names those readers. It does not wait for them, changes neither the resource nor this
   * transaction, and succeeds once they are closed. This includes readers of other sessions and
   * database handles, path summaries, a session's per-thread shared readers and the view of a running
   * post-commit hook. Readers at or below {@code revision} stay open and valid. A reader that is
   * opened concurrently either blocks the truncation or fails like one of an unknown revision.
   *
   * <p>
   * Otherwise the call fences pending hardening and asynchronous flush work, establishing bounded
   * quiescence of revision-pinned notification views. A callback timeout retains history and reports
   * failure. Deferred notifications that require a removed revision cause rejection without changing
   * history; retry after delivery. Notification delivery pauses while history is invalidated. Calls
   * from commit hooks/listeners of the same database are rejected before locking, including through
   * another user session. Invoke outside an enclosing {@link #runLocked(Runnable)} scope. The cursor
   * still refers to the truncated revision afterwards; close or roll back the transaction. Until then
   * every change and every commit is refused, and a timed commit passes.
   *
   * <p>
   * If a durability barrier fails, close and reopen the database before retrying. The published
   * history remains readable, but further writes are refused while the history is in doubt.
   * {@code spec: TXN-705} clauses 1 and 3
   *
   * @param revision the revision to truncate to
   * @return NodeTrx return current instance
   * @throws SirixRevisionInUseException if open readers hold revisions after {@code revision}
   * @throws SirixRevisionPrunedException if retention has pruned the target revision
   * @throws UnsupportedOperationException if the storage backend cannot truncate: in-memory storage,
   *         and memory-mapped storage on a platform that does not shorten a mapped file (Windows)
   */
  NodeTrx truncateTo(int revision);

  /**
   * Get the {@link PathSummaryReader} associated with the current write transaction -- might be
   * {@code null} if no path summary index is used.
   *
   * @return {@link PathSummaryReader} instance
   */
  PathSummaryReader getPathSummary();

  /**
   * Close the write transaction after fencing asynchronous storage work. Post notifications use
   * independent session-owned views and are not awaited here. Writer-lock acquisition is bounded;
   * timeout retains ownership for retry. Uncommitted modifications must first be committed or rolled
   * back, except for terminal writers, whose cleanup follows the outcomes described by
   * {@link #commit(String, Instant)}.
   *
   * @throws IllegalStateException if invoked from a same-database commit callback (see
   *         {@link PostCommitHook#postCommit(NodeReadOnlyTrx)}) or an enclosing execution scope (see
   *         {@link #runLocked(Runnable)})
   * @throws SirixIOException if write transaction couldn't be closed
   */
  @Override
  void close();

  /**
   * Get the page read-write transaction. If another thread can close this transaction or its session,
   * write through it only inside {@link #runLocked(Runnable)}: a close does not see such a write
   * otherwise. {@code spec: TXN-506}
   *
   * @return the page read-write transaction used for reading pages from the index structure(s)
   */
  StorageEngineWriter getStorageEngineWriter();

  /**
   * Get the user who committed the revision you reverted to, if available.
   *
   * @return the user who committed the revision you reverted to, if available
   */
  Optional<User> getUserOfRevisionToRepresent();

  /**
   * Remove a node (with it's subtree if it has a subtree).
   *
   * @return this instance
   */
  NodeTrx remove();
}
