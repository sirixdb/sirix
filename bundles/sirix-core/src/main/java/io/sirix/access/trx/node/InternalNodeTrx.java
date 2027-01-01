package io.sirix.access.trx.node;

import io.sirix.api.NodeTrx;

/**
 * API-inaccessible methods for {@link NodeTrx}.
 *
 * @author Joao Sousa
 */
public interface InternalNodeTrx<N extends NodeTrx> extends NodeTrx {

  void abort();

  void assertCanClose();

  /** Whether the transaction commits on its own, after a number of changes or a time. */
  boolean commitsByItself();

  /**
   * Starts the timer of a transaction that commits after a time, and does nothing for another one.
   * The session calls it once, when it has registered the transaction: a commit replaces the storage
   * writer of the transaction and what is registered for it. {@code spec: TXN-105} clause 6
   */
  void startTimedCommits();

  void runStorageMaintenance(Runnable maintenance);

  /**
   * Write changed pages out if they have reached the bound of the intent log. For one long operation
   * without a mutation that could ask; nothing is published. Records read before may have lost their
   * frame, except the one under the cursor.
   */
  void flushChangedPagesInOperationIfDue();

  N setBulkInsertion(boolean bulkInsertion);

  /**
   * Opens a scope that a close treats as one change: it waits for its end, and what the scope calls
   * takes no part in the ordering again. A bulk load opens one for a batch or a subtree, not for a
   * record. The same thread has to end it with {@link #endChange()} in a {@code finally} block.
   * {@code spec: TXN-506}
   *
   * @throws IllegalStateException if the transaction is closed
   */
  void beginChange();

  /**
   * Lets a close or a timed commit that waits go first, and costs one read if none does. A load calls
   * it between two records, inside its scope. A scope inside another change does not give way.
   *
   * @throws IllegalStateException if the transaction was closed meanwhile
   */
  void letWaitingGoFirst();

  /**
   * Lets a close, and no commit or other change, go first while the change of the calling thread
   * waits for its input. {@code spec: TXN-506} clause 3
   *
   * @return whether the calling thread is inside a change; then {@link #resumeChange()} has to follow
   */
  boolean pauseChange();

  /**
   * Goes on with the change that {@link #pauseChange()} has put on hold.
   *
   * @throws IllegalStateException if the transaction was closed meanwhile; the caller must then touch
   *         nothing of it
   */
  void resumeChange();

  /** Ends the scope that {@link #beginChange()} opened, also after a close went first. */
  void endChange();

  /**
   * Commit an imported revision as its source was committed (FMT-703): with that timestamp, author
   * and message, whoever runs the import and whether or not the resource lets callers supply
   * timestamps.
   *
   * @param commit how the source committed the revision
   */
  void commitImported(ImportedCommit commit);
}
