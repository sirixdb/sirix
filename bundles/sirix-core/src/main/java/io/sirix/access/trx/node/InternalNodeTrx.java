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

  void runStorageMaintenance(Runnable maintenance);

  N setBulkInsertion(boolean bulkInsertion);

  /**
   * Whether a commit now would publish something: a mutation, a revert or a change of the index
   * catalogue. Waiting for a pipelined commit is the caller's part ({@link #beginAtomicOperation()}
   * does it).
   */
  boolean hasPendingChanges();

  /**
   * Begin a nestable scope in which nothing is published, neither by a count-based nor by a timed
   * commit; earlier asynchronous commits are waited for. Balance every successful call with
   * {@link #endAtomicOperation()} on the same thread in a {@code finally} block, and mark a failed
   * operation with {@link #markRollbackOnly(Throwable)} before that.
   */
  void beginAtomicOperation();

  /** End the scope of the last {@link #beginAtomicOperation()} without committing. */
  void endAtomicOperation();
}
