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

  /** Ends the scope that {@link #beginChange()} opened, also after a close went first. */
  void endChange();
}
