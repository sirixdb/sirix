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

  /**
   * Write changed pages out if they have reached the bound of the intent log. For one long operation
   * without a mutation that could ask; nothing is published. Records read before may have lost their
   * frame, except the one under the cursor.
   */
  void flushChangedPagesInOperationIfDue();

  N setBulkInsertion(boolean bulkInsertion);
}
