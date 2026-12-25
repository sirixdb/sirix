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
   * Commit an imported revision as its source was committed (FMT-603): with that timestamp, author
   * and message, whoever runs the import and whether or not the resource lets callers supply
   * timestamps.
   *
   * @param commit how the source committed the revision
   */
  void commitImported(ImportedCommit commit);
}
