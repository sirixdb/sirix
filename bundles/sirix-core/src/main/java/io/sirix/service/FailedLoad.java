package io.sirix.service;

import io.sirix.api.NodeTrx;

import static java.util.Objects.requireNonNull;

/**
 * The rule for a load through a transaction that its caller opened ({@code spec: TXN-315}): once it
 * has changed the document and then fails, the part it inserted must not be committed.
 */
public final class FailedLoad {

  private FailedLoad() {
    throw new AssertionError("No instances");
  }

  /**
   * Leaves the transaction rollback-only if the failed load changed the document, and as it is
   * otherwise. The caller throws the failure itself.
   *
   * @param wtx the transaction the load writes through
   * @param mutationSequence {@link NodeTrx#getMutationSequence()} from before the load
   * @param failure why the load failed
   */
  public static void forbidCommit(final NodeTrx wtx, final long mutationSequence, final Throwable failure) {
    requireNonNull(failure);
    if (wtx.getMutationSequence() != mutationSequence) {
      wtx.markRollbackOnly(failure);
    }
  }
}
