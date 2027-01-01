package io.sirix.access.trx.node;

/**
 * Key for the per-thread shared read-only transaction pool in {@link AbstractResourceSession}.
 * Combines the thread identity with the revision so that each worker thread gets exactly one
 * transaction per revision.
 *
 * @param threadId the {@link Thread#threadId()} of the owning thread
 * @param revision the revision number the transaction reads
 * @param cacheIdentity the identity of the resource's history, which a truncation renews: the
 *        revision number may be given again after it (TXN-404)
 */
public record SharedTrxKey(long threadId, int revision, long cacheIdentity) {
  // Written out: the generated methods call one method handle for each component, and a query asks
  // for its transaction through this key.
  @Override
  public int hashCode() {
    return Long.hashCode(31L * (31L * threadId + revision) + cacheIdentity);
  }

  @Override
  public boolean equals(final Object other) {
    return other instanceof final SharedTrxKey key && threadId == key.threadId && revision == key.revision
        && cacheIdentity == key.cacheIdentity;
  }
}
