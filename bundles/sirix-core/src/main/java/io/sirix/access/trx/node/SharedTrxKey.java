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
}
