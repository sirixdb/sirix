package io.sirix.io;

/**
 * Composite key for the global {@link com.github.benmanes.caffeine.cache.AsyncCache} of
 * {@link RevisionFileData}. Pairs the view of one resource's history with a revision number so one
 * global cache instance can hold entries for every resource in the JVM — the SaaS pattern
 * (PostgreSQL {@code shared_buffers}, InnoDB {@code innodb_buffer_pool_size}). Each Sirix resource
 * accesses the shared cache through {@link PerResourceRevisionFileDataCache}, which translates its
 * {@code int}-keyed API to and from this composite at the boundary.
 *
 * <p>
 * The view stands for the history, not for the path: a store that another process truncated while
 * it was closed here gets a new view when it opens again, and no key of the old one matches
 * (TXN-404). Views are compared by identity, so a hit costs no comparison of paths.
 *
 * @param history the view through which the entry was read
 * @param revision the revision the entry describes
 */
public record RevisionFileDataCacheKey(PerResourceRevisionFileDataCache history, int revision) {
}
