package io.sirix.page;

import io.sirix.page.interfaces.PageFragmentKey;

/**
 * The page fragment key implementation (simple immutable record/data class). Includes database and
 * resource IDs for global BufferManager support, and the checksum of the stored fragment.
 *
 * @author Johannes Lichtenberger
 */
public record PageFragmentKeyImpl(int revision, long key, long databaseId, long resourceId, boolean hasHash,
    long hash) implements PageFragmentKey {

  /** A fragment without a checksum. */
  public PageFragmentKeyImpl(final int revision, final long key, final long databaseId, final long resourceId) {
    this(revision, key, databaseId, resourceId, false, 0L);
  }

  /** The fragment a reference names as its newest one, with the checksum the reference has for it. */
  public static PageFragmentKeyImpl ofNewest(final int revision, final PageReference reference, final long databaseId,
      final long resourceId) {
    return new PageFragmentKeyImpl(revision, reference.getKey(), databaseId, resourceId, reference.hasHash(),
        reference.getHashAsLong());
  }
}
