package io.sirix.page;

import io.sirix.page.interfaces.PageFragmentKey;

/**
 * The page fragment key implementation (simple immutable record/data class). Includes database and
 * resource IDs for global BufferManager support. The checksum of the fragment stands in the page that
 * follows it (FMT-249).
 *
 * @param owner the resource of the fragment, one object for the many entries of a page: a parent in
 *        memory has an entry for each older fragment of each child
 *
 * @author Johannes Lichtenberger
 */
public record PageFragmentKeyImpl(int revision, long key, Owner owner) implements PageFragmentKey {

  public PageFragmentKeyImpl(final int revision, final long key, final long databaseId, final long resourceId) {
    this(revision, key, Owner.of(databaseId, resourceId));
  }

  /** The fragment a reference names as its newest one. */
  public static PageFragmentKeyImpl ofNewest(final int revision, final PageReference reference, final long databaseId,
      final long resourceId) {
    return new PageFragmentKeyImpl(revision, reference.getKey(), databaseId, resourceId);
  }

  @Override
  public long databaseId() {
    return owner.databaseId;
  }

  @Override
  public long resourceId() {
    return owner.resourceId;
  }

  /** The database and the resource of a fragment. */
  public record Owner(long databaseId, long resourceId) {

    /** A page is read before the identifiers of its resource are known to it. */
    private static final Owner NOT_SET = new Owner(0, 0);

    /**
     * The owner asked for last, which the next commit asks for again. A race between threads makes one
     * object more; every thread sees the fields of a record whole.
     */
    private static Owner last = NOT_SET;

    static Owner of(final long databaseId, final long resourceId) {
      if (databaseId == 0 && resourceId == 0) {
        return NOT_SET;
      }
      final Owner before = last;
      if (before.databaseId == databaseId && before.resourceId == resourceId) {
        return before;
      }
      final Owner owner = new Owner(databaseId, resourceId);
      last = owner;
      return owner;
    }
  }
}
