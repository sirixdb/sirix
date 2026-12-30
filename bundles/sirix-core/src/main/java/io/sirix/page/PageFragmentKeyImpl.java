package io.sirix.page;

import io.sirix.page.interfaces.PageFragmentKey;

/**
 * The page fragment key implementation (simple immutable record/data class). The checksum of the
 * fragment stands in the page that follows it (FMT-249). Its database and its resource are those of
 * the reference that lists it: a parent in memory has an entry for each older fragment of each
 * child.
 *
 * @author Johannes Lichtenberger
 */
public record PageFragmentKeyImpl(int revision, long key) implements PageFragmentKey {

  /** The fragment a reference names as its newest one. */
  public static PageFragmentKeyImpl ofNewest(final int revision, final PageReference reference) {
    return new PageFragmentKeyImpl(revision, reference.getKey());
  }
}
