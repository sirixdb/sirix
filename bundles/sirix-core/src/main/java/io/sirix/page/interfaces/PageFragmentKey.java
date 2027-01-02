package io.sirix.page.interfaces;

/**
 * A page fragment key, used to reference page fragments on durable storage.
 *
 * @author Johannes Lichtenberger
 */
public interface PageFragmentKey {
  /**
   * Get the offset key into the storage file.
   * 
   * @return The offset key.
   */
  long key();

  /**
   * Get the revision number.
   * 
   * @return The revision number.
   */
  int revision();

  /**
   * Get the database ID.
   * 
   * @return The database ID.
   */
  long databaseId();

  /**
   * Get the resource ID.
   * 
   * @return The resource ID.
   */
  long resourceId();

  /**
   * Whether {@link #hash()} is the checksum of this fragment. A fragment of a stored page has one.
   *
   * @return {@code true} if the checksum is known
   */
  boolean hasHash();

  /**
   * Get the checksum of the stored fragment (FMT-249).
   *
   * @return the XXH3-64 of the page image; meaningless without {@link #hasHash()}
   */
  long hash();
}
