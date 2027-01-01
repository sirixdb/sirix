package io.sirix.diff.algorithm.fmse;

import it.unimi.dsi.fastutil.ints.IntArrayList;

/**
 * What a matching has to know about one node, read from a cursor. The hashes only suggest partners;
 * no step relies on them for the content of the result.
 */
public interface NodeContent {

  /** Reads the node the cursor stands on. The cursor ends where it started. */
  void read();

  /**
   * @return a hash of the kind and the name of the node, with the id of the kind in the lowest byte
   */
  long label();

  /**
   * @return a hash of everything else the node holds itself: its value, attributes and namespaces
   */
  long content();

  /**
   * @return the number of letters in the value and the attributes, up to a limit
   */
  int letters();

  /**
   * @return a hash of the id attribute, or zero if the node has none or none was asked for
   */
  long id();

  /**
   * Collects the words of one node.
   *
   * @param key the node to move the cursor to
   * @param words takes one entry of {@link WordHashes} for each word
   */
  void words(long key, IntArrayList words);
}
