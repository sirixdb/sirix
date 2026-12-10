/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.access.trx.node;

import it.unimi.dsi.fastutil.longs.LongArrayList;

/**
 * Counted work of descendant-count maintenance (TXN-907), activated by
 * {@code -Dsirix.counts.workDiag=true}; off by default and folded away by the JIT when off.
 *
 * <p>
 * The work-budget tests bound count maintenance in counted work, never in time: how many container
 * records an operation modified for their count, and which ones. Two writers record a document
 * container's modification: per-operation maintenance on a resource without hashes, and the pass
 * that stores the counts of an imported subtree. The hashed walk, which stores a count together
 * with the hash, and the bulk writers do not, so the document-container counter says nothing about
 * a hashed resource or a bulk import. The path-summary counter has no such restriction: path counts
 * follow the resource's count setting alone, so a hashed resource records them as well. The
 * counters are process-wide; a test resets them around the operation it measures and runs isolated.
 */
public final class DescendantCountDiagnostics {

  /** Read once at class initialisation so every call site folds away when the property is absent. */
  public static final boolean ENABLED = Boolean.getBoolean("sirix.counts.workDiag");

  private static final Object LOCK = new Object();

  /**
   * Keys listed per reset. Later modifications are still counted but no longer listed, so a long
   * measured workload does not grow the lists (the allocation budget of TXN-907 runs with the
   * diagnostics on).
   */
  private static final int LISTED_KEYS = 4096;

  private static final LongArrayList CONTAINER_KEYS = new LongArrayList(LISTED_KEYS);

  private static final LongArrayList PATH_KEYS = new LongArrayList(LISTED_KEYS);

  private static long containerModifications;

  private static long pathModifications;

  private DescendantCountDiagnostics() {
    throw new AssertionError("no instances");
  }

  /**
   * Records that the stored count of the document container {@code nodeKey} was changed.
   *
   * @param nodeKey the container's node key
   */
  public static void containerCountModified(final long nodeKey) {
    if (ENABLED) {
      synchronized (LOCK) {
        containerModifications++;
        if (CONTAINER_KEYS.size() < LISTED_KEYS) {
          CONTAINER_KEYS.add(nodeKey);
        }
      }
    }
  }

  /**
   * Records that the stored count of the path-summary node {@code pathNodeKey} was changed.
   *
   * @param pathNodeKey the path node's key
   */
  public static void pathCountModified(final long pathNodeKey) {
    if (ENABLED) {
      synchronized (LOCK) {
        pathModifications++;
        if (PATH_KEYS.size() < LISTED_KEYS) {
          PATH_KEYS.add(pathNodeKey);
        }
      }
    }
  }

  /** Forgets everything recorded so far. */
  public static void reset() {
    synchronized (LOCK) {
      CONTAINER_KEYS.clear();
      PATH_KEYS.clear();
      containerModifications = 0;
      pathModifications = 0;
    }
  }

  /** @return how many document-container count modifications were recorded since the last reset */
  public static long containerCountModifications() {
    synchronized (LOCK) {
      return containerModifications;
    }
  }

  /**
   * @return the node key of each recorded document-container count modification, in order; at most
   *         the first 4,096 since the last reset
   */
  public static long[] containerCountModifiedKeys() {
    synchronized (LOCK) {
      return CONTAINER_KEYS.toLongArray();
    }
  }

  /** @return how many path-summary count modifications were recorded since the last reset */
  public static long pathCountModifications() {
    synchronized (LOCK) {
      return pathModifications;
    }
  }

  /**
   * @return the key of each recorded path-summary count modification, in order; at most the first
   *         4,096 since the last reset
   */
  public static long[] pathCountModifiedKeys() {
    synchronized (LOCK) {
      return PATH_KEYS.toLongArray();
    }
  }
}
