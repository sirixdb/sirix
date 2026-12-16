/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */

package io.sirix.access.trx.node;

import io.sirix.access.ResourceConfiguration;
import org.jspecify.annotations.Nullable;

/**
 * The refusal of a descendant-count read on a resource that stores no counts (JAPI-112): the
 * outcome depends on the resource and never on the node, and no number stands in for the count.
 */
public final class DescendantCountSupport {

  private DescendantCountSupport() {
    throw new AssertionError("May never be instantiated!");
  }

  /**
   * CONF-110's one forbidden combination: node hashes are computed over subtrees whose size the count
   * field holds, so a hashed resource always has counts.
   *
   * @param hashKind the chosen hash kind
   * @param descendantCounts the chosen {@code descendantCounts} value
   * @return the refusal's message, naming both settings, or {@code null} when the pair is legal
   */
  public static @Nullable String refusedCombination(final HashType hashKind, final boolean descendantCounts) {
    return hashKind == HashType.ROLLING && !descendantCounts
        ? "descendantCounts must be true when hashKind is ROLLING: node hashes require descendant counts"
        : null;
  }

  /**
   * Refuses CONF-110's forbidden combination for a creation surface that chooses both settings.
   *
   * @param hashKind the chosen hash kind
   * @param descendantCounts the chosen {@code descendantCounts} value
   * @throws IllegalArgumentException if node hashes are asked for without descendant counts; the
   *         message names both settings
   */
  public static void requireCountsWithHashes(final HashType hashKind, final boolean descendantCounts) {
    final String refused = refusedCombination(hashKind, descendantCounts);
    if (refused != null) {
      throw new IllegalArgumentException(refused);
    }
  }

  /**
   * Builds the refusal. Kept out of the callers' bodies: the read itself stays one field test.
   *
   * @param resourceConfig the configuration of the resource that was asked
   * @return the exception to throw, naming the resource and the setting
   */
  public static UnsupportedOperationException refusal(final ResourceConfiguration resourceConfig) {
    return new UnsupportedOperationException("Resource '" + resourceConfig.getName()
        + "' stores no descendant counts: it was created with descendantCounts = false."
        + " Test ResourceConfiguration.hasDescendantCounts() before asking for a count.");
  }
}
