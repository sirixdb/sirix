/*
 * Copyright (c) 2027, SirixDB. All rights reserved.
 */
package io.sirix.index.hot;

import io.sirix.access.Databases;
import io.sirix.index.IndexType;
import io.sirix.index.hot.page.HOTIndirectPage;
import io.sirix.page.PageReference;
import io.sirix.settings.VersioningType;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.nio.file.Path;
import java.util.Locale;

/**
 * FMT-309, FMT-311 clause 1.2: a node made from some children of another may have a less significant
 * top bit than that one. A stored child which branches at a bit above it cannot stand there, and the
 * insert has to take another way, as it does before the commit.
 */
final class HOTStoredChildTopBitTest {
  @TempDir
  private Path directory;

  @AfterEach
  void clearCaches() {
    Databases.clearGlobalCaches();
  }

  /** Each value fills a leaf, as a segment of a projection does. */
  @ParameterizedTest
  @EnumSource(VersioningType.class)
  @Verifies("FMT-309")
  @Verifies("FMT-311")
  void anInsertBesideStoredNodesGoesAnotherWayWhereOneWouldStandAboveItsParent(final VersioningType versioning) {
    try (HOTRawTrie trie = new HOTRawTrie(directory.resolve("database"), IndexType.PROJECTION, versioning)) {
      trie.play("01ae/40000 00e8/40000 01e7/40000 00d7/40000 0132/40000 0094/40000");
      trie.commit();
      trie.play("0074/40000");
      trie.commit();
      trie.reopen();
      trie.check();
    }
  }

  /**
   * A full root with the top bit 0. Its lower half has a node over the key bit 3 and fifteen leaves
   * which the bits 4 to 7 part from it, so the half by itself would have the top bit 4. The key goes
   * into the upper half at a new bit, and the root has no room for it.
   */
  @Test
  @Verifies("FMT-309")
  @Verifies("FMT-311")
  void aFullNodeIsNotSplitWhereAStoredNodeWouldStandAboveTheHalf() {
    try (HOTRawTrie trie =
        new HOTRawTrie(directory.resolve("database"), IndexType.PROJECTION, VersioningType.FULL)) {
      final int[] partials = new int[HOTIndirectPage.MAX_NODE_ENTRIES];
      final PageReference[] children = new PageReference[partials.length];
      children[0] = trie.node(new int[] {3}, new int[] {0, 1}, leaf(trie, 0), leaf(trie, 0x1000));
      for (int slot = 1; slot < 16; slot++) {
        partials[slot] = slot;
        children[slot] = leaf(trie, 0x1000 | slot << 8);
      }
      for (int slot = 0; slot < 16; slot++) {
        partials[16 + slot] = 16 | slot;
        children[16 + slot] = leaf(trie, 0x8000 | slot << 8);
      }
      trie.install(trie.node(new int[] {0, 4, 5, 6, 7}, partials, children));
      trie.reopen();
      trie.play("a000/16 C");
      trie.reopen();
      trie.check();
    }
  }

  private static PageReference leaf(final HOTRawTrie trie, final int key) {
    return trie.leaf(16, String.format(Locale.ROOT, "%04x", key));
  }
}
