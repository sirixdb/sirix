/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.index.hot;

import io.sirix.access.Databases;
import io.sirix.index.IndexType;
import io.sirix.page.PageReference;
import io.sirix.settings.VersioningType;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.nio.file.Path;

import static io.sirix.index.hot.HOTRawTrie.key;
import static io.sirix.index.hot.HOTRawTrie.value;

/**
 * FMT-309 for leaves with keys on both sides of a bit which their parent does not branch on, or
 * only for other children, and which is more significant than the parent's own. The split bit of
 * such a leaf has no place below the parent.
 *
 * <p>
 * The tries are valid and assembled by hand: no sequence of inserts is known which leaves a leaf of
 * this kind as the last child of its node. Bit 0 is the first bit of a key, 0x80 of its first byte.
 * </p>
 */
@Verifies("FMT-309")
final class HOTStraddlingLastChildTest {
  @TempDir
  private Path directory;

  @AfterEach
  void clearCaches() {
    Databases.clearGlobalCaches();
  }

  private HOTRawTrie trie() {
    return new HOTRawTrie(directory.resolve("database"), IndexType.PROJECTION, VersioningType.INCREMENTAL);
  }

  /**
   * A node with {@code children} children: small leaves 4600, 4601, … and as the last one a leaf with
   * keys below 50 and above. The node branches on bit 7 first (01 of the first byte), the last leaf
   * spans bit 3 (10).
   */
  private static PageReference nodeWithStraddlingLastChild(final HOTRawTrie trie, final int children,
      final int lastSize, final String... lastKeys) {
    final PageReference[] references = new PageReference[children];
    final int[] partials = new int[children];
    for (int i = 0; i < children - 1; i++) {
      references[i] = trie.leaf(0, "46%02x".formatted(i));
      partials[i] = i;
    }
    references[children - 1] = trie.leaf(lastSize, lastKeys);
    partials[children - 1] = 32;
    return trie.node(new int[] {7, 11, 12, 13, 14, 15}, partials, references);
  }

  /** The new key parts from the leaf at a bit its keys differ in: the leaf is split where it is. */
  @ParameterizedTest
  @ValueSource(ints = {13, 32})
  void aKeyBetweenTheTwoSidesOfTheLeaf(final int children) {
    try (HOTRawTrie trie = trie()) {
      final PageReference node = nodeWithStraddlingLastChild(trie, children, 0, "4700", "5900");
      trie.install(trie.node(new int[] {0, 1, 4}, new int[] {0, 2, 4, 5}, trie.leaf(0, "0000"), node,
          trie.leaf(0, "8000"), trie.leaf(0, "8800")));
      trie.put(key("4900"), value(1, 2));
      trie.check();
      trie.commit();
      trie.reopen();
    }
  }

  /** A key like those of the leaf makes it overflow; its parent has room, or is full. */
  @ParameterizedTest
  @ValueSource(ints = {13, 32})
  void theLeafOverflows(final int children) {
    try (HOTRawTrie trie = trie()) {
      final PageReference node = nodeWithStraddlingLastChild(trie, children, 20_000, "4700", "590000", "590001");
      trie.install(trie.node(new int[] {0, 1, 4}, new int[] {0, 2, 4, 5}, trie.leaf(0, "0000"), node,
          trie.leaf(0, "8000"), trie.leaf(0, "8800")));
      trie.put(key("590002"), value(20_000, 2));
      trie.check();
      trie.commit();
      trie.reopen();
    }
  }

  /**
   * The parent has room, so the split bit could become its first bit. The node above branches on a
   * less significant one, bit 5 (04), and must not have the parent below it then. The two nodes have
   * too many children together for the commit to make one of them.
   */
  @Test
  void theSplitBitWouldPassTheNodeAboveTheParent() {
    try (HOTRawTrie trie = trie()) {
      final PageReference node = nodeWithStraddlingLastChild(trie, 31, 20_000, "4700", "5f0000", "5f0001");
      trie.install(trie.node(new int[] {5, 15}, new int[] {0, 1, 2}, trie.leaf(0, "4000"), trie.leaf(0, "4001"), node));
      trie.put(key("5f0002"), value(20_000, 2));
      trie.check();
      trie.commit();
      trie.reopen();
    }
  }

  /**
   * The parent branches on the split bit already, but a sibling stands between the two halves, and
   * the parent is too tall to take them in. A node for them would branch on the bit of its parent.
   */
  @Test
  void theSplitBitIsTheFirstBitOfATallerParent() {
    try (HOTRawTrie trie = trie()) {
      final PageReference[] leaves = new PageReference[31];
      final int[] partials = new int[31];
      for (int i = 0; i < 31; i++) {
        leaves[i] = trie.leaf(0, "70%02x".formatted(i << 3 | 2));
        partials[i] = i;
      }
      final PageReference tall = trie.node(new int[] {8, 9, 10, 11, 12}, partials, leaves);
      trie.install(trie.node(new int[] {3, 14, 15}, new int[] {0, 1, 6}, trie.leaf(20_000, "4700", "5f0000", "5f0001"),
          trie.leaf(0, "6001"), tall));
      trie.put(key("5f0002"), value(20_000, 2));
      trie.check();
      trie.commit();
      trie.reopen();
    }
  }
}
