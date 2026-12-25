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
 * One trie is the result of ordinary operations. The others are valid, assembled by hand and small
 * enough to read. Bit 0 is the first bit of a key, 0x80 of its first byte.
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

  /**
   * Puts of a key and the size of its value, none for a deletion, and commits (C). The last but one
   * leaves a full node below the root, on bits 16 to 21, with {169987, 169fc7} as its last child,
   * whose keys differ at bit 13. The last one goes between the two.
   */
  private static final String OPERATIONS = """
      14434406/65532 1445a400/0 145327f7/65532 00d964b5/0 149b84/0 14434430/0 145d/0 144707/0
      145547/65532 145185/0 144706/0 144305/0 1449/0 129d07b3/0 14df8656/0 16c1/0 14434674/0
      045f/0 169fc7/0 1603/0 144f6697/65532 169987/0 1401/0 144525/0 061b/0 C 145545/0 141d2502/0
      04d7/0 14df86c6/0 16c98682/0 14570672/0 144767/0 16d3/0 144727/0 1459/65532 145747/0 144d/0
      C 161f47/0 16992565/0 169900/65532 169904/0 169908/0 16990c/0 169910/0 169914/0 169918/0
      16991c/0 169928/0 16992c/0 169930/0 169934/0 169938/0 16993c/0 169940/0 169944/0 169948/0
      16994c/0 169950/0 169954/0 169958/0 16995c/0 169960/0 169964/0 169968/0 16996c/0 169970/0
      169974/0 169978/0 16997c/0 1699dc/0
      """;

  @Test
  void ordinaryOperationsBuildAFullNodeWithSuchALastChild() {
    try (HOTRawTrie trie = trie()) {
      int fill = 0;
      for (final String operation : OPERATIONS.strip().split("\\s+")) {
        if (operation.equals("C")) {
          trie.commit();
          continue;
        }
        final String[] put = operation.split("/");
        trie.put(key(put[0]), value(Integer.parseInt(put[1]), ++fill));
        trie.check();
      }
      trie.commit();
      trie.reopen();
    }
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
