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
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.nio.file.Path;

import static io.sirix.index.hot.HOTRawTrie.key;
import static io.sirix.index.hot.HOTRawTrie.value;
import static org.junit.jupiter.api.Assertions.assertEquals;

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
   * The last key goes to a leaf with keys on both sides of a bit in front of its node's first one:
   * {2095, 22b2} at bit 6 below a node on bits 7 and 8. The page has room for the key, but the limit
   * splits the leaf, and its halves have no place below the node. The second stream does so with the
   * limit of the aggregate tree.
   */
  @ParameterizedTest
  @CsvSource({"4128, 22b2 517c 53e6 533e 2575 25c4 2325 23df 238a 2095 25fe 25b0 24da 206f",
      "8256, 53a0 5508 5459 4ba7 4103 4bc6 4ba2 4bfb 531b 5d46 5692 59ec 4bc1 53dc 597e 5358 5cb4 524c 5351 4293 "
          + "50ed 522e"})
  @Verifies("FMT-604")
  void aLeafThatIsFullByItsLimitDoesNotTakeAKeyInPlace(final int limit, final String keys) {
    try (HOTRawTrie trie = new HOTRawTrie(directory.resolve("database"), IndexType.TEMPORAL_AGGREGATE,
        VersioningType.SLIDING_SNAPSHOT, limit)) {
      trie.play(keys.replace(" ", "/2040 ") + "/2040 C");
    }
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
      trie.play(OPERATIONS);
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
   * The parent is the root: no node above it has a say when the split bit becomes its first bit. With
   * room it takes both halves in place of the leaf. A full one goes below a new root, beside the two
   * parts of the leaf.
   */
  @ParameterizedTest
  @CsvSource({"13, 14", "32, 3"})
  void theLeafOverflowsBelowTheRoot(final int children, final int childrenOfRoot) {
    try (HOTRawTrie trie = trie()) {
      trie.install(nodeWithStraddlingLastChild(trie, children, 20_000, "4700", "590000", "590001"));
      trie.put(key("590002"), value(20_000, 2));
      trie.check();
      assertEquals(childrenOfRoot, trie.childrenOfRoot());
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

  /** The parent is taller than the split leaf: the halves would get a node of their own below it. */
  @Test
  void aTallerParentHasNoPlaceForTheSplitBit() {
    try (HOTRawTrie trie = trie()) {
      final PageReference[] leaves = new PageReference[31];
      final int[] partials = new int[31];
      for (int i = 0; i < 31; i++) {
        leaves[i] = trie.leaf(0, "4680%02x".formatted(i << 3));
        partials[i] = i;
      }
      final PageReference tall = trie.node(new int[] {16, 17, 18, 19, 20}, partials, leaves);
      trie.install(trie.node(new int[] {7, 8}, new int[] {0b00, 0b01, 0b10}, trie.leaf(0, "460000"), tall,
          trie.leaf(20_000, "470000", "590000", "590001")));
      trie.put(key("590002"), value(20_000, 2));
      trie.check();
      trie.commit();
      trie.reopen();
    }
  }

  /**
   * The new key parts from the first two children at bit 5 (04) and needs a leaf of its own, for
   * which the full node is split. One key of the two is on the side of the new one: the last if that
   * is above them, the first if it is below. A lookup must not go to the new leaf for it.
   */
  @ParameterizedTest
  @CsvSource({"0000, 0080 0480, 0600", "0200 0600, 0680, 0080"})
  void aFullNodeIsSplitForAKeyBesideTheLeaf(final String first, final String second, final String next) {
    try (HOTRawTrie trie = trie()) {
      final PageReference[] children = new PageReference[32];
      final int[] partials = new int[32];
      children[0] = trie.leaf(1, first.split(" "));
      children[1] = trie.leaf(1, second.split(" "));
      partials[1] = 0b010000;
      for (int i = 0; i < 30; i++) {
        children[2 + i] = trie.leaf(1, "80%02x".formatted(i << 3));
        partials[2 + i] = 0b100000 | i;
      }
      trie.install(trie.node(new int[] {0, 8, 9, 10, 11, 12}, partials, children));
      trie.put(key(next), value(1, 2));
      trie.check();
      trie.commit();
      trie.reopen();
    }
  }

  /** The same beside the last two children: there is no child behind them. */
  @ParameterizedTest
  @CsvSource({"8000, 8080, 8600", "8600, 8680, 8080", "8000, 8080 8480, 8600", "8200 8600, 8680, 8080"})
  void aFullNodeIsSplitForAKeyBesideItsLastChildren(final String first, final String second, final String next) {
    try (HOTRawTrie trie = trie()) {
      final PageReference[] children = new PageReference[32];
      final int[] partials = new int[32];
      for (int i = 0; i < 30; i++) {
        children[i] = trie.leaf(1, "00%02x".formatted(i << 3));
        partials[i] = i;
      }
      children[30] = trie.leaf(1, first.split(" "));
      partials[30] = 0b100000;
      children[31] = trie.leaf(1, second.split(" "));
      partials[31] = 0b110000;
      trie.install(trie.node(new int[] {0, 8, 9, 10, 11, 12}, partials, children));
      trie.put(key(next), value(1, 2));
      trie.check();
      trie.commit();
      trie.reopen();
    }
  }

  /**
   * A key which parts from the leaf at bit 12 (08), which the node has for its second child only,
   * goes into the leaf. While that has room, to the last byte, it is not split, and it does not
   * matter that its keys span bit 5 (04), above the first bit of the node.
   */
  @ParameterizedTest
  @CsvSource({"'', 1, 1, true", "'', 30000, 5518, true", "'', 30000, 5519, false", "00, 30000, 5518, true",
      "00, 30000, 5519, false"})
  void theLeafTakesAKeyInPlaceIfItHasRoom(final String shared, final int residents, final int next,
      final boolean inPlace) {
    try (HOTRawTrie trie = trie()) {
      // A leaf stores what its keys share once. The rest of a key has 2 bytes, an entry 4 more: three
      // entries and their values fill the 65,536 bytes of a page if the new value has 5,518.
      final int first = 4 * shared.length();
      trie.install(
          trie.node(new int[] {first + 8, first + 12}, new int[] {0b00, 0b01, 0b10}, trie.leaf(1, shared + "0000"),
              trie.leaf(1, shared + "0008"), trie.leaf(residents, shared + "0088", shared + "0488")));
      trie.put(key(shared + "0080"), value(next, 2));
      trie.check();
      assertEquals(inPlace, trie.leaves() == 3);
      trie.commit();
      trie.reopen();
    }
  }
}
