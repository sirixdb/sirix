/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.index.hot;

import io.sirix.api.StorageEngineReader;
import io.sirix.index.IndexType;
import io.sirix.index.hot.page.HOTIndirectPage;
import io.sirix.index.hot.page.HOTLeafPage;
import io.sirix.index.hot.reader.HOTRangeCursor;
import io.sirix.index.hot.reader.HOTTrieReader;
import io.sirix.page.PageReference;
import io.sirix.page.interfaces.Page;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.stubbing.Answer;

import java.lang.foreign.Arena;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.Mockito.clearInvocations;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

/**
 * The lower- and upper-bound contract of {@link HOTTrieReader} (HOT index specification §4.3.1, LB1
 * to LB7) on hand-built tries small enough to check against every probe of their key universe.
 *
 * <p>
 * PEXT routing reads only the discriminative bits of the nodes on the path, so an absent search key
 * can be routed into a leaf it sorts entirely below or above. Each fixture pins one such geometry
 * and asserts that the probe really has it before asserting the result, so a later change of the
 * fixture cannot turn a test into one that passes without reaching its case.
 * </p>
 */
final class HOTTrieReaderBoundContractTest {

  private static final HexFormat HEX = HexFormat.of();
  private static final byte[] VALUE = {0x11, 0x22, 0x33};

  private final List<HOTLeafPage> leaves = new ArrayList<>();
  private long nextPageKey = 1L;

  @AfterEach
  void closeLeaves() {
    for (final HOTLeafPage leaf : leaves) {
      if (!leaf.isClosed()) {
        leaf.close();
      }
    }
    leaves.clear();
  }

  // ======================================================================
  // LB1, LB2, LB5: a search key routed into a leaf it sorts entirely below.
  // ======================================================================

  /**
   * The regression for issue 1427. One-byte keys, a BiNode on bit 6 over {@code {18, 19}} and
   * {@code {1a, 1b}}: {@code 12} has bit 6 set and is routed to the right leaf, where its insertion
   * point is 0, yet both keys of the left leaf are {@code >= 12} too.
   */
  @ParameterizedTest(name = "firstKeyMemo={0}")
  @ValueSource(booleans = {true, false})
  void seekBelowTheRoutedLeafLandsOnTheEarlierLeaf(final boolean firstKeyMemo) {
    final HOTLeafPage left = leaf(0x18, 0x19);
    final HOTLeafPage right = leaf(0x1A, 0x1B);
    final Trie trie = trie(HOTIndirectPage.createBiNode(nextPageKey++, 1, 6, ref(left), ref(right), 1), left, right);

    try (HOTTrieReader reader = reader(firstKeyMemo)) {
      final byte[] probe = key(0x12);
      assertSame(right, reader.navigateToLeaf(trie.root, probe), "12 has bit 6 set and must route to the right leaf");
      assertEquals(-1, right.findEntry(probe), "12 must sort below every key of the leaf it is routed to");

      final HOTTrieReader.LowerBoundResult lower = reader.lowerBound(trie.root, probe);
      assertSame(left, lower.leaf, "lowerBound(12) must land on the leaf that holds 18");
      assertEquals(0, lower.indexInLeaf);
      // LB5: the path stack follows the returned leaf, so the scan continues with the right leaf.
      assertSame(right, reader.advanceToNextLeaf());
      assertNull(reader.advanceToNextLeaf());

      final HOTTrieReader.LowerBoundResult upper = reader.upperBound(trie.root, probe);
      assertSame(left, upper.leaf, "upperBound(12) must land on the leaf that holds 18");
      assertEquals(0, upper.indexInLeaf);

      assertKeys(List.of(key(0x18), key(0x19), key(0x1A), key(0x1B)), scan(reader, trie.root, probe, null),
          "range(12, END)");
      assertKeys(List.of(key(0x18), key(0x19)), scan(reader, trie.root, probe, key(0x19)), "range(12, 19)");

      assertEveryProbeMatchesTheOracle(reader, trie);
    }
  }

  /**
   * The same geometry with the top bit set in every key, so a probe routed into the right leaf can
   * sort below every stored key: the walk climbs to the first child and takes its first key.
   */
  @Test
  void aProbeBelowEveryStoredKeyTakesTheFirstOne() {
    final HOTLeafPage left = leaf(0x98, 0x99);
    final HOTLeafPage right = leaf(0x9A, 0x9B);
    final Trie trie = trie(HOTIndirectPage.createBiNode(nextPageKey++, 1, 6, ref(left), ref(right), 1), left, right);

    try (HOTTrieReader reader = reader(true)) {
      // 12 = 0001 0010 is routed right by bit 6 and sorts below every stored key.
      assertSame(right, reader.navigateToLeaf(trie.root, key(0x12)));
      assertSeek(reader, trie, key(0x12), key(0x98), key(0x98));
      // 9e = 1001 1110 is routed right and sorts above every stored key.
      assertSeek(reader, trie, key(0x9E), null, null);
      assertEveryProbeMatchesTheOracle(reader, trie);
    }
  }

  /**
   * A BiNode on bit 0 separates its children at the most significant bit. A probe routed into either
   * child can fall in the gap between the two leaves, where only key order places it.
   */
  @Test
  void aProbeInTheGapBetweenTwoLeavesTakesTheNextKey() {
    final HOTLeafPage left = leaf(0x10, 0x11);
    final HOTLeafPage right = leaf(0x90, 0x91);
    final Trie trie = trie(HOTIndirectPage.createBiNode(nextPageKey++, 1, 0, ref(left), ref(right), 1), left, right);

    try (HOTTrieReader reader = reader(true)) {
      // 85 is routed right and sorts below 90; every key of the left leaf sorts below 85.
      assertSame(right, reader.navigateToLeaf(trie.root, key(0x85)));
      assertSeek(reader, trie, key(0x85), key(0x90), key(0x90));
      // 30 is routed left and sorts above 11; the bound is the right leaf's first key.
      assertSame(left, reader.navigateToLeaf(trie.root, key(0x30)));
      assertSeek(reader, trie, key(0x30), key(0x90), key(0x90));
      assertEveryProbeMatchesTheOracle(reader, trie);
    }
  }

  // ======================================================================
  // Below the routed leaf: the last child starting at or below the key is several children left.
  // ======================================================================

  /**
   * One node over the bits {1, 5, 6} with the leaves A {10, 11}, B {50, 51}, C {52, 53} and D {54,
   * 55}. A probe that sorts below C or D and above every key of A has its bound at B's first key: A
   * is the last child that starts at or below it, and nothing of A is above it.
   */
  @ParameterizedTest(name = "firstKeyMemo={0}")
  @ValueSource(booleans = {true, false})
  void seekBelowStopsAtTheLastChildStartingAtOrBelowTheKey(final boolean firstKeyMemo) {
    final FourLeafNode node = fourLeafNode();

    try (HOTTrieReader reader = reader(firstKeyMemo)) {
      // 42 = 0100 0010: bits 1, 5, 6 = 1, 0, 1 routes to C and sorts below it; A starts below 42.
      assertSame(node.c, reader.navigateToLeaf(node.trie.root, key(0x42)));
      assertSeek(reader, node.trie, key(0x42), key(0x50), key(0x50));
      // 46 = 0100 0110: bits 1, 5, 6 = 1, 1, 1 routes to D; A is two children to its left.
      assertSame(node.d, reader.navigateToLeaf(node.trie.root, key(0x46)));
      assertSeek(reader, node.trie, key(0x46), key(0x50), key(0x50));
      // 5a = 0101 1010 routes to C and sorts above D too: no child of the node starts above it.
      assertSame(node.c, reader.navigateToLeaf(node.trie.root, key(0x5A)));
      assertSeek(reader, node.trie, key(0x5A), null, null);
      // 30 routes to A and sorts above it; B starts above 30, so its first key is the bound.
      assertSame(node.a, reader.navigateToLeaf(node.trie.root, key(0x30)));
      assertSeek(reader, node.trie, key(0x30), key(0x50), key(0x50));

      assertEveryProbeMatchesTheOracle(reader, node.trie);
    }
  }

  /**
   * LB6: an end position resolves first keys only on the side that decides the result, and never the
   * routed leaf's own. The first-key memo of the node records exactly which children a seek resolved.
   */
  @Test
  void aSeekResolvesSiblingFirstKeysOnlyOnTheDecidingSide() {
    final FourLeafNode below = fourLeafNode();
    try (HOTTrieReader reader = reader(true)) {
      // Below C: B (starts above the key) and A (the last child that starts at or below it); never
      // C itself, whose first entry the routed leaf already compared, and never D.
      assertSeek(reader, below.trie, key(0x42), key(0x50), key(0x50));
      assertNotNull(below.node.cachedChildFirstKey(0));
      assertNotNull(below.node.cachedChildFirstKey(1));
      assertNull(below.node.cachedChildFirstKey(2), "a seek must not resolve the routed leaf's first key");
      assertNull(below.node.cachedChildFirstKey(3), "a seek below the routed leaf must not resolve a right sibling");
    }

    final FourLeafNode above = fourLeafNode();
    try (HOTTrieReader reader = reader(true)) {
      // 59 = 0101 1001 routes to B, sorts above it, and differs from 50 at bit 4: C and D follow.
      assertSame(above.b, reader.navigateToLeaf(above.trie.root, key(0x59)));
      assertSeek(reader, above.trie, key(0x59), null, null);
      assertNull(above.node.cachedChildFirstKey(0), "a seek above the routed leaf must not resolve a left sibling");
      assertNull(above.node.cachedChildFirstKey(1), "a seek must not resolve the routed leaf's first key");
      assertNotNull(above.node.cachedChildFirstKey(2));
      assertNotNull(above.node.cachedChildFirstKey(3));
    }

    final FourLeafNode inside = fourLeafNode();
    try (HOTTrieReader reader = reader(true)) {
      // A probe strictly inside its leaf, and a stored key, resolve no first key at all.
      final HOTLeafPage wide = leaf(0x20, 0x24, 0x28);
      final Trie two = trie(HOTIndirectPage.createBiNode(nextPageKey++, 1, 1, ref(wide), ref(leaf(0x60, 0x61)), 1));
      final HOTIndirectPage twoRoot = (HOTIndirectPage) two.root.getPage();
      final HOTTrieReader.LowerBoundResult strictlyInside = reader.lowerBound(two.root, key(0x22));
      assertSame(wide, strictlyInside.leaf);
      assertEquals(1, strictlyInside.indexInLeaf);
      assertNull(twoRoot.cachedChildFirstKey(0));
      assertNull(twoRoot.cachedChildFirstKey(1));

      assertSeek(reader, inside.trie, key(0x52), key(0x52), key(0x53));
      for (int child = 0; child < 4; child++) {
        assertNull(inside.node.cachedChildFirstKey(child), "an exact hit must not resolve a first key");
      }
    }
  }

  // ======================================================================
  // Below the routed leaf: every key of the node it hangs under sorts above the probe.
  // ======================================================================

  /**
   * A root BiNode on bit 1 over the leaf A {10, 11} and an inner node on the bits {5, 6} over B, C
   * and D. A probe routed to D that sorts below every key of the inner node climbs out of that node
   * and takes the first key after A, which is the inner node's leftmost key.
   */
  @ParameterizedTest(name = "firstKeyMemo={0}")
  @ValueSource(booleans = {true, false})
  void seekBelowClimbsOutOfANodeWhoseKeysAllSortAbove(final boolean firstKeyMemo) {
    final HOTLeafPage a = leaf(0x10, 0x11);
    final HOTLeafPage b = leaf(0x50, 0x51);
    final HOTLeafPage c = leaf(0x52, 0x53);
    final HOTLeafPage d = leaf(0x54, 0x55);
    final HOTIndirectPage inner = HOTIndirectPage.createSpanNode(nextPageKey++, 1, 0, bitMask(5, 6),
        new int[] {0, 1, 2}, new PageReference[] {ref(b), ref(c), ref(d)}, 1);
    final Trie trie = trie(HOTIndirectPage.createBiNode(nextPageKey++, 1, 1, ref(a), ref(inner), 2), a, b, c, d);

    try (HOTTrieReader reader = reader(firstKeyMemo)) {
      // 46 = 0100 0110 routes to D and sorts below every key of the inner node.
      assertSame(d, reader.navigateToLeaf(trie.root, key(0x46)));
      final HOTTrieReader.LowerBoundResult lower = reader.lowerBound(trie.root, key(0x46));
      assertSame(b, lower.leaf);
      assertEquals(0, lower.indexInLeaf);
      // LB5: from B the scan continues with C and D below the same inner node.
      assertSame(c, reader.advanceToNextLeaf());
      assertSame(d, reader.advanceToNextLeaf());
      assertNull(reader.advanceToNextLeaf());

      // 7f routes to D and sorts above every stored key: the bound lies past the whole trie.
      assertSame(d, reader.navigateToLeaf(trie.root, key(0x7F)));
      assertSeek(reader, trie, key(0x7F), null, null);
      // 30 routes to A and sorts above it: the bound is the inner node's first key.
      assertSame(a, reader.navigateToLeaf(trie.root, key(0x30)));
      assertSeek(reader, trie, key(0x30), key(0x50), key(0x50));
      // 56 routes to D and sorts above it; no later child of the inner node or the root is greater.
      assertSame(d, reader.navigateToLeaf(trie.root, key(0x56)));
      assertSeek(reader, trie, key(0x56), null, null);

      assertEveryProbeMatchesTheOracle(reader, trie);
    }
  }

  // ======================================================================
  // LB7: the bound lies inside the sibling node, past its first key.
  // ======================================================================

  @Test
  void cursorRestartsFollowTheNewPathAndCanRecoverFromExhaustion() {
    final HOTLeafPage left = leaf(0x61, 0x76);
    final HOTLeafPage right = leaf(0x78);
    final PageReference root = ref(HOTIndirectPage.createBiNode(nextPageKey++, 1, 4, ref(left), ref(right), 1));
    try (var reader = reader(true); var cursor = reader.range(root, key(0x68), null)) {
      final var initial = cursor.next().keyBytes();
      assertEquals("76", HEX.formatHex(initial));
      cursor.restartAtComposite(key(0x79));
      assertFalse(cursor.hasNext());
      cursor.restartAtComposite(key(0x78));
      assertEquals("78", HEX.formatHex(cursor.next().keyBytes()));
      assertFalse(cursor.hasNext());
      cursor.restartAtComposite(key(0x68));
      assertEquals("76", HEX.formatHex(cursor.next().keyBytes()));
      assertEquals("78", HEX.formatHex(cursor.next().keyBytes()));
      assertFalse(cursor.hasNext());
    }
  }

  /**
   * LB7 requires only ordered disjoint runs. Exercise that stronger precondition separately from
   * writer fixtures. The routing bits intentionally point at the opposite run even for stored keys.
   * In particular, equality at a child minimum still has to distinguish lower from upper bound.
   */
  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void boundsRequireOnlyOrderedDisjointChildren(final boolean firstKeyMemo) {
    final List<byte[]> ordered = new ArrayList<>();
    final PageReference[] children = new PageReference[8];
    for (int i = 0; i < children.length; i++) {
      final PageReference[] group = new PageReference[4];
      for (int j = 0; j < group.length; j++) {
        final int first = (i << 5) | (j << 3) | (7 - i);
        final byte[] minimum = key(first);
        final byte[] extension = key(first, 0);
        ordered.add(minimum);
        ordered.add(extension);
        group[j] = ref(leaf(minimum, extension));
      }
      children[i] =
          ref(HOTIndirectPage.createSpanNode(nextPageKey++, 1, 0, bitMask(3, 4), new int[] {0, 1, 2, 3}, group, 1));
    }
    final PageReference root = ref(HOTIndirectPage.createSpanNode(nextPageKey++, 1, 0, bitMask(5, 6, 7),
        new int[] {0, 1, 2, 3, 4, 5, 6, 7}, children, 2));
    final Trie trie = new Trie(root, ordered);
    try (var reader = reader(firstKeyMemo)) {
      for (final byte[] stored : ordered) {
        assertTrue(reader.navigateToLeaf(root, stored).findEntry(stored) < 0);
        assertSeekMatchesOracle(reader, trie, stored);
        assertRange(reader, trie, stored, null);
      }
    }
  }

  @Test
  void aWriterSkipsAlreadyComparedChildrenDuringTheFloorDescent() {
    final HOTLeafPage first = leaf(0x60, 0x61);
    final HOTLeafPage second = spy(leaf(0x72, 0x73));
    final HOTLeafPage right = leaf(0x78);
    final HOTIndirectPage inner = HOTIndirectPage.createBiNode(nextPageKey++, 1, 6, ref(first), ref(second), 1);
    final Trie trie =
        trie(HOTIndirectPage.createBiNode(nextPageKey++, 1, 4, ref(inner), ref(right), 2), first, second, right);
    final byte[] probe = key(0x68);
    try (var reader = reader(false)) {
      assertSame(second, reader.lowerBound(trie.root, probe).leaf);
      verify(second).compareKeyWithBound(0, probe, 1);
    }
  }

  @Test
  void aCachedMinimumCannotSubstituteForAnUnresolvableFloorPage() {
    for (final Page page : new Page[] {null, mock(Page.class)}) {
      final PageReference missing = new PageReference();
      missing.setPage(page);
      final HOTIndirectPage node = HOTIndirectPage.createBiNode(nextPageKey++, 1, 4, missing, ref(leaf(0x78)), 1);
      node.cacheChildFirstKey(0, key(0x61));
      try (var reader = reader(true)) {
        assertCorruption(() -> reader.lowerBound(ref(node), key(0x68)));
      }
    }
  }

  /**
   * A page on the floor descent that reports no children is structural corruption, as on every other
   * descent of this reader: the memoized minimum carries the seek past the sibling comparison, and
   * the descent has to refuse that page instead of indexing into it (§4.3.1 error case).
   */
  @Test
  void anEmptyIndirectPageOnTheFloorDescentIsCorruption() {
    final HOTIndirectPage floorNode =
        spy(HOTIndirectPage.createBiNode(nextPageKey++, 1, 6, ref(leaf(0x61)), ref(leaf(0x66)), 1));
    when(floorNode.getNumChildren()).thenReturn(0);
    final HOTIndirectPage root = HOTIndirectPage.createBiNode(nextPageKey++, 1, 4, ref(floorNode), ref(leaf(0x78)), 2);
    root.cacheChildFirstKey(0, key(0x61));
    try (var reader = reader(true)) {
      // 68 is routed to the right leaf and sorts below it, so its bound lies in the floor subtree.
      assertCorruption(() -> reader.lowerBound(ref(root), key(0x68)));
      assertCorruption(() -> reader.upperBound(ref(root), key(0x68)));
    }
  }

  @Test
  void aColdSeekLoadsEachRequiredLeafOnlyOnce() {
    final PageReference left = new PageReference().setKey(101);
    final PageReference right = new PageReference().setKey(102);
    final PageReference root = ref(HOTIndirectPage.createBiNode(nextPageKey++, 1, 4, left, right, 1));
    final StorageEngineReader storage = mock(StorageEngineReader.class);
    final HOTLeafPage answer = leaf(0x61, 0x76);
    when(storage.loadHOTPage(left)).thenReturn(answer);
    when(storage.loadHOTPage(right)).thenReturn(leaf(0x78));
    try (var reader = new HOTTrieReader(storage)) {
      final var lower = reader.lowerBound(root, key(0x68));
      assertSame(answer, lower.leaf);
      assertEquals(1, lower.indexInLeaf);
      assertSame(answer, reader.upperBound(root, key(0x68)).leaf);
      verify(storage).loadHOTPage(left);
      verify(storage).loadHOTPage(right);
    }
  }

  @Test
  void aWarmGapSkipsItsSpentNeighbourButStillFindsTheMaximumOnEquality() {
    final HOTLeafPage left = spy(leaf(0x61, 0x68));
    final HOTLeafPage right = leaf(0x78);
    final HOTIndirectPage node = HOTIndirectPage.createBiNode(nextPageKey++, 1, 4, ref(left), ref(right), 1);
    final PageReference root = ref(node);
    final byte[] probe = key(0x69);
    try (var reader = reader(true)) {
      assertSame(right, reader.lowerBound(root, probe).leaf);
      assertSame(right, reader.upperBound(root, probe).leaf);
      assertSame(right, reader.currentLeafPage());
      assertNull(reader.advanceToNextLeaf());
      verify(left).findEntry(probe, 1);
      final var lower = reader.lowerBound(root, buffer(0xff, 0x68), 1);
      assertSame(left, lower.leaf);
      assertEquals(1, lower.indexInLeaf);
      assertSame(right, reader.advanceToNextLeaf());
      assertSame(right, reader.upperBound(root, key(0x68)).leaf);
      final HOTLeafPage replacement = leaf(0x61, 0x71);
      node.setChildReference(0, ref(replacement));
      assertSame(replacement, reader.lowerBound(root, probe).leaf);
    }
  }

  @Test
  void aWarmGapKeepsTheValidatedLeafEvenIfItsReferenceIsCleared() {
    final HOTLeafPage right = spy(leaf(0x78));
    final PageReference rightRef = ref(right).setKey(102);
    final PageReference root = ref(HOTIndirectPage.createBiNode(nextPageKey++, 1, 4, ref(leaf(0x61)), rightRef, 1));
    final StorageEngineReader storage = mock(StorageEngineReader.class);
    when(storage.loadHOTPage(rightRef)).thenReturn(leaf(0x78));
    try (var reader = new HOTTrieReader(storage)) {
      final byte[] probe = key(0x68);
      assertSame(right, reader.lowerBound(root, probe).leaf);
      // Removing the swizzle leaves the stamp valid. Resolving the same reference again
      // would load a second copy even though the routed leaf already holds the answer.
      doAnswer(invocation -> {
        final Object result = invocation.callRealMethod();
        assertTrue(rightRef.clearPageIfSame(right));
        return result;
      }).when(right).findEntry(probe, 1);
      assertSame(right, reader.upperBound(root, probe).leaf);
      assertNull(rightRef.getPage());
      assertTrue(reader.validateCurrentLeaf());
    }
  }

  @Test
  void aWriterCannotUseASnapshotsOldMaximum() {
    final HOTLeafPage left = leaf(0x61);
    final HOTLeafPage right = leaf(0x78);
    final PageReference root = ref(HOTIndirectPage.createBiNode(nextPageKey++, 1, 4, ref(left), ref(right), 1));
    try (var snapshot = reader(true)) {
      assertSame(right, snapshot.lowerBound(root, key(0x68)).leaf);
    }
    try (var writer = reader(false)) {
      assertTrue(left.put(key(0x71), VALUE));
      assertSame(left, writer.lowerBound(root, key(0x68)).leaf);
    }
  }

  @Test
  void aSpentLeafInsideTheFloorSubtreeDoesNotProveTheWholeSubtreeSpent() {
    final HOTLeafPage first = leaf(0x61);
    final HOTLeafPage second = leaf(0x73);
    final HOTLeafPage right = leaf(0x78);
    final HOTIndirectPage inner = HOTIndirectPage.createBiNode(nextPageKey++, 1, 6, ref(first), ref(second), 1);
    final PageReference root = ref(HOTIndirectPage.createBiNode(nextPageKey++, 1, 4, ref(inner), ref(right), 2));
    try (var reader = reader(true)) {
      assertSame(second, reader.lowerBound(root, key(0x68)).leaf);
      assertSame(second, reader.upperBound(root, key(0x69)).leaf);
      assertSame(right, reader.advanceToNextLeaf());
    }
  }

  @Test
  void aWarmProbeAboveTheLastSubtreeSkipsItsEntireRightEdge() {
    final HOTLeafPage left = leaf(0x61);
    final HOTLeafPage last = leaf(0x6A);
    final HOTIndirectPage right = spy(HOTIndirectPage.createBiNode(nextPageKey++, 1, 6, ref(leaf(0x68)), ref(last), 1));
    final PageReference root = ref(HOTIndirectPage.createBiNode(nextPageKey++, 1, 4, ref(left), ref(right), 2));
    try (var reader = reader(true)) {
      final byte[] probe = key(0x70);
      assertSame(left, reader.navigateToLeaf(root, probe));
      assertNull(reader.lowerBound(root, probe).leaf);
      clearInvocations(right);
      assertNull(reader.upperBound(root, probe).leaf);
      verifyNoInteractions(right);
      assertSame(last, reader.lowerBound(root, key(0x69)).leaf);
    }
  }

  @Test
  void aWriterSeekSeesTheNewSiblingMinimum() {
    final HOTLeafPage left = leaf(0x76);
    final HOTLeafPage right = leaf(0x78);
    final HOTIndirectPage node = HOTIndirectPage.createBiNode(nextPageKey++, 1, 4, ref(left), ref(right), 1);
    final PageReference root = ref(node);
    try (var reader = reader(false)) {
      assertEquals(0, reader.lowerBound(root, key(0x68)).indexInLeaf);
      assertTrue(left.put(key(0x61), VALUE));
      final var lower = reader.lowerBound(root, key(0x68));
      assertSame(left, lower.leaf);
      assertEquals(1, lower.indexInLeaf);
      assertNull(node.cachedChildFirstKey(0));
    }
  }

  @Test
  void anEmptyChildIsCorruptionOnEitherRoute() {
    final HOTLeafPage empty = new HOTLeafPage(90_001L, 7, IndexType.CAS);
    leaves.add(empty);
    final PageReference root = ref(HOTIndirectPage.createBiNode(nextPageKey++, 1, 4, ref(empty), ref(leaf(0x78)), 1));
    try (var reader = reader(true)) {
      // 61 is routed into the empty leaf itself; 68 is routed right and compares it as the sibling
      // minimum that decides its bound. Both name the refused page (§4.3.1 error case).
      assertCorruption(() -> reader.lowerBound(root, key(0x61)), "page key 90001, revision 7");
      assertCorruption(() -> reader.upperBound(root, key(0x68)), "page key 90001, revision 7");
    }
  }

  /** Bit 4 routes 70 left, but the right leaf spans both values of bit 3. */
  @ParameterizedTest(name = "firstKeyMemo={0}")
  @ValueSource(booleans = {true, false})
  void seekAboveTheRoutedLeafLandsInsideTheNextLeaf(final boolean firstKeyMemo) {
    final HOTLeafPage left = leaf(0x60, 0x61);
    final HOTLeafPage right = leaf(0x68, 0x78);
    final Trie trie = trie(HOTIndirectPage.createBiNode(nextPageKey++, 1, 4, ref(left), ref(right), 1), left, right);
    try (HOTTrieReader reader = reader(firstKeyMemo)) {
      assertSame(left, reader.navigateToLeaf(trie.root, key(0x70)));
      assertSeek(reader, trie, key(0x70), key(0x78), key(0x78));
      assertKeys(List.of(key(0x78)), scan(reader, trie.root, key(0x70), key(0x78)), "range(70, 78)");
      assertEveryProbeMatchesTheOracle(reader, trie);
    }
  }

  /**
   * A root node on the bits {2, 4} over the leaf X {40, 41}, an inner node on the bits {3, 6} with
   * the leaves A {60, 61}, B {62, 63} and C {70, 71}, and the leaf R {78, 79}. The tree is well
   * formed, and it is the shape incremental inserts into multi-entry leaves build: the root tells the
   * inner node and R apart by bit 4 although the inner node's keys differ at the more significant bit
   * 3. A probe routed to R that differs from it at bit 3 has its bound inside the inner node, past
   * the inner node's first key, so the first key and the mismatch bit cannot place it.
   */
  @ParameterizedTest(name = "firstKeyMemo={0}")
  @ValueSource(booleans = {true, false})
  void aBoundInsideTheSiblingNodeIsFoundByKeyOrder(final boolean firstKeyMemo) {
    final HOTLeafPage x = leaf(0x40, 0x41);
    final HOTLeafPage a = leaf(0x60, 0x61);
    final HOTLeafPage b = leaf(0x62, 0x63);
    final HOTLeafPage c = leaf(0x70, 0x71);
    final HOTLeafPage r = leaf(0x78, 0x79);
    final HOTIndirectPage inner = HOTIndirectPage.createSpanNode(nextPageKey++, 1, 0, bitMask(3, 6),
        new int[] {0, 1, 2}, new PageReference[] {ref(a), ref(b), ref(c)}, 1);
    final Trie trie = trie(HOTIndirectPage.createSpanNode(nextPageKey++, 1, 0, bitMask(2, 4), new int[] {0, 2, 3},
        new PageReference[] {ref(x), ref(inner), ref(r)}, 2), x, a, b, c, r);

    try (HOTTrieReader reader = reader(firstKeyMemo)) {
      // 68 = 0110 1000 has the bits 2 and 4 set, is routed to R and sorts below it; 70 and 71 are
      // >= 68 and lie in the last leaf of the inner node, whose first key 60 is below 68.
      assertSame(r, reader.navigateToLeaf(trie.root, key(0x68)));
      final HOTTrieReader.LowerBoundResult lower = reader.lowerBound(trie.root, key(0x68));
      assertSame(c, lower.leaf);
      assertEquals(0, lower.indexInLeaf);
      // LB5: from C the scan continues with R.
      assertSame(r, reader.advanceToNextLeaf());
      assertNull(reader.advanceToNextLeaf());
      assertSeek(reader, trie, key(0x68), key(0x70), key(0x70));

      assertEveryProbeMatchesTheOracle(reader, trie);
    }
  }

  // ======================================================================
  // LB4: search keys that no bit separates from a stored key.
  // ======================================================================

  /**
   * A search key the routed leaf's first key merely extends is ordered before it by length, and the
   * bound is that first key: no stored key sorts between the two.
   */
  @Test
  void aSearchKeyTheFirstKeyExtendsStaysAtThatKey() {
    final HOTLeafPage left = leaf(key(0x10));
    final HOTLeafPage right = leaf(key(0x50, 0x00), key(0x50, 0x01));
    final Trie trie = trie(HOTIndirectPage.createBiNode(nextPageKey++, 1, 1, ref(left), ref(right), 1), left, right);

    try (HOTTrieReader reader = reader(true)) {
      // 50 routes like 50 00, from which no bit separates it.
      assertSame(right, reader.navigateToLeaf(trie.root, key(0x50)));
      assertEquals(-1, right.findEntry(key(0x50)));
      assertSeek(reader, trie, key(0x50), key(0x50, 0x00), key(0x50, 0x00));
      // The empty key is a prefix of every key; it routes on all-zero bits to the left leaf.
      assertSame(left, reader.navigateToLeaf(trie.root, new byte[0]));
      assertSeek(reader, trie, new byte[0], key(0x10), key(0x10));
      // An exact hit is unaffected: the upper bound steps past it.
      assertSeek(reader, trie, key(0x50, 0x00), key(0x50, 0x00), key(0x50, 0x01));
      assertEveryProbeMatchesTheOracle(reader, trie);
    }

    // The continuation need not be zero: the first key is still the smallest key that extends it.
    final HOTLeafPage first = leaf(key(0x10));
    final HOTLeafPage extended = leaf(key(0x50, 0x01), key(0x50, 0x02));
    final Trie nonZero =
        trie(HOTIndirectPage.createBiNode(nextPageKey++, 1, 1, ref(first), ref(extended), 1), first, extended);
    try (HOTTrieReader reader = reader(true)) {
      assertSame(extended, reader.navigateToLeaf(nonZero.root, key(0x50)));
      assertSeek(reader, nonZero, key(0x50), key(0x50, 0x01), key(0x50, 0x01));
      assertEveryProbeMatchesTheOracle(reader, nonZero);
    }
  }

  /**
   * A search key that is the routed leaf's first key followed only by zero bytes sorts above it by
   * length, and its bound is the first entry of the next leaf.
   */
  @Test
  void aZeroContinuationOfTheFirstKeyAdvancesToTheNextLeaf() {
    final HOTLeafPage left = leaf(key(0x10));
    final HOTLeafPage right = leaf(key(0x50));
    final Trie trie = trie(HOTIndirectPage.createBiNode(nextPageKey++, 1, 1, ref(left), ref(right), 1), left, right);

    try (HOTTrieReader reader = reader(true)) {
      assertSame(left, reader.navigateToLeaf(trie.root, key(0x10, 0x00)));
      assertEquals(-2, left.findEntry(key(0x10, 0x00)), "10 00 must sort above the only key of its leaf");
      final HOTTrieReader.LowerBoundResult lower = reader.lowerBound(trie.root, key(0x10, 0x00));
      assertSame(right, lower.leaf);
      assertEquals(0, lower.indexInLeaf);
      assertNull(reader.advanceToNextLeaf(), "the path stack must follow the leaf the seek advanced to");

      assertSeek(reader, trie, key(0x10, 0x00), key(0x50), key(0x50));
      assertSeek(reader, trie, key(0x10, 0x00, 0x00), key(0x50), key(0x50));
      assertSeek(reader, trie, key(0x50, 0x00), null, null);
      assertSeek(reader, trie, key(0x50, 0x00, 0x00, 0x00), null, null);
      // A continuation with a set bit sorts above the leaf's only key: the next leaf's is the bound.
      assertSeek(reader, trie, key(0x10, 0x00, 0x01), key(0x50), key(0x50));
      assertSeek(reader, trie, key(0x10, 0x01), key(0x50), key(0x50));
      assertSeek(reader, trie, key(0x50, 0x00, 0x01), null, null);
      assertEveryProbeMatchesTheOracle(reader, trie);
    }

    // With the extension stored in the same leaf, the zero continuation lies strictly inside it.
    final HOTLeafPage withExtension = leaf(key(0x10), key(0x10, 0x80));
    final HOTLeafPage last = leaf(key(0x50));
    final Trie inside =
        trie(HOTIndirectPage.createBiNode(nextPageKey++, 1, 1, ref(withExtension), ref(last), 1), withExtension, last);
    try (HOTTrieReader reader = reader(true)) {
      assertSeek(reader, inside, key(0x10, 0x00), key(0x10, 0x80), key(0x10, 0x80));
      assertEveryProbeMatchesTheOracle(reader, inside);
    }
  }

  // ======================================================================
  // A root leaf: the insertion point decides alone.
  // ======================================================================

  @Test
  void aRootLeafAnswersFromItsInsertionPoint() {
    final HOTLeafPage only = leaf(key(0x10), key(0x20));
    final Trie trie = trie(only, only);
    try (HOTTrieReader reader = reader(true)) {
      assertSeek(reader, trie, new byte[0], key(0x10), key(0x10));
      assertSeek(reader, trie, key(0x05), key(0x10), key(0x10));
      assertSeek(reader, trie, key(0x10), key(0x10), key(0x20));
      assertSeek(reader, trie, key(0x15), key(0x20), key(0x20));
      assertSeek(reader, trie, key(0x20), key(0x20), null);
      assertSeek(reader, trie, key(0x20, 0x00), null, null);
      assertSeek(reader, trie, key(0x30), null, null);
      assertEveryProbeMatchesTheOracle(reader, trie);
    }

    // No bit separates 10 00 from the only stored key; it still sorts above it.
    final HOTLeafPage single = leaf(key(0x10));
    final Trie one = trie(single, single);
    try (HOTTrieReader reader = reader(true)) {
      assertSeek(reader, one, key(0x10, 0x00), null, null);
      assertSeek(reader, one, key(0x10, 0x00, 0x00), null, null);
      assertSeek(reader, one, new byte[0], key(0x10), key(0x10));
      assertEveryProbeMatchesTheOracle(reader, one);
    }

    // An empty root leaf is the empty trie: no key is at or above anything.
    final PageReference emptyRoot = ref(leaf(new byte[0][]));
    try (HOTTrieReader reader = reader(true)) {
      assertNull(reader.lowerBound(emptyRoot, new byte[0]).leaf);
      assertNull(reader.lowerBound(emptyRoot, key(0x10)).leaf);
      assertNull(reader.upperBound(emptyRoot, key(0x10)).leaf);
      assertKeys(List.of(), scan(reader, emptyRoot, key(0x10), null), "range over the empty trie");
    }
  }

  // ======================================================================
  // Error case: a route that reaches no page is corruption, never a bound.
  // ======================================================================

  @Test
  void anUnresolvedRouteOrSiblingIsCorruptionNotABound() {
    final HOTLeafPage right = leaf(0x1A, 0x1B);
    // The left child of the four-key trie resolves to nothing: no page, no storage key.
    final PageReference root =
        ref(HOTIndirectPage.createBiNode(nextPageKey++, 1, 6, new PageReference(), ref(right), 1));

    try (HOTTrieReader reader = reader(true)) {
      // 12 is routed to the right leaf and sorts below it, so its bound depends on the left child.
      // Answering from the routed leaf would hide the missing subtree behind a plausible position.
      assertSame(right, reader.navigateToLeaf(root, key(0x12)));
      assertCorruption(() -> reader.lowerBound(root, key(0x12)));
      assertCorruption(() -> reader.upperBound(root, key(0x12)));
      assertCorruption(() -> reader.range(root, key(0x12), null));
      // 18 is routed to the missing child itself.
      assertCorruption(() -> reader.lowerBound(root, key(0x18)));
      // A stored key of the resolvable leaf needs nothing else and is still found.
      final HOTTrieReader.LowerBoundResult stored = reader.lowerBound(root, key(0x1B));
      assertSame(right, stored.leaf);
      assertEquals(1, stored.indexInLeaf);
    }
  }

  private static void assertCorruption(final Executable seek) {
    final IllegalStateException failure = assertThrows(IllegalStateException.class, seek);
    assertTrue(failure.getMessage().contains("HOT structural corruption"), failure.getMessage());
  }

  /** The diagnostic must also name the refused page, so the operator can find it. */
  private static void assertCorruption(final Executable seek, final String detail) {
    final IllegalStateException failure = assertThrows(IllegalStateException.class, seek);
    assertTrue(failure.getMessage().contains("HOT structural corruption"), failure.getMessage());
    assertTrue(failure.getMessage().contains(detail), failure.getMessage());
  }

  // ======================================================================
  // Torn reads: the routed leaf is reclaimed under the seek.
  // ======================================================================

  /**
   * Which of the seek's two validated read batches is disturbed, and how: the routed leaf's insertion
   * point, or the insertion point in the leaf an end position is resolved in.
   */
  enum Disturbance {
    FIRST_BATCH_RECLAIMED(true, true, false), FIRST_BATCH_FAILS_WHILE_RECLAIMED(true, true,
        true), FIRST_BATCH_FAILS_ON_STABLE_BYTES(true, false, true), SECOND_BATCH_RECLAIMED(false, true,
            false), SECOND_BATCH_FAILS_WHILE_RECLAIMED(false, true,
                true), SECOND_BATCH_FAILS_ON_STABLE_BYTES(false, false, true),
    MAXIMUM_RECLAIMED(false, true, false);

    private final boolean firstBatch;
    private final boolean reclaims;
    private final boolean fails;

    Disturbance(final boolean firstBatch, final boolean reclaims, final boolean fails) {
      this.firstBatch = firstBatch;
      this.reclaims = reclaims;
      this.fails = fails;
    }
  }

  /**
   * The reader reads unpinned leaves and validates their stamp before a decision escapes. A leaf
   * reclaimed under either read batch of the seek, the routed leaf's insertion point or the insertion
   * point in the leaf that precedes it in key order, makes the seek start over on guarded copies and
   * still return the bound. A read that fails on stable bytes is corruption and is reported, never
   * retried.
   */
  @ParameterizedTest(name = "{0}")
  @EnumSource(Disturbance.class)
  void aLeafReclaimedUnderTheSeekIsReReadOnAGuardedCopy(final Disturbance disturbance) {
    try (Arena arena = Arena.ofShared()) {
      final List<HOTLeafPage> copies = new ArrayList<>();
      try {
        // The four-key trie again, with both leaves resolved through the storage engine.
        final PageReference leftRef = new PageReference().setKey(101L);
        final PageReference rightRef = new PageReference().setKey(102L);
        final HOTIndirectPage rootPage = HOTIndirectPage.createBiNode(nextPageKey++, 1, 6, leftRef, rightRef, 1);
        final PageReference root = ref(rootPage);
        final IllegalStateException readFailure = new IllegalStateException("leaf read failed");
        final boolean[] armed = {true};

        final StorageEngineReader storage = mock(StorageEngineReader.class);
        when(storage.loadHOTPageAndGuard(root)).thenReturn(rootPage);
        // First batch: 12 is routed to the right leaf {1A, 1B} and sorts below every stored key.
        // Second batch: 1A is routed to the right leaf {1E, 1F} and sorts below it, while the left
        // leaf starts below 1A, so the seek reads the left leaf's insertion point before it answers.
        final int[] right = disturbance.firstBatch
            ? new int[] {0x1A, 0x1B}
            : new int[] {0x1E, 0x1F};
        final int probe = disturbance.firstBatch
            ? 0x12
            : 0x1A;
        final int bound = disturbance.firstBatch
            ? 0x18
            : 0x1E;
        when(storage.loadHOTPage(leftRef)).thenAnswer(_ -> disturbance.firstBatch
            ? leafCopy(arena, copies, 0x18, 0x19)
            : disturbed(leafCopy(arena, copies, 0x18, 0x19), disturbance, armed, readFailure));
        when(storage.loadHOTPageAndGuard(leftRef)).thenAnswer(_ -> guarded(disturbance.firstBatch
            ? leafCopy(arena, copies, 0x18, 0x19)
            : disturbed(leafCopy(arena, copies, 0x18, 0x19), disturbance, armed, readFailure)));
        when(storage.loadHOTPage(rightRef)).thenAnswer(_ -> disturbance.firstBatch
            ? disturbed(leafCopy(arena, copies, right), disturbance, armed, readFailure)
            : leafCopy(arena, copies, right));
        when(storage.loadHOTPageAndGuard(rightRef)).thenAnswer(_ -> guarded(disturbance.firstBatch
            ? disturbed(leafCopy(arena, copies, right), disturbance, armed, readFailure)
            : leafCopy(arena, copies, right)));

        try (HOTTrieReader reader = new HOTTrieReader(storage)) {
          if (disturbance.reclaims) {
            final HOTTrieReader.LowerBoundResult lower = reader.lowerBound(root, key(probe));
            assertNotNull(lower.leaf, "the retried seek must still find the bound");
            assertKey(key(bound), lower.leaf.getKey(lower.indexInLeaf), "lowerBound after a reclaimed leaf");
            assertEquals(1, lower.leaf.getGuardCount(), "after a torn read the reader guards the leaf it returns");
            if (disturbance == Disturbance.MAXIMUM_RECLAIMED) {
              // The torn copy said 17. Reusing it for the gap seek would skip the guarded retry
              // of the left subtree, leaving the snapshot with the wrong maximum.
              assertKey(key(0x19), rootPage.cachedChildLastKey(0), "only the validated maximum may be published");
            }
          } else {
            final byte[] searchKey = key(probe);
            assertSame(readFailure,
                assertThrows(IllegalStateException.class, () -> reader.lowerBound(root, searchKey)));
          }
          assertFalse(armed[0], "the disturbance must have fired");
        }
        for (final HOTLeafPage copy : copies) {
          assertEquals(0, copy.getGuardCount(), "closing the reader must release every guard");
        }
      } finally {
        for (final HOTLeafPage copy : copies) {
          copy.close();
        }
      }
    }
  }

  /**
   * A fresh copy of a leaf, as the storage engine hands one out for a cold or reclaimed reference.
   */
  private static HOTLeafPage leafCopy(final Arena arena, final List<HOTLeafPage> copies, final int... oneByteKeys) {
    final HOTLeafPage leaf = spy(new HOTLeafPage(100L, 1, IndexType.CAS, arena.allocate(HOTLeafPage.DEFAULT_SIZE), null,
        new char[HOTLeafPage.MAX_ENTRIES], 0, 0));
    for (final int oneByteKey : oneByteKeys) {
      assertTrue(leaf.put(key(oneByteKey), VALUE), "fixture key must fit its leaf");
    }
    copies.add(leaf);
    return leaf;
  }

  private static HOTLeafPage guarded(final HOTLeafPage leaf) {
    assertTrue(leaf.acquireGuard());
    return leaf;
  }

  /**
   * Disturb one read batch, once: the entry count closes the routed leaf's batch, and the entry
   * search is the batch of the leaf an end position is resolved in (the leaf is attached to the
   * routed leaf for the first batch and to its left sibling for the second). Reclaiming closes the
   * copy, which is what moves its stamp.
   */
  private static HOTLeafPage disturbed(final HOTLeafPage leaf, final Disturbance disturbance, final boolean[] armed,
      final IllegalStateException readFailure) {
    final Answer<Object> answer = invocation -> {
      if (!armed[0]) {
        return invocation.callRealMethod();
      }
      armed[0] = false;
      final Object result = invocation.callRealMethod();
      if (disturbance.reclaims) {
        leaf.close();
      }
      if (disturbance.fails) {
        throw readFailure;
      }
      return disturbance == Disturbance.MAXIMUM_RECLAIMED
          ? key(0x17)
          : result;
    };
    if (disturbance == Disturbance.MAXIMUM_RECLAIMED) {
      doAnswer(answer).when(leaf).getLastKey();
    } else if (disturbance.firstBatch) {
      doAnswer(answer).when(leaf).getEntryCount();
    } else {
      doAnswer(answer).when(leaf).findEntry(any(byte[].class), anyInt());
    }
    return leaf;
  }

  // ======================================================================
  // LB3: only the valid prefix of a reusable buffer takes part.
  // ======================================================================

  @Test
  void bytesPastTheSearchKeyLengthNeverTakePart() {
    final FourLeafNode node = fourLeafNode();
    final HOTLeafPage left = leaf(key(0x10));
    final HOTLeafPage right = leaf(key(0x50));
    final Trie zero = trie(HOTIndirectPage.createBiNode(nextPageKey++, 1, 1, ref(left), ref(right), 1), left, right);

    try (HOTTrieReader reader = reader(true)) {
      for (final int staleTail : new int[] {0x00, 0x01, 0x7F, 0xA5, 0xFF}) {
        // Below the routed leaf: 42 with a stale tail must still walk left to 50.
        final byte[] below = buffer(staleTail, 0x42);
        assertKey(key(0x50), seek(reader, node.trie.root, below, 1, false), "lowerBound(42) tail " + staleTail);
        assertKey(key(0x50), seek(reader, node.trie.root, below, 1, true), "upperBound(42) tail " + staleTail);
        // Above the routed leaf: 5a with a stale tail must still run past D.
        final byte[] above = buffer(staleTail, 0x5A);
        assertKey(null, seek(reader, node.trie.root, above, 1, false), "lowerBound(5a) tail " + staleTail);
        // A zero continuation is judged on its valid bytes only: 10 00 advances, whatever follows it.
        final byte[] continuation = buffer(staleTail, 0x10, 0x00);
        assertKey(key(0x50), seek(reader, zero.root, continuation, 2, false), "lowerBound(10 00) tail " + staleTail);
        // An exact key in an oversized buffer is still exact.
        final byte[] exact = buffer(staleTail, 0x10);
        assertKey(key(0x10), seek(reader, zero.root, exact, 1, false), "lowerBound(10) tail " + staleTail);
        assertKey(key(0x50), seek(reader, zero.root, exact, 1, true), "upperBound(10) tail " + staleTail);
        // The empty prefix of a non-empty buffer is the empty key.
        assertKey(key(0x10), seek(reader, zero.root, exact, 0, false), "lowerBound(<empty>) tail " + staleTail);
      }
    }
  }

  // ======================================================================
  // Fixtures.
  // ======================================================================

  /** One span node over the bits {1, 5, 6}: A {10, 11}, B {50, 51}, C {52, 53}, D {54, 55}. */
  private FourLeafNode fourLeafNode() {
    final HOTLeafPage a = leaf(0x10, 0x11);
    final HOTLeafPage b = leaf(0x50, 0x51);
    final HOTLeafPage c = leaf(0x52, 0x53);
    final HOTLeafPage d = leaf(0x54, 0x55);
    // Sparse partial keys over (bit 1, bit 5, bit 6): A 000, B 100, C 101, D 110.
    final HOTIndirectPage node = HOTIndirectPage.createSpanNode(nextPageKey++, 1, 0, bitMask(1, 5, 6),
        new int[] {0b000, 0b100, 0b101, 0b110}, new PageReference[] {ref(a), ref(b), ref(c), ref(d)}, 1);
    return new FourLeafNode(trie(node, a, b, c, d), node, a, b, c, d);
  }

  private record FourLeafNode(Trie trie, HOTIndirectPage node, HOTLeafPage a, HOTLeafPage b, HOTLeafPage c,
      HOTLeafPage d) {
  }

  /** A trie and the sorted keys it stores. */
  private record Trie(PageReference root, List<byte[]> oracle) {
  }

  private Trie trie(final Page rootPage, final HOTLeafPage... leavesInOrder) {
    final PageReference root = ref(rootPage);
    final List<byte[]> oracle = new ArrayList<>();
    for (final HOTLeafPage leaf : leavesInOrder) {
      for (int i = 0; i < leaf.getEntryCount(); i++) {
        oracle.add(leaf.getKey(i));
      }
    }
    for (int i = 1; i < oracle.size(); i++) {
      assertTrue(Arrays.compareUnsigned(oracle.get(i - 1), oracle.get(i)) < 0, "fixture keys must ascend");
    }
    // Every fixture must be a trie the production detector and the test validator both accept:
    // a seek result on a malformed trie proves nothing about the reader.
    assertEquals(List.of(), HOTMalformedSubtreeDetector.detect(root, PageReference::getPage), "malformed fixture");
    assertEquals(List.of(), HOTInvariantValidator.validate(root, mock(StorageEngineReader.class)).violations(),
        "invalid fixture");
    return new Trie(root, oracle);
  }

  private HOTLeafPage leaf(final int... oneByteKeys) {
    final byte[][] keys = new byte[oneByteKeys.length][];
    for (int i = 0; i < keys.length; i++) {
      keys[i] = key(oneByteKeys[i]);
    }
    return leaf(keys);
  }

  private HOTLeafPage leaf(final byte[]... keys) {
    final HOTLeafPage leaf = new HOTLeafPage(nextPageKey++, 1, IndexType.CAS);
    leaves.add(leaf);
    for (final byte[] key : keys) {
      assertTrue(leaf.put(key, VALUE), "fixture key must fit its leaf");
    }
    return leaf;
  }

  private static PageReference ref(final Page page) {
    final PageReference reference = new PageReference();
    reference.setPage(page);
    return reference;
  }

  /**
   * A reader over swizzled in-memory pages. A reader without a transaction intent log memoizes
   * resolved first keys in the parent node; a writer-backed one resolves every first key by a
   * leftmost descent. Both must give the same answers.
   */
  private static HOTTrieReader reader(final boolean firstKeyMemo) {
    final StorageEngineReader storage = mock(StorageEngineReader.class);
    when(storage.hasTrxIntentLog()).thenReturn(!firstKeyMemo);
    return new HOTTrieReader(storage);
  }

  /** The single-mask extraction mask of a node whose discriminative bits all lie in key bytes 0-7. */
  private static long bitMask(final int... absoluteBits) {
    long mask = 0L;
    for (final int bit : absoluteBits) {
      mask |= 1L << (63 - bit);
    }
    return mask;
  }

  private static byte[] key(final int... bytes) {
    final byte[] key = new byte[bytes.length];
    for (int i = 0; i < bytes.length; i++) {
      key[i] = (byte) bytes[i];
    }
    return key;
  }

  /** The given key bytes followed by seven stale bytes that are not part of the search key. */
  private static byte[] buffer(final int staleTail, final int... keyBytes) {
    final byte[] buffer = new byte[keyBytes.length + 7];
    Arrays.fill(buffer, (byte) staleTail);
    for (int i = 0; i < keyBytes.length; i++) {
      buffer[i] = (byte) keyBytes[i];
    }
    return buffer;
  }

  // ======================================================================
  // Oracle.
  // ======================================================================

  /**
   * Every probe of the fixture's key universe against the sorted-set oracle: the empty key, all one-
   * and two-byte keys, and every stored key followed by one to three zero bytes or by {@code 00 01}.
   * One-byte probes also check the range that starts at them, open-ended and bounded.
   */
  private static void assertEveryProbeMatchesTheOracle(final HOTTrieReader reader, final Trie trie) {
    assertSeekMatchesOracle(reader, trie, new byte[0]);
    for (int first = 0; first < 256; first++) {
      final byte[] one = key(first);
      assertSeekMatchesOracle(reader, trie, one);
      assertRange(reader, trie, one, null);
      assertRange(reader, trie, one, trie.oracle.get(trie.oracle.size() / 2));
      for (int second = 0; second < 256; second++) {
        assertSeekMatchesOracle(reader, trie, key(first, second));
      }
    }
    for (final byte[] stored : trie.oracle) {
      assertSeekMatchesOracle(reader, trie, stored);
      for (int zeros = 1; zeros <= 3; zeros++) {
        assertSeekMatchesOracle(reader, trie, Arrays.copyOf(stored, stored.length + zeros));
      }
      final byte[] zeroThenOne = Arrays.copyOf(stored, stored.length + 2);
      zeroThenOne[zeroThenOne.length - 1] = 0x01;
      assertSeekMatchesOracle(reader, trie, zeroThenOne);
    }
    assertKeys(trie.oracle, scan(reader, trie.root, null, null), "unbounded range");
  }

  private static void assertSeekMatchesOracle(final HOTTrieReader reader, final Trie trie, final byte[] probe) {
    assertSeek(reader, trie, probe, keyAt(trie.oracle, lowerIndex(trie.oracle, probe, false)),
        keyAt(trie.oracle, lowerIndex(trie.oracle, probe, true)));
  }

  /** Assert both bounds, after checking the expectation itself against the sorted-set oracle. */
  private static void assertSeek(final HOTTrieReader reader, final Trie trie, final byte[] probe,
      final byte[] expectedLower, final byte[] expectedUpper) {
    assertBound(keyAt(trie.oracle, lowerIndex(trie.oracle, probe, false)), expectedLower,
        "test expectation for lowerBound", probe);
    assertBound(keyAt(trie.oracle, lowerIndex(trie.oracle, probe, true)), expectedUpper,
        "test expectation for upperBound", probe);
    assertBound(expectedLower, seek(reader, trie.root, probe, probe.length, false), "lowerBound", probe);
    assertBound(expectedUpper, seek(reader, trie.root, probe, probe.length, true), "upperBound", probe);
  }

  /** The message is built only on a mismatch: the exhaustive sweeps call this millions of times. */
  private static void assertBound(final byte[] expected, final byte[] actual, final String operation,
      final byte[] probe) {
    if (!Arrays.equals(expected, actual)) {
      fail(operation + "(" + hex(probe) + ") must be " + hex(expected) + " but was " + hex(actual));
    }
  }

  private static byte[] seek(final HOTTrieReader reader, final PageReference root, final byte[] probe,
      final int probeLength, final boolean upper) {
    final HOTTrieReader.LowerBoundResult result = upper
        ? reader.upperBound(root, probe, probeLength)
        : reader.lowerBound(root, probe, probeLength);
    if (result.leaf == null) {
      assertEquals(-1, result.indexInLeaf, "an exhausted seek carries no entry index");
      return null;
    }
    // The fixture pages are heap-held and never evicted, so the stamp cannot move under the read.
    final byte[] key = result.leaf.getKey(result.indexInLeaf);
    assertTrue(reader.validateCurrentLeaf(), "in-memory fixture leaves are never reclaimed");
    assertSame(result.leaf, reader.currentLeafPage(), "the reader must be positioned on the leaf it returned");
    return key;
  }

  private static List<byte[]> scan(final HOTTrieReader reader, final PageReference root, final byte[] from,
      final byte[] to) {
    final List<byte[]> keys = new ArrayList<>();
    try (HOTRangeCursor cursor = reader.range(root, from, to)) {
      while (cursor.hasNext()) {
        keys.add(cursor.next().keyBytes());
      }
    }
    return keys;
  }

  private static void assertRange(final HOTTrieReader reader, final Trie trie, final byte[] from, final byte[] to) {
    final List<byte[]> expected = expectedRange(trie.oracle, from, to);
    final List<byte[]> actual = scan(reader, trie.root, from, to);
    boolean equal = expected.size() == actual.size();
    for (int i = 0; equal && i < expected.size(); i++) {
      equal = Arrays.equals(expected.get(i), actual.get(i));
    }
    if (!equal) {
      fail("range(" + hex(from) + ", " + hex(to) + ") must be " + hex(expected) + " but was " + hex(actual));
    }
  }

  private static List<byte[]> expectedRange(final List<byte[]> oracle, final byte[] from, final byte[] to) {
    final int first = lowerIndex(oracle, from, false);
    final int afterLast = to == null
        ? oracle.size()
        : lowerIndex(oracle, to, true);
    return oracle.subList(first, Math.max(first, afterLast));
  }

  /** Index of the first oracle key {@code >= probe}, or {@code > probe} when {@code strict}. */
  private static int lowerIndex(final List<byte[]> oracle, final byte[] probe, final boolean strict) {
    int low = 0;
    int high = oracle.size();
    while (low < high) {
      final int middle = (low + high) >>> 1;
      final int comparison = Arrays.compareUnsigned(oracle.get(middle), probe);
      if (comparison < 0 || strict && comparison == 0) {
        low = middle + 1;
      } else {
        high = middle;
      }
    }
    return low;
  }

  private static byte[] keyAt(final List<byte[]> oracle, final int index) {
    return index == oracle.size()
        ? null
        : oracle.get(index);
  }

  private static void assertKey(final byte[] expected, final byte[] actual, final String description) {
    if (!Arrays.equals(expected, actual)) {
      fail(description + " must be " + hex(expected) + " but was " + hex(actual));
    }
  }

  private static void assertKeys(final List<byte[]> expected, final List<byte[]> actual, final String description) {
    boolean equal = expected.size() == actual.size();
    for (int i = 0; equal && i < expected.size(); i++) {
      equal = Arrays.equals(expected.get(i), actual.get(i));
    }
    if (!equal) {
      fail(description + " must be " + hex(expected) + " but was " + hex(actual));
    }
  }

  private static String hex(final List<byte[]> keys) {
    final StringBuilder text = new StringBuilder(keys.size() * 4 + 2).append('[');
    for (int i = 0; i < keys.size(); i++) {
      if (i > 0) {
        text.append(' ');
      }
      text.append(hex(keys.get(i)));
    }
    return text.append(']').toString();
  }

  private static String hex(final byte[] key) {
    return key == null
        ? "END"
        : key.length == 0
            ? "<empty>"
            : HEX.formatHex(key);
  }
}
