/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.index.hot;

import io.sirix.index.IndexType;
import io.sirix.index.hot.page.HOTIndirectPage;
import io.sirix.index.hot.page.HOTLeafPage;
import io.sirix.page.PageReference;
import org.junit.jupiter.api.Test;

import java.util.concurrent.atomic.AtomicLong;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Fail-closed height accounting for pure incremental HOT structural primitives. */
final class HOTIncrementalHeightResolutionTest {

  @Test
  void splitRefusesAnUnresolvedHalfInsteadOfCountingItAsAHeightZeroLeaf() {
    final HOTLeafPage rightLeaf = leaf(1, 0x80);
    final PageReference unresolvedTallLeft = new PageReference();
    unresolvedTallLeft.setKey(100);
    final HOTIndirectPage node = HOTIndirectPage.createBiNode(2, 1, 0, unresolvedTallLeft, swizzle(rightLeaf), 2);

    try {
      assertThrows(IllegalStateException.class,
          () -> HOTIncrementalInsert.splitIndirect(node, 2, IndexType.PATH, new AtomicLong(10)::getAndIncrement));
    } finally {
      rightLeaf.close();
    }
  }

  @Test
  void rangeCompressionRefusesAnyUnresolvedDirectChild() {
    final HOTLeafPage first = leaf(20, 0x00);
    final HOTLeafPage second = leaf(21, 0x40);
    final HOTLeafPage fourth = leaf(23, 0xC0);
    final PageReference unresolvedTallThird = new PageReference();
    unresolvedTallThird.setKey(200);
    final HOTIndirectPage node =
        HOTIndirectPage.createMultiNode(24, 1, 0, 0xC000_0000_0000_0000L, new int[] {0, 1, 2, 3},
            new PageReference[] {swizzle(first), swizzle(second), unresolvedTallThird, swizzle(fourth)}, 3);

    try {
      assertThrows(IllegalStateException.class, () -> HOTIncrementalInsert.compressChildRange(node, 0, 4, 2,
          IndexType.PATH, new AtomicLong(30)::getAndIncrement));
    } finally {
      first.close();
      second.close();
      fourth.close();
    }
  }

  /** FMT-311 clause 3: only the halves of the split below may come without a page, as leaves. */
  @Test
  void aHalfOfTheSplitBelowMayComeWithoutItsPageAndNoOtherChildMay() {
    final HOTLeafPage first = leaf(40, 0x00);
    final HOTLeafPage half = leaf(41, 0x20);
    final HOTLeafPage last = leaf(43, 0xC0);
    final PageReference unresolved = new PageReference();
    unresolved.setKey(300);
    final PageReference leafLeftAlone = new PageReference();
    leafLeftAlone.setKey(301);

    try {
      final HOTIndirectPage inMemory = threeChildren(swizzle(first), swizzle(half), swizzle(last));
      final HOTIncrementalInsert.BiNode split = HOTIncrementalInsert.splitIndirectWithSlotReplaceAndInsertion(inMemory,
          0, swizzle(first), 0b001, leafLeftAlone, 2, IndexType.PATH, new AtomicLong(50)::getAndIncrement);
      assertEquals(2, split.height(), "three leaves below one node, and a leaf alone beside it");

      final HOTIndirectPage withUnread = threeChildren(swizzle(first), unresolved, swizzle(last));
      assertThrows(IllegalStateException.class,
          () -> HOTIncrementalInsert.splitIndirectWithSlotReplaceAndInsertion(withUnread, 0, swizzle(first), 0b001,
              leafLeftAlone, 2, IndexType.PATH, new AtomicLong(60)::getAndIncrement),
          "a child which the node held is not known without its page");
    } finally {
      first.close();
      half.close();
      last.close();
    }
  }

  /** A node of stored height 2 on the key bits 0, 1 and 2, so that no child is known as a leaf by it. */
  private static HOTIndirectPage threeChildren(final PageReference first, final PageReference second,
      final PageReference last) {
    return HOTIndirectPage.createMultiNode(44, 1, 0, 0xE000_0000_0000_0000L, new int[] {0b000, 0b010, 0b100},
        new PageReference[] {first, second, last}, 2);
  }

  private static HOTLeafPage leaf(final long pageKey, final int key) {
    final HOTLeafPage leaf = new HOTLeafPage(pageKey, 1, IndexType.PATH);
    assertTrue(leaf.put(new byte[] {(byte) key}, new byte[] {(byte) key}));
    return leaf;
  }

  private static PageReference swizzle(final HOTLeafPage leaf) {
    final PageReference reference = new PageReference();
    reference.setPage(leaf);
    return reference;
  }
}
