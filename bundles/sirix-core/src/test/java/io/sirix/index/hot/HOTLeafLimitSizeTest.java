/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.index.hot;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.sirix.index.IndexType;
import io.sirix.index.hot.page.HOTIndirectPage;
import io.sirix.index.hot.page.HOTLeafPage;
import io.sirix.page.PageReference;
import io.sirix.spec.Verifies;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Set;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.Test;

/**
 * Two leaves merge exactly when the leaf that holds the slots of both is not longer than the limit.
 * That leaf is built here from the slots themselves. Its keys share the prefix of the union, which
 * is shorter than the prefix of either leaf, or nothing at all.
 */
final class HOTLeafLimitSizeTest {
  private static final IndexType KIND = IndexType.CHANGE_LOG;
  /** The third child belongs to another branch and never merges. */
  private static final int GROUP_OF_THE_OTHER_BRANCH = 0x80;

  private record Slot(byte[] key, byte[] value) {
  }

  @Test
  @Verifies("FMT-237")
  void aPairMergesExactlyWhenItsUnionFits() {
    int pairs = 0;
    for (final int shared : new int[] {0, 1, 7}) {
      for (final int filler : new int[] {0, 1, 13}) {
        for (int left = 1; left <= 4; left++) {
          for (int right = 1; right <= 4; right++) {
            final List<Slot> first = slots(shared, 0, filler, left);
            final List<Slot> second = slots(shared, 0x20, 2 * filler, right);
            final int size = sizeOfTheUnion(first, second);
            final String context = shared + " shared, " + filler + " more, " + left + " and " + right + " slots";
            assertTrue(merges(first, second, shared, size), context);
            assertTrue(!merges(first, second, shared, size - 1), context);
            pairs++;
          }
        }
      }
    }
    assertEquals(144, pairs);
  }

  /** The shared bytes, the group of the leaf, bytes that only this leaf shares, and a number. */
  private static List<Slot> slots(final int shared, final int group, final int filler, final int count) {
    final List<Slot> slots = new ArrayList<>(count);
    for (int slot = 0; slot < count; slot++) {
      final byte[] key = new byte[shared + 1 + filler + 1];
      Arrays.fill(key, 0, shared, (byte) 2);
      key[shared] = (byte) group;
      Arrays.fill(key, shared + 1, key.length - 1, (byte) 0x11);
      key[key.length - 1] = (byte) slot;
      final byte[] value = new byte[3 + 5 * slot];
      Arrays.fill(value, (byte) (group + slot));
      slots.add(new Slot(key, value));
    }
    return slots;
  }

  private static HOTLeafPage leaf(final long pageKey, final List<Slot> slots) {
    final HOTLeafPage leaf = new HOTLeafPage(pageKey, 1, KIND);
    for (final Slot slot : slots) {
      assertTrue(leaf.put(slot.key, slot.value));
    }
    return leaf;
  }

  private static int sizeOfTheUnion(final List<Slot> first, final List<Slot> second) {
    final List<Slot> all = new ArrayList<>(first);
    all.addAll(second);
    final HOTLeafPage union = leaf(1, all);
    try {
      union.compact();
      return union.getUsedSlotsSize();
    } finally {
      union.close();
    }
  }

  private static boolean merges(final List<Slot> first, final List<Slot> second, final int shared, final int limit) {
    final AtomicLong allocator = new AtomicLong(1);
    final List<Slot> third = slots(shared, GROUP_OF_THE_OTHER_BRANCH, 0, 1);
    final PageReference[] children = new PageReference[3];
    final Set<HOTLeafPage> leaves = Collections.newSetFromMap(new IdentityHashMap<>());
    int child = 0;
    try {
      for (final List<Slot> slots : List.of(first, second, third)) {
        final HOTLeafPage leaf = leaf(allocator.getAndIncrement(), slots);
        leaves.add(leaf);
        children[child] = new PageReference();
        children[child++].setPage(leaf);
      }
      final int branch = shared * Byte.SIZE;
      final HOTIndirectPage parent = HOTBulkBuilder.assembleIndirect(new int[] {branch, branch + 2},
          new int[] {0, 1, 2}, children, 1, 1, KIND, allocator::getAndIncrement);
      final List<PageReference> dropped = new ArrayList<>();
      final HOTIndirectPage result =
          HOTIncrementalInsert.consolidateNodeLeaves(parent, HOTLeafPage.MAX_ENTRIES, 2, KIND,
              allocator::getAndIncrement, dropped, new HOTLeafPage[HOTIndirectPage.MAX_NODE_ENTRIES], (key, common) -> {
                // The limit may depend on what the keys of the union share.
                assertEquals(shared, common);
                assertEquals(shared, Arrays.mismatch(key, second.getFirst().key));
                return limit;
              });
      if (result.getNumChildren() == 3) {
        assertSame(parent, result);
        assertTrue(dropped.isEmpty());
        return false;
      }
      assertEquals(2, result.getNumChildren());
      assertEquals(2, dropped.size());
      final HOTLeafPage merged = (HOTLeafPage) result.getChildReference(0).getPage();
      leaves.add(merged);
      assertEquals(first.size() + second.size(), merged.getEntryCount());
      assertEquals(shared, merged.getCommonPrefixLen());
      return true;
    } finally {
      for (final HOTLeafPage leaf : leaves) {
        if (!leaf.isClosed()) {
          leaf.close();
        }
      }
    }
  }
}
