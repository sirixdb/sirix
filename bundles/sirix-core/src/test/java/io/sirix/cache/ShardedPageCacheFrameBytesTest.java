/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.cache;

import io.sirix.index.IndexType;
import io.sirix.index.hot.page.HOTLeafPage;
import io.sirix.page.PageReference;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.lang.foreign.Arena;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * MEM-202 — the frame bytes of a cache are the allocator frames its entries hold; the heap a HOT
 * leaf retains counts towards the cache's weight (and so towards a cap, MEM-201) and not towards
 * the frame bytes its share of a byte shortfall is computed from.
 */
@DisplayName("ShardedPageCache frame bytes")
final class ShardedPageCacheFrameBytesTest {

  private static final long NO_CAP = 0L;
  private static final long LEAF_BYTES = HOTLeafPage.DEFAULT_SIZE;

  private static PageReference keyFor(final long key) {
    return new PageReference().setKey(key).setDatabaseId(0).setResourceId(0);
  }

  private static HOTLeafPage hotLeaf(final Arena arena, final long pageKey, final int sideReferences) {
    final HOTLeafPage leaf = new HOTLeafPage(pageKey, 1, IndexType.PROJECTION, arena.allocate(LEAF_BYTES), null,
        new char[HOTLeafPage.MAX_ENTRIES], 0, 0);
    for (int index = 0; index < sideReferences; index++) {
      leaf.setPageReference(index, new PageReference().setKey(index + 1L));
    }
    return leaf;
  }

  @Test
  @DisplayName("MEM-202: a page without retained heap counts the same as weight and as frame bytes")
  void aPageWithoutRetainedHeapCountsItsWeight() {
    final ShardedPageCache<CacheablePage> cache = new ShardedPageCache<>(NO_CAP);
    assertEquals(0L, cache.getCurrentFrameBytes(), "an empty cache holds no frame");

    cache.put(keyFor(1), MemCachePageStub.weighing(1, 4096L));
    cache.put(keyFor(2), MemCachePageStub.weighing(2, 8192L));

    assertEquals(12288L, cache.getCurrentWeightBytes());
    assertEquals(12288L, cache.getCurrentFrameBytes());
    cache.clear();
    assertEquals(0L, cache.getCurrentFrameBytes(), "a cleared cache holds no frame");
  }

  @Test
  @DisplayName("MEM-202: the heap a HOT leaf retains is part of the weight and not of the frame bytes")
  void retainedHeapIsNotFrameBytes() {
    try (Arena arena = Arena.ofConfined()) {
      final ShardedPageCache<HOTLeafPage> cache = new ShardedPageCache<>(NO_CAP);
      final HOTLeafPage plain = hotLeaf(arena, 1, 0);
      final HOTLeafPage withSideReferences = hotLeaf(arena, 2, 40);

      cache.put(keyFor(1), plain);
      cache.put(keyFor(2), withSideReferences);

      assertEquals(2 * LEAF_BYTES, cache.getCurrentFrameBytes());
      assertEquals(
          2 * LEAF_BYTES + plain.estimatedRetainedHeapBytes() + withSideReferences.estimatedRetainedHeapBytes(),
          cache.getCurrentWeightBytes());
      assertTrue(cache.getCurrentWeightBytes() > cache.getCurrentFrameBytes());

      cache.clear();
      cache.put(keyFor(3), hotLeaf(arena, 3, 0));
      assertEquals(LEAF_BYTES, cache.getCurrentFrameBytes(), "nothing of the cleared leaves' heap is left");
      cache.clear();
    }
  }

  @Test
  @DisplayName("MEM-202: a page counts its frame and its heap whichever way it entered the cache")
  void aPageCountsHoweverItEntered() {
    try (Arena arena = Arena.ofConfined()) {
      final ShardedPageCache<HOTLeafPage> cache = new ShardedPageCache<>(NO_CAP);
      final HOTLeafPage put = hotLeaf(arena, 1, 2);
      final HOTLeafPage putIfAbsent = hotLeaf(arena, 2, 4);
      final HOTLeafPage computed = hotLeaf(arena, 3, 6);
      final HOTLeafPage loaded = hotLeaf(arena, 4, 8);
      long heap = 0L;

      cache.put(keyFor(1), put);
      heap += put.estimatedRetainedHeapBytes();
      assertEquals(LEAF_BYTES, cache.getCurrentFrameBytes());
      assertEquals(LEAF_BYTES + heap, cache.getCurrentWeightBytes());

      cache.putIfAbsent(keyFor(2), putIfAbsent);
      heap += putIfAbsent.estimatedRetainedHeapBytes();
      assertEquals(2 * LEAF_BYTES, cache.getCurrentFrameBytes(), "a page put if absent");
      assertEquals(2 * LEAF_BYTES + heap, cache.getCurrentWeightBytes());

      assertSame(computed, cache.get(keyFor(3), (_, _) -> computed));
      heap += computed.estimatedRetainedHeapBytes();
      assertEquals(3 * LEAF_BYTES, cache.getCurrentFrameBytes(), "a page computed on a miss");
      assertEquals(3 * LEAF_BYTES + heap, cache.getCurrentWeightBytes());

      assertSame(loaded, cache.getOrLoadAndGuard(keyFor(4), _ -> loaded));
      loaded.releaseGuard();
      heap += loaded.estimatedRetainedHeapBytes();
      assertEquals(4 * LEAF_BYTES, cache.getCurrentFrameBytes(), "a page loaded and guarded");
      assertEquals(4 * LEAF_BYTES + heap, cache.getCurrentWeightBytes());
      cache.clear();
    }
  }

  @Test
  @DisplayName("MEM-202: frame bytes follow a replacement whose heap changed, a removal and an eviction")
  void frameBytesFollowEveryChangeOfTheCharge() {
    try (Arena arena = Arena.ofConfined()) {
      final ShardedPageCache<HOTLeafPage> cache = new ShardedPageCache<>(NO_CAP);
      final HOTLeafPage first = hotLeaf(arena, 1, 0);
      final HOTLeafPage second = hotLeaf(arena, 2, 3);
      final HOTLeafPage third = hotLeaf(arena, 3, 5);
      cache.put(keyFor(1), first);
      cache.put(keyFor(2), second);
      cache.put(keyFor(3), third);
      assertEquals(3 * LEAF_BYTES, cache.getCurrentFrameBytes());

      // A re-put is the publication boundary of a changed page: its heap grew, its frame did not.
      final long weightBefore = cache.getCurrentWeightBytes();
      for (int index = 0; index < 20; index++) {
        first.setPageReference(index, new PageReference().setKey(index + 1L));
      }
      cache.put(keyFor(1), first);
      assertTrue(cache.getCurrentWeightBytes() > weightBefore, "the replacement weighs more");
      assertEquals(3 * LEAF_BYTES, cache.getCurrentFrameBytes(), "and holds the same frames");

      // Another page takes the key of one whose heap differs.
      final HOTLeafPage successor = hotLeaf(arena, 4, 9);
      cache.put(keyFor(3), successor);
      assertEquals(3 * LEAF_BYTES, cache.getCurrentFrameBytes(), "a successor holds the frames its predecessor held");
      assertEquals(3 * LEAF_BYTES + first.estimatedRetainedHeapBytes() + second.estimatedRetainedHeapBytes()
          + successor.estimatedRetainedHeapBytes(), cache.getCurrentWeightBytes());

      cache.remove(keyFor(2));
      second.close();
      assertEquals(2 * LEAF_BYTES, cache.getCurrentFrameBytes(), "a removal gives its frame back");

      assertEquals(LEAF_BYTES, cache.evictBytesUnderPressure(1L), "one leaf is evicted");
      assertEquals(LEAF_BYTES, cache.getCurrentFrameBytes(), "an eviction gives its frame back");
      assertEquals(LEAF_BYTES + (first.isClosed()
          ? successor.estimatedRetainedHeapBytes()
          : first.estimatedRetainedHeapBytes()), cache.getCurrentWeightBytes(),
          "weight and frame bytes stay consistent");
      cache.clear();
      assertEquals(0L, cache.getCurrentFrameBytes());
      assertEquals(0L, cache.getCurrentWeightBytes());
    }
  }
}
