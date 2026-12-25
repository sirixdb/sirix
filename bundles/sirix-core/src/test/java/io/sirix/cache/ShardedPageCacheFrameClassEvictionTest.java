/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.cache;

import io.sirix.cache.CompactImagePool.Block;
import io.sirix.index.hot.page.HOTMiniPage;
import io.sirix.page.PageReference;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * MEM-103 slot relief in one cache: {@link ShardedPageCache#evictOneFrameOfClass} evicts exactly
 * one unguarded page holding a frame of the requested class, gives a hot page its second chance
 * first, never touches guarded pages or frames of other classes, counts a page whose retirement
 * fails, and leaves the cache usable by other threads.
 */
final class ShardedPageCacheFrameClassEvictionTest {

  private static final long FOUR_KIB = 4096L;
  private static final long SIXTY_FOUR_KIB = 64L * 1024L;
  private static final int SIXTY_FOUR = 4;

  private static ShardedPageCache<CacheablePage> cache() {
    return new ShardedPageCache<>(64L << 20);
  }

  @Test
  void mem103HeapBackedHotMiniPagesNeverRelieveFrameSlots() {
    final ShardedPageCache<CacheablePage> cache = cache();
    final HOTMiniPage page = HOTMiniPage.append(null, 1L, 1, new byte[] {1}, 0L, null);
    try {
      assertTrue(page.getActualMemorySize() > 0L);
      cache.put(new PageReference().setKey(1L).revisionCacheKey(1), page);
      for (int classIdx = 0; classIdx < FrameSlotAllocator.SIZE_CLASSES.length; classIdx++) {
        assertFalse(cache.evictOneFrameOfClass(classIdx));
      }
      assertFalse(page.isClosed());
      assertEquals(1L, cache.size());
    } finally {
      cache.close();
    }
  }

  @Test
  @DisplayName("MEM-301: compact-image relief never takes a page that holds a frame or heap bytes")
  void compactImageReliefNeverTakesOtherPages() {
    final ShardedPageCache<CacheablePage> cache = cache();
    final FramePageStub frame = FramePageStub.ofFrame(1, SIXTY_FOUR_KIB).cachedIn(cache);
    final HOTMiniPage mini = HOTMiniPage.append(null, 2L, 1, new byte[] {1}, 0L, null);
    try {
      cache.put(new PageReference().setKey(2L).revisionCacheKey(1), mini);
      for (int classIndex = 0; classIndex < CompactImagePool.CLASS_COUNT; classIndex++) {
        assertFalse(cache.evictOneCompactImageOfClass(classIndex), "class " + classIndex);
      }
      assertFalse(cache.evictOneCompactImageOfClass(CompactImagePool.CLASS_COUNT),
          "nothing holds a block of a class past the last one");
      assertFalse(frame.isClosed());
      assertFalse(mini.isClosed());
      assertEquals(2L, cache.size());
    } finally {
      cache.close();
    }
  }

  @Test
  @DisplayName("MEM-103: exactly one unguarded frame of the class is evicted; guarded pages and other classes stay")
  void exactlyOneUnguardedFrameOfTheClassIsEvicted() {
    final ShardedPageCache<CacheablePage> cache = cache();
    final FramePageStub guarded = FramePageStub.ofFrame(1, SIXTY_FOUR_KIB).cachedIn(cache).guarded();
    final FramePageStub small = FramePageStub.ofFrame(2, FOUR_KIB).cachedIn(cache);
    final FramePageStub first = FramePageStub.ofFrame(3, SIXTY_FOUR_KIB).cachedIn(cache);
    final FramePageStub second = FramePageStub.ofFrame(4, SIXTY_FOUR_KIB).cachedIn(cache);

    assertTrue(cache.evictOneFrameOfClass(SIXTY_FOUR));

    assertEquals(1, (first.isClosed()
        ? 1
        : 0)
        + (second.isClosed()
            ? 1
            : 0),
        "exactly one page of the class");
    assertFalse(guarded.isClosed(), "a guarded page is never evicted");
    assertFalse(small.isClosed(), "a frame of another class is never evicted");
    assertEquals(3L, cache.size());

    assertTrue(cache.evictOneFrameOfClass(SIXTY_FOUR), "the other unguarded page goes next");
    assertFalse(cache.evictOneFrameOfClass(SIXTY_FOUR), "only the guarded page of the class is left");
    assertFalse(guarded.isClosed());
    assertFalse(small.isClosed());
    assertTrue(cache.evictOneFrameOfClass(0), "the 4 KiB page is a frame of class 0");
    assertTrue(small.isClosed());
  }

  @Test
  @DisplayName("MEM-103: a hot page of the class gets its second chance, then is evicted in the same call")
  void aHotPageIsReprievedOnceThenEvicted() {
    final ShardedPageCache<CacheablePage> cache = cache();
    final FramePageStub hot = FramePageStub.ofFrame(1, SIXTY_FOUR_KIB).cachedIn(cache).hot();

    assertTrue(cache.evictOneFrameOfClass(SIXTY_FOUR));

    assertTrue(hot.isClosed());
    assertEquals(0L, cache.size());
  }

  @Test
  @DisplayName("MEM-103: an empty cache or one without the class evicts nothing")
  void nothingToEvict() {
    final ShardedPageCache<CacheablePage> cache = cache();
    assertFalse(cache.evictOneFrameOfClass(SIXTY_FOUR));
    FramePageStub.ofFrame(1, FOUR_KIB).cachedIn(cache);
    assertFalse(cache.evictOneFrameOfClass(SIXTY_FOUR));
    assertEquals(1L, cache.size());
  }

  @Test
  @DisplayName("MEM-103: a page whose retirement fails is still evicted and the failure is counted")
  void aRetirementFailureIsCounted() {
    final ShardedPageCache<CacheablePage> cache = cache();
    FramePageStub.failingOnClose(1, SIXTY_FOUR_KIB).cachedIn(cache);
    final long failuresBefore = ShardedPageCache.evictionRetirementFailureCount();

    assertTrue(cache.evictOneFrameOfClass(SIXTY_FOUR));

    assertEquals(failuresBefore + 1L, ShardedPageCache.evictionRetirementFailureCount());
    assertEquals(0L, cache.size());
  }

  @Test
  @DisplayName("MEM-304: an image whose teardown fails is still evicted and the failure is counted")
  void aFailedTeardownOfACompactImageIsCounted() {
    final FrameSlotAllocator allocator = new FrameSlotAllocator(32L * 1024L * 1024L);
    final CompactImagePool pool = new CompactImagePool(allocator, CompactImagePool.slabUnitBytes());
    try {
      final ShardedPageCache<CacheablePage> cache = cache();
      final Block block = pool.lease(SIXTY_FOUR_KIB);
      final int classIndex = block.classIndex();
      final CompactImagePageStub image = new CompactImagePageStub(1, SIXTY_FOUR_KIB, block, _ -> {
      }).failingOnClose();
      cache.put(MemCachePageStub.keyOf(1), image);
      image.clearHot();
      final long failuresBefore = ShardedPageCache.evictionRetirementFailureCount();

      boolean evicted = false;
      for (int blocks = pool.blocksOfClass(classIndex); blocks > 0 && !evicted; blocks--) {
        evicted = cache.evictOneCompactImageOfClass(pool, classIndex);
      }

      assertTrue(evicted, "the refused lease gets its block although the teardown failed");
      assertEquals(failuresBefore + 1L, ShardedPageCache.evictionRetirementFailureCount());
      assertEquals(0L, cache.size());
      assertEquals(0, pool.leasedBlockCount());
    } finally {
      pool.shutdown();
      allocator.shutdown();
    }
  }

  @Test
  @DisplayName("MEM-103: slot relief counts the entry it evicts, in a cache with no cap")
  void slotReliefCountsTheEvictedEntry() {
    final ShardedPageCache<CacheablePage> cache = new ShardedPageCache<>(0L);
    FramePageStub.ofFrame(1, SIXTY_FOUR_KIB).cachedIn(cache);
    final long countedBefore = ShardedPageCache.getCacheEvictions();

    assertTrue(cache.evictOneFrameOfClass(SIXTY_FOUR));

    assertEquals(0L, cache.size());
    assertTrue(ShardedPageCache.getCacheEvictions() - countedBefore >= 1L,
        "a slot the allocator recycled came from an entry the cache dropped, and that is an eviction");
  }

  @Test
  @DisplayName("MEM-103: slot relief leaves the cache's eviction open to other threads")
  void slotReliefReleasesTheEvictionLock() throws Exception {
    final ShardedPageCache<CacheablePage> cache = cache();
    FramePageStub.ofFrame(1, SIXTY_FOUR_KIB).cachedIn(cache);
    final FramePageStub other = FramePageStub.ofFrame(2, SIXTY_FOUR_KIB).cachedIn(cache);
    assertTrue(cache.evictOneFrameOfClass(SIXTY_FOUR));
    final ExecutorService executor = Executors.newSingleThreadExecutor();
    try {
      final Future<Boolean> elsewhere = executor.submit(() -> cache.evictOneFrameOfClass(SIXTY_FOUR));
      assertTimeoutPreemptively(Duration.ofSeconds(2), () -> assertTrue(elsewhere.get()));
      assertTrue(other.isClosed() || cache.size() == 0L);
    } finally {
      executor.shutdownNow();
      executor.awaitTermination(10, TimeUnit.SECONDS);
    }
  }
}
