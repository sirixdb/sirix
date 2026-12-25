/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.cache;

import io.sirix.cache.CompactImagePool.Block;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.lang.foreign.MemorySegment;
import java.lang.foreign.ValueLayout;
import java.util.ArrayList;
import java.util.List;
import java.util.SplittableRandom;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicLong;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * MEM-304's safety while decoders, readers and reliefs of one full class run at once: an image that
 * a reader guards keeps its block, so the bytes it reads stay those of its own key although every
 * block of the class is evicted and leased again many times over.
 */
final class CompactImageReliefConcurrencyTest {

  private static final int THREADS = 4;

  private static final int READS_PER_THREAD = 20_000;

  private static final int IMAGE_BYTES = 4_096;

  /**
   * Twice the blocks of the class, so that about every second read is a decode into an evicted block.
   */
  private static final int KEYS = 128;

  @Test
  @Timeout(120)
  @DisplayName("MEM-304: an image a reader guards keeps its bytes while its class is relieved and leased again")
  void aGuardedImageKeepsItsBytes() throws Exception {
    final FrameSlotAllocator allocator = new FrameSlotAllocator(32L * 1024L * 1024L);
    // One slab unit: 64 blocks of this class, and no room to grow.
    final CompactImagePool pool = new CompactImagePool(allocator, 2L * CompactImagePool.slabUnitBytes() - 1L);
    final ShardedPageCache<CompactImagePageStub> cache = new ShardedPageCache<>(64L * 1024L * 1024L);
    final AtomicLong reliefs = new AtomicLong();
    final CyclicBarrier start = new CyclicBarrier(THREADS);
    final ExecutorService readers = Executors.newFixedThreadPool(THREADS);
    try {
      final List<Future<?>> runs = new ArrayList<>();
      for (int thread = 0; thread < THREADS; thread++) {
        final long seed = thread;
        runs.add(readers.submit(() -> {
          final SplittableRandom random = new SplittableRandom(seed);
          start.await();
          for (int read = 0; read < READS_PER_THREAD; read++) {
            readOne(cache, pool, reliefs, 1L + random.nextInt(KEYS));
          }
          return null;
        }));
      }
      for (final Future<?> run : runs) {
        run.get();
      }
      assertTrue(reliefs.get() > KEYS, "the class was relieved over and over: " + reliefs.get());
      assertEquals(cache.size(), pool.leasedBlockCount(), "every evicted image gave its block back");
    } finally {
      readers.shutdownNow();
      cache.clear();
      pool.shutdown();
      allocator.shutdown();
    }
  }

  private static void readOne(final ShardedPageCache<CompactImagePageStub> cache, final CompactImagePool pool,
      final AtomicLong reliefs, final long key) {
    final CompactImagePageStub image = cache.getOrLoadAndGuard(MemCachePageStub.keyOf(key), _ -> {
      final Block block = CompactImagePool.leaseImage(pool, classIndex -> {
        final boolean relieved = cache.evictOneCompactImageOfClass(pool, classIndex);
        if (relieved) {
          reliefs.incrementAndGet();
        }
        return relieved;
      }, IMAGE_BYTES);
      if (block == null) {
        // Another decoder took the freed block: the engine reads through scratch then.
        return null;
      }
      final MemorySegment bytes = block.segment();
      for (long offset = 0; offset < IMAGE_BYTES; offset += Long.BYTES) {
        bytes.set(ValueLayout.JAVA_LONG, offset, key);
      }
      return new CompactImagePageStub(key, IMAGE_BYTES, block, _ -> {
      });
    });
    if (image == null) {
      return;
    }
    try {
      final MemorySegment bytes = image.imageBytes();
      for (long offset = 0; offset < IMAGE_BYTES; offset += Long.BYTES) {
        assertEquals(key, bytes.get(ValueLayout.JAVA_LONG, offset), "a guarded image shows its own bytes");
      }
    } finally {
      image.releaseGuard();
    }
  }
}
