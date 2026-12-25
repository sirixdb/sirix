/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.cache;

import io.sirix.cache.CompactImagePool.Block;
import io.sirix.cache.FrameSlotAllocator.FrameSlot;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * MEM-301: the ceiling of the pool an allocator hands out is the smaller of the owner's
 * {@code HOT_IMAGES} share and an eighth of the allocator budget, so slabs that stay charged until
 * shutdown (MEM-302) cannot take the page frames' budget.
 *
 * <p>
 * The slabs are counted, never timed. The share follows the heap of this JVM and is read from the
 * same policy the engine reads; the fixtures need it to be at least the eighth they expect.
 */
final class CompactImagePoolCeilingTest {

  private static final long MIB = 1024L * 1024L;

  private static final int LARGEST_FRAME = 64 * 1024;

  private static long heapShare() {
    return HeapCacheBudget.global().bytes(HeapCacheBudget.Pool.HOT_IMAGES);
  }

  /** Lease blocks of every image size given until the pool refuses each of them. */
  private static List<Block> fill(final CompactImagePool pool, final int... imageBytes) {
    final List<Block> held = new ArrayList<>();
    for (final int bytes : imageBytes) {
      Block block;
      while ((block = pool.lease(bytes)) != null) {
        held.add(block);
      }
    }
    return held;
  }

  @Test
  @DisplayName("MEM-301: a 256 MiB budget under a large heap share gives the pool 32 MiB of slabs and no more")
  void theSlabsStayWithinAnEighthOfTheBudget() {
    assertTrue(heapShare() >= 32L * MIB, "the fixture needs a heap whose HOT_IMAGES share is the larger ceiling");
    final FrameSlotAllocator allocator = new FrameSlotAllocator(256L * MIB);
    final CompactImagePool pool = allocator.compactImages();
    final List<Block> held = fill(pool, 60_000, 4_096, 200_000);
    try {
      assertEquals(32L * MIB, pool.slabBytes(), "slabs reserved against a 256 MiB budget");
      assertEquals(pool.slabBytes(), allocator.getPhysicalMemoryBytes(), "and they are all that is reserved");
    } finally {
      held.forEach(Block::close);
      allocator.shutdown();
    }
  }

  @Test
  @DisplayName("MEM-301: after the pool was full, idle slabs leave the frames seven eighths of the budget less the reserves")
  void aFullPoolLeavesThePageFramesTheirBudget() {
    final long budget = 64L * MIB;
    assertTrue(heapShare() >= budget, "the fixture needs a heap share that could take the whole budget");
    final FrameSlotAllocator allocator = new FrameSlotAllocator(budget);
    final List<FrameSlot> frames = new ArrayList<>();
    try {
      final CompactImagePool pool = allocator.compactImages();
      // The production sequence of issue 1503: every image was decoded and closed again.
      fill(pool, 60_000).forEach(Block::close);

      final long frameLimit = budget - budget / 8 - allocator.oversizedHeadroomBytes();
      FrameSlot frame;
      while ((frame = allocator.allocateSlot(LARGEST_FRAME)) != null) {
        frames.add(frame);
      }
      assertEquals((frameLimit - budget / 8) / LARGEST_FRAME, frames.size(),
          "64 KiB frames a scan can own beside the idle slabs");
    } finally {
      frames.forEach(FrameSlot::close);
      allocator.shutdown();
    }
  }

  @Test
  @DisplayName("MEM-301: the share is the ceiling where it is the smaller one, as at the engine's default sizes")
  void theSmallerOfShareAndEighthIsTheCeiling() {
    final long budget = 16L * heapShare();
    final FrameSlotAllocator allocator = new FrameSlotAllocator(budget);
    try {
      final CompactImagePool pool = allocator.compactImages();
      assertSame(pool, allocator.compactImages());
      assertEquals(heapShare(), pool.shareBytes(), "an eighth of the budget is twice the share, so the share decides");
    } finally {
      allocator.shutdown();
    }
  }

  @Test
  @DisplayName("MEM-301: a decode that is the first user of an allocator finds the ceiling of its default budget")
  void theFirstUserOfAnAllocatorFindsItsCeiling() {
    final FrameSlotAllocator allocator = new FrameSlotAllocator();
    try {
      final Block block = allocator.compactImages().lease(4_096);
      assertNotNull(block, "the pool serves an image before anything else used the allocator");
      block.close();
      assertEquals(Math.min(heapShare(), allocator.getMaxBufferSize() / 8), allocator.compactImages().shareBytes());
    } finally {
      allocator.shutdown();
    }
  }

  @Test
  @DisplayName("MEM-301: the pool of an allocator that has shut down refuses every lease and reserves nothing")
  void aShutDownAllocatorHandsOutARefusingPool() {
    final FrameSlotAllocator allocator = new FrameSlotAllocator(64L * MIB);
    final Block served = allocator.compactImages().lease(4_096);
    assertNotNull(served, "the live allocator serves the same lease");
    served.close();
    allocator.shutdown();
    assertNull(allocator.compactImages().lease(4_096));
    assertEquals(0L, allocator.getPhysicalMemoryBytes());
  }
}
