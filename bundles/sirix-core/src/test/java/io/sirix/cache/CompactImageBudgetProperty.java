/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.cache;

import io.sirix.cache.CompactImagePool.Block;
import io.sirix.cache.FrameSlotAllocator.FrameSlot;
import net.jqwik.api.Arbitraries;
import net.jqwik.api.Arbitrary;
import net.jqwik.api.ForAll;
import net.jqwik.api.Property;
import net.jqwik.api.Provide;

import java.lang.foreign.MemorySegment;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.List;
import java.util.SplittableRandom;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * MEM-101 and MEM-301 over any mix of work: page frames, cache-owned slabs, aggregation grants and
 * compact images share one budget, and what they reserve together never exceeds it.
 *
 * <p>
 * The model is the plain sum of what the test holds. From it follows both sides of the contract:
 * the reservations cover what is held and stay within the budget, and a page frame is refused only
 * when the frames and slabs that are held, plus the most the compact-image pool may ever keep,
 * leave no room for it below the frame limit. The second side is what a pool without a ceiling from
 * the budget breaks: its idle slabs refuse frames although nobody holds an image.
 */
final class CompactImageBudgetProperty {

  private static final long MIB = 1024L * 1024L;

  private static final long BUDGET = 64L * MIB;

  private static final int OPERATIONS = 8;

  /** Requests per operation: enough for a few operations of one kind to reach that kind's limit. */
  private static final int BURST = 96;

  @Property(tries = 60)
  void reservationsStayWithinTheBudgetUnderAnyMix(@ForAll("operations") final List<Integer> operations,
      @ForAll final long seed) {
    final long poolCeiling = Math.min(HeapCacheBudget.global().bytes(HeapCacheBudget.Pool.HOT_IMAGES), BUDGET / 8);
    final Run run = new Run(new SplittableRandom(seed), poolCeiling);
    try {
      for (final int operation : operations) {
        run.apply(operation);
        run.check();
      }
    } finally {
      run.close();
    }
  }

  @Provide
  Arbitrary<List<Integer>> operations() {
    return Arbitraries.integers().between(0, OPERATIONS - 1).list().ofMinSize(1).ofMaxSize(40);
  }

  private static final class Run {
    private final FrameSlotAllocator allocator = new FrameSlotAllocator(BUDGET);
    private final CompactImagePool pool = allocator.compactImages();
    private final long frameLimit = BUDGET - BUDGET / 8 - allocator.oversizedHeadroomBytes();
    private final SplittableRandom random;
    private final long poolCeiling;
    private final Deque<Block> images = new ArrayDeque<>();
    private final Deque<FrameSlot> frames = new ArrayDeque<>();
    private final List<MemorySegment> slabs = new ArrayList<>();
    private final Deque<ScratchLease> aggregation = new ArrayDeque<>();
    private final AggregationGrant grant = allocator.aggregationBudget().acquire(BUDGET / 8, BUDGET / 8);
    private long imageBytes;
    private long frameBytes;
    private long slabBytes;
    private long poolPeak;

    private Run(final SplittableRandom random, final long poolCeiling) {
      this.random = random;
      this.poolCeiling = poolCeiling;
    }

    private void apply(final int operation) {
      switch (operation) {
        case 0, 1 -> leaseImages(1 + random.nextInt(CompactImagePool.MAX_BLOCK_BYTES));
        case 2 -> closeImages();
        case 3 ->
          allocateFrames(FrameSlotAllocator.SIZE_CLASSES[random.nextInt(FrameSlotAllocator.SIZE_CLASSES.length)]);
        case 4 -> allocateFrames(FrameSlotAllocator.SIZE_CLASSES[FrameSlotAllocator.SIZE_CLASSES.length - 1]);
        case 5 -> closeFrames();
        case 6 -> toggleSlab();
        default -> toggleAggregation();
      }
    }

    private void leaseImages(final int bytes) {
      for (int i = 0; i < BURST; i++) {
        final Block block = pool.lease(bytes);
        if (block != null) {
          images.add(block);
          imageBytes += block.segment().byteSize();
        }
      }
    }

    private void closeImages() {
      for (int left = images.size() / 2; images.size() > left;) {
        final Block block = images.poll();
        imageBytes -= block.segment().byteSize();
        block.close();
      }
    }

    private void allocateFrames(final long bytes) {
      for (int i = 0; i < BURST; i++) {
        final FrameSlot frame = allocator.allocateSlot(bytes);
        if (frameBytes + slabBytes + poolCeiling + bytes <= frameLimit) {
          assertNotNull(frame,
              () -> "a frame of " + bytes + " B refused while " + frameBytes + " B of frames, " + slabBytes
                  + " B of slabs and " + imageBytes + " B of images are held; the pool keeps " + pool.slabBytes()
                  + " B");
        }
        if (frame == null) {
          return;
        }
        frames.add(frame);
        frameBytes += bytes;
      }
    }

    private void closeFrames() {
      for (int left = frames.size() / 2; frames.size() > left;) {
        final FrameSlot frame = frames.poll();
        frameBytes -= frame.segment().byteSize();
        frame.close();
      }
    }

    private void toggleSlab() {
      if (slabs.size() == 4) {
        final MemorySegment slab = slabs.removeFirst();
        slabBytes -= slab.byteSize();
        allocator.releaseSlab(slab);
        return;
      }
      final MemorySegment slab = allocator.allocateSlab(MIB);
      if (slab != null) {
        slabs.add(slab);
        slabBytes += slab.byteSize();
      }
    }

    private void toggleAggregation() {
      if (aggregation.size() == 4) {
        aggregation.poll().close();
      } else {
        aggregation.add(grant.borrow(MIB));
      }
    }

    private void check() {
      final long reserved = allocator.getPhysicalMemoryBytes();
      assertTrue(reserved <= BUDGET, () -> reserved + " B reserved of a budget of " + BUDGET);
      assertTrue(allocator.nonExecutionCommittedBytes() <= BUDGET - BUDGET / 8, "the execution floor is untouched");
      assertTrue(reserved >= frameBytes + slabBytes + imageBytes, "every byte that is held is reserved");
      final long poolBytes = pool.slabBytes();
      assertTrue(poolBytes <= poolCeiling, () -> poolBytes + " B of pool slabs, ceiling " + poolCeiling);
      assertTrue(poolBytes >= poolPeak, "slabs stay charged until shutdown (MEM-302)");
      assertTrue(poolBytes >= imageBytes, "an image lives in a charged slab");
      poolPeak = poolBytes;
    }

    private void close() {
      images.forEach(Block::close);
      frames.forEach(FrameSlot::close);
      slabs.forEach(allocator::releaseSlab);
      aggregation.forEach(ScratchLease::close);
      grant.close();
      allocator.scratch().reclaimAllIdle();
      allocator.shutdown();
      assertEquals(0L, allocator.getPhysicalMemoryBytes(), "shutdown refunds every reservation");
    }
  }
}
