/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.cache;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.ResourceLock;

import java.lang.foreign.MemorySegment;
import java.lang.foreign.ValueLayout;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The compact-image pool's own contract, beyond the account of MEM-301/302 that
 * {@link CompactImageAccountTest} checks: the size-class table, block reuse and exclusivity, the
 * refusal of a double release, key replacement in the cache half, terminal shutdown, rollback of a
 * failed mapping, the engine's relief of a refused lease, and the allocator shutdown that owns the
 * engine's pool.
 */
@ResourceLock("FrameSlotAllocator.pressureListener")
final class CompactImagePoolTest {

  private static final long MIB = 1024L * 1024L;
  private static final long UNIT = CompactImagePool.SLAB_UNIT_BYTES;

  private static FrameSlotAllocator newAllocator() {
    return new FrameSlotAllocator(32L * MIB);
  }

  @Test
  @DisplayName("every size up to the largest block has a class whose block holds it with bounded slack")
  void everySizeHasAClassWithBoundedSlack() {
    int previousClass = 0;
    for (int size = 1; size <= CompactImagePool.MAX_BLOCK_BYTES; size++) {
      final int block = CompactImagePool.blockBytesFor(size);
      final int classIndex = CompactImagePool.classIndexFor(size);
      assertTrue(block >= size, "block " + block + " holds size " + size);
      final int slackBound = size <= CompactImagePool.MIN_BLOCK_BYTES * 8
          ? CompactImagePool.MIN_BLOCK_BYTES
          : Integer.highestOneBit(size - 1) / 8;
      assertTrue(block - size < slackBound, "slack of size " + size + " in block " + block);
      assertTrue(classIndex >= previousClass && classIndex < CompactImagePool.CLASS_COUNT,
          "classes ascend with size: " + size);
      assertEquals(block, CompactImagePool.blockBytesOfClass(classIndex),
          "class " + classIndex + " serves size " + size);
      previousClass = classIndex;
    }
    assertEquals(CompactImagePool.CLASS_COUNT - 1, previousClass, "the largest size uses the last class");
  }

  @Test
  @DisplayName("a class's slab is the smallest whole number of slab units holding two of its blocks")
  void everySlabIsWholeUnitsHoldingTwoBlocks() {
    for (int classIndex = 0; classIndex < CompactImagePool.CLASS_COUNT; classIndex++) {
      final int block = CompactImagePool.blockBytesOfClass(classIndex);
      final long slab = CompactImagePool.slabBytesOfClass(block);
      assertEquals(0L, slab % UNIT, "class " + classIndex);
      assertTrue(slab >= 2L * block, "class " + classIndex + " holds two blocks");
      assertTrue(slab == UNIT || slab - UNIT < 2L * block, "class " + classIndex + " takes no unit it does not need");
    }
  }

  @Test
  @DisplayName("a released block is leased again before another slab is mapped")
  void aReleasedBlockIsLeasedAgain() {
    final FrameSlotAllocator allocator = newAllocator();
    final CompactImagePool pool = new CompactImagePool(allocator, 4 * UNIT);
    try {
      final CompactImagePool.Block first = pool.lease(3000);
      assertNotNull(first);
      assertEquals(3072L, first.segment().byteSize(), "the block of the 3,000-byte request");
      assertTrue(first.isLeased());
      final long address = first.segment().address();
      final long mapped = pool.slabBytes();
      first.close();
      assertFalse(first.isLeased());
      final CompactImagePool.Block second = pool.lease(2900);
      assertNotNull(second);
      assertEquals(address, second.segment().address(), "the free block is reused");
      assertEquals(mapped, pool.slabBytes(), "no slab was mapped for the reuse");
      second.run();
      assertEquals(0, pool.leasedBlockCount());
    } finally {
      pool.shutdown();
      allocator.shutdown();
    }
  }

  @Test
  @DisplayName("releasing a block that is not leased is refused")
  void aDoubleReleaseIsRefused() {
    final FrameSlotAllocator allocator = newAllocator();
    final CompactImagePool pool = new CompactImagePool(allocator, 4 * UNIT);
    try {
      final CompactImagePool.Block block = pool.lease(100);
      assertNotNull(block);
      block.close();
      assertThrows(IllegalStateException.class, block::close);
      assertThrows(IllegalStateException.class, block::run);
      assertEquals(0, pool.leasedBlockCount(), "the refused release changed nothing");
    } finally {
      pool.shutdown();
      allocator.shutdown();
    }
  }

  @Test
  @DisplayName("the pool refuses a lease above its largest block and rejects a size that is not positive")
  void leaseBounds() {
    final FrameSlotAllocator allocator = newAllocator();
    final CompactImagePool pool = new CompactImagePool(allocator, 4 * UNIT);
    try {
      assertNull(pool.lease(CompactImagePool.MAX_BLOCK_BYTES + 1L));
      assertEquals(0L, pool.slabBytes(), "an oversized request maps nothing");
      assertThrows(IllegalArgumentException.class, () -> pool.lease(0L));
      assertThrows(IllegalArgumentException.class, () -> pool.lease(-1L));
      assertThrows(IllegalArgumentException.class, () -> pool.decode(1L, 0L));
      assertThrows(IllegalArgumentException.class, () -> new CompactImagePool(allocator, -1L));
      final CompactImagePool.Block largest = pool.lease(CompactImagePool.MAX_BLOCK_BYTES);
      assertNotNull(largest, "the largest block is served");
      largest.close();
    } finally {
      pool.shutdown();
      allocator.shutdown();
    }
  }

  @Test
  @DisplayName("a pool with a zero share refuses every lease and decodes into scratch")
  void aZeroShareRefusesEverything() {
    final FrameSlotAllocator allocator = newAllocator();
    final CompactImagePool pool = new CompactImagePool(allocator, 0L);
    try {
      assertNull(pool.lease(64));
      final CompactImagePool.Image image = pool.decode(1L, 64);
      assertTrue(image.scratchBacked());
      assertFalse(image.retainedByCache());
      assertEquals(64L, image.bytes());
      assertTrue(image.segment().byteSize() >= 64L);
      image.close();
      assertEquals(0L, pool.slabBytes());
      assertEquals(0, pool.cachedImageCount());
    } finally {
      pool.shutdown();
      allocator.shutdown();
    }
  }

  @Test
  @DisplayName("concurrent leases never hand one block to two holders")
  void concurrentLeasesAreExclusive() throws InterruptedException {
    final FrameSlotAllocator allocator = newAllocator();
    final CompactImagePool pool = new CompactImagePool(allocator, 8 * UNIT);
    final int threads = 8;
    final int rounds = 20_000;
    final CountDownLatch start = new CountDownLatch(1);
    final AtomicReference<Throwable> failure = new AtomicReference<>();
    final AtomicInteger served = new AtomicInteger();
    final List<Thread> workers = new ArrayList<>();
    try {
      for (int t = 0; t < threads; t++) {
        final long tag = t + 1L;
        final Thread worker = new Thread(() -> {
          try {
            start.await();
            for (int i = 0; i < rounds; i++) {
              final CompactImagePool.Block block = pool.lease(64 + (i & 3) * 512);
              if (block == null) {
                continue;
              }
              final MemorySegment bytes = block.segment();
              bytes.set(ValueLayout.JAVA_LONG, 0L, tag);
              Thread.onSpinWait();
              if (bytes.get(ValueLayout.JAVA_LONG, 0L) != tag) {
                throw new AssertionError("block at " + bytes.address() + " was handed to two holders");
              }
              served.incrementAndGet();
              block.close();
            }
          } catch (final Throwable e) {
            failure.compareAndSet(null, e);
          }
        });
        workers.add(worker);
        worker.start();
      }
      start.countDown();
      for (final Thread worker : workers) {
        worker.join();
      }
      if (failure.get() != null) {
        throw new AssertionError(failure.get());
      }
      assertEquals(threads * rounds, served.get(), "the share holds every concurrent lease");
      assertEquals(0, pool.leasedBlockCount(), "every block came back");
    } finally {
      pool.shutdown();
      allocator.shutdown();
    }
  }

  @Test
  @DisplayName("a hit returns the cached image with one more guard; each guard closes once")
  void aHitAddsAGuard() {
    final FrameSlotAllocator allocator = newAllocator();
    final CompactImagePool pool = new CompactImagePool(allocator, 4 * UNIT);
    try {
      final CompactImagePool.Image first = pool.decode(7L, 2000);
      final CompactImagePool.Image second = pool.decode(7L, 2000);
      assertSame(first, second, "the same cached image");
      assertTrue(first.retainedByCache());
      assertFalse(first.scratchBacked());
      assertEquals(1, pool.cachedImageCount());
      assertEquals(2000L, pool.cachedImageBytes());
      first.close();
      second.close();
      assertThrows(IllegalStateException.class, first::close, "a third close has no guard to drop");
      assertEquals(1, pool.cachedImageCount(), "a closed image stays cached");
      assertEquals(1, pool.leasedBlockCount(), "and keeps its block");
    } finally {
      pool.shutdown();
      allocator.shutdown();
    }
  }

  @Test
  @DisplayName("a decode of a cached key with another size replaces the entry; a guarded old image stays readable")
  void aKeyWithAnotherSizeReplacesTheEntry() {
    final FrameSlotAllocator allocator = newAllocator();
    final CompactImagePool pool = new CompactImagePool(allocator, 4 * UNIT);
    try {
      final CompactImagePool.Image unguarded = pool.decode(1L, 1000);
      unguarded.close();
      final CompactImagePool.Image replacement = pool.decode(1L, 3000);
      assertEquals(3000L, replacement.bytes());
      assertTrue(replacement.retainedByCache());
      assertEquals(1, pool.cachedImageCount());
      assertEquals(3000L, pool.cachedImageBytes());
      assertEquals(1, pool.leasedBlockCount(), "the unguarded old image gave its block back");

      final CompactImagePool.Image guarded = pool.decode(2L, 1000);
      guarded.segment().set(ValueLayout.JAVA_LONG, 0L, 42L);
      final CompactImagePool.Image newer = pool.decode(2L, 5000);
      assertFalse(guarded.retainedByCache(), "the old image left the cache");
      assertEquals(1000L, guarded.bytes());
      assertEquals(42L, guarded.segment().get(ValueLayout.JAVA_LONG, 0L), "its holder still reads it");
      assertEquals(2, pool.cachedImageCount());
      assertEquals(8000L, pool.cachedImageBytes());
      assertEquals(3, pool.leasedBlockCount());
      guarded.close();
      assertEquals(2, pool.leasedBlockCount(), "the last guard of the old image gave its block back");
      replacement.close();
      newer.close();
    } finally {
      pool.shutdown();
      allocator.shutdown();
    }
  }

  @Test
  @DisplayName("shutdown is terminal and idempotent; afterwards leases are refused and late closes ignored")
  void shutdownIsTerminal() {
    final FrameSlotAllocator allocator = newAllocator();
    final CompactImagePool pool = new CompactImagePool(allocator, 4 * UNIT);
    try {
      final CompactImagePool.Block lease = pool.lease(512);
      final CompactImagePool.Image cached = pool.decode(3L, 512);
      final CompactImagePool.Image scratch = new CompactImagePool(allocator, 0L).decode(4L, 512);
      assertNotNull(lease);
      assertTrue(pool.slabBytes() > 0L);
      pool.shutdown();
      assertEquals(0L, pool.slabBytes());
      assertEquals(0, pool.cachedImageCount());
      assertEquals(0L, pool.cachedImageBytes());
      assertNull(pool.lease(512), "a stopped pool leases nothing");
      assertThrows(IllegalStateException.class, () -> pool.decode(5L, 512));
      lease.close();
      cached.close();
      scratch.close();
      pool.shutdown();
      allocator.scratch().reclaimAllIdle();
      assertEquals(0L, allocator.getPhysicalMemoryBytes(), "the account was refunded once");
    } finally {
      pool.shutdown();
      allocator.shutdown();
    }
  }

  @Test
  @DisplayName("a mapping that fails after the reservation leaves no charge and no admitted bytes")
  void aFailedMappingIsRolledBack() {
    final FrameSlotAllocator allocator = newAllocator();
    final FailingMemory memory = new FailingMemory(FrameSlotAllocator.virtualMemory());
    final CompactImagePool pool = new CompactImagePool(allocator, 4 * UNIT, memory);
    try {
      allocator.scratch();
      final long committed = allocator.getPhysicalMemoryBytes();
      memory.fail = true;
      assertThrows(OutOfMemoryError.class, () -> pool.lease(512));
      assertEquals(0L, pool.slabBytes(), "the admission was rolled back");
      assertEquals(committed, allocator.getPhysicalMemoryBytes(), "the reservation was refunded");
      memory.fail = false;
      final CompactImagePool.Block block = pool.lease(512);
      assertNotNull(block, "the pool still grows once the platform maps again");
      assertEquals(UNIT, pool.slabBytes());
      block.close();
    } finally {
      pool.shutdown();
      allocator.shutdown();
    }
  }

  @Test
  @DisplayName("a refused engine lease evicts one image of the requested class, then is served from it")
  void theEngineReliefServesARefusedLease() {
    final FrameSlotAllocator allocator = newAllocator();
    final CompactImagePool pool = new CompactImagePool(allocator, UNIT);
    final List<CompactImagePool.Block> held = new ArrayList<>();
    try {
      CompactImagePool.Block block;
      while ((block = CompactImagePool.leaseImage(pool, null, 60_000)) != null) {
        held.add(block);
      }
      assertEquals(4, held.size(), "one slab unit holds four 64 KiB blocks");
      final int[] asked = {-1};
      final CompactImagePool.Relief refusing = classIndex -> {
        asked[0] = classIndex;
        return false;
      };
      assertNull(CompactImagePool.leaseImage(pool, refusing, 60_000), "nothing evicted, nothing served");
      assertEquals(CompactImagePool.classIndexFor(60_000), asked[0], "the relief is asked for the requested class");
      final CompactImagePool.Relief evicting = classIndex -> {
        held.removeFirst().close();
        return true;
      };
      final CompactImagePool.Block relieved = CompactImagePool.leaseImage(pool, evicting, 60_000);
      assertNotNull(relieved, "the evicted image's block serves the lease");
      held.add(relieved);
      assertEquals(UNIT, pool.slabBytes(), "the account did not grow");
      asked[0] = -1;
      final CompactImagePool.Block small = CompactImagePool.leaseImage(pool, refusing, 0);
      assertNull(small, "a zero-length image takes the smallest class, which the full account refuses");
      assertEquals(0, asked[0], "the smallest class was asked for");
      assertNull(CompactImagePool.leaseImage(pool, refusing, CompactImagePool.MAX_BLOCK_BYTES + 1L));
    } finally {
      held.forEach(CompactImagePool.Block::close);
      pool.shutdown();
      allocator.shutdown();
    }
  }

  @Test
  @DisplayName("allocator shutdown refuses while a compact image holds a pool block, then refunds the pool")
  void allocatorShutdownOwnsTheEnginePool() {
    final FrameSlotAllocator allocator = newAllocator();
    final CompactImagePool pool = allocator.compactImages();
    assertSame(pool, allocator.compactImages(), "one pool per initialization");
    final CompactImagePool.Block block = pool.lease(4096);
    assertNotNull(block);
    final IllegalStateException refused = assertThrows(IllegalStateException.class, allocator::shutdown);
    assertTrue(refused.getMessage().contains("compact images"), refused.getMessage());
    assertEquals(UNIT, pool.slabBytes(), "the refused shutdown kept the pool");
    block.close();
    allocator.shutdown();
    assertEquals(0L, pool.slabBytes(), "shutdown refunded the pool's slabs");
    assertEquals(0L, allocator.getPhysicalMemoryBytes());
  }

  /** A platform whose next mappings fail while {@link #fail} is set. */
  private static final class FailingMemory implements VirtualMemory {
    private final VirtualMemory delegate;
    private volatile boolean fail;

    FailingMemory(final VirtualMemory delegate) {
      this.delegate = delegate;
    }

    @Override
    public MemorySegment reserve(final long bytes) {
      if (fail) {
        throw new OutOfMemoryError("injected mapping failure");
      }
      return delegate.reserve(bytes);
    }

    @Override
    public boolean commitFresh(final MemorySegment slot) {
      return delegate.commitFresh(slot);
    }

    @Override
    public boolean release(final MemorySegment region) {
      return delegate.release(region);
    }

    @Override
    public long osPageBytes() {
      return delegate.osPageBytes();
    }

    @Override
    public boolean releaseRun(final MemorySegment run) {
      return delegate.releaseRun(run);
    }

    @Override
    public boolean recharge(final MemorySegment run) {
      return delegate.recharge(run);
    }
  }
}
