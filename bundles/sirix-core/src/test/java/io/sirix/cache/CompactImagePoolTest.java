/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.cache;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.ResourceLock;
import org.slf4j.LoggerFactory;

import java.lang.foreign.MemorySegment;
import java.lang.foreign.ValueLayout;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.IdentityHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.SplittableRandom;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNotSame;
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
      final int[] asked = {-1};
      assertNull(CompactImagePool.leaseImage(pool, classIndex -> {
        asked[0] = classIndex;
        return true;
      }, 64), "a zero share serves no engine lease either");
      assertEquals(-1, asked[0], "a zero share carves no block, so the relief has nothing to free");
      final CompactImagePool.Image image = pool.decode(1L, 64);
      assertTrue(image.scratchBacked());
      assertFalse(image.retainedByCache());
      assertEquals(64L, image.bytes());
      assertEquals(64L, image.segment().byteSize(),
          "a scratch-backed handle shows its image, not the size-classed buffer behind it");
      image.close();
      assertEquals(0L, pool.slabBytes());
      assertEquals(0, pool.cachedImageCount());
    } finally {
      pool.shutdown();
      allocator.shutdown();
    }
  }

  @Test
  @DisplayName("a share below one slab unit is read as zero, never rounded up to one")
  void aSubUnitShareIsReadAsZero() {
    final FrameSlotAllocator allocator = newAllocator();
    final CompactImagePool pool = new CompactImagePool(allocator, UNIT - 1L);
    try {
      assertEquals(0L, pool.shareBytes(), "a share that cannot fund one whole slab unit funds nothing");
      assertNull(pool.lease(CompactImagePool.MIN_BLOCK_BYTES), "even the smallest block needs a whole slab unit");
      final CompactImagePool.Image image = pool.decode(1L, CompactImagePool.MIN_BLOCK_BYTES);
      assertTrue(image.scratchBacked(), "a decode the account cannot place lands in scratch");
      assertFalse(image.retainedByCache());
      image.close();
      assertEquals(0L, pool.slabBytes(), "nothing is mapped, so nothing is charged above the share");
      assertEquals(0, pool.cachedImageCount());
    } finally {
      pool.shutdown();
      allocator.shutdown();
    }
  }

  @Test
  @DisplayName("a refused class is noted once; a share the owner set to zero is not noted at all")
  void aRefusedClassIsNotedOncePerClassAndNeverForADisabledShare() {
    final FrameSlotAllocator allocator = newAllocator();
    final CompactImagePool disabled = new CompactImagePool(allocator, 0L);
    final CompactImagePool oneUnit = new CompactImagePool(allocator, UNIT);
    final Logger logger = (Logger) LoggerFactory.getLogger(CompactImagePool.class);
    final Level previous = logger.getLevel();
    final ListAppender<ILoggingEvent> log = new ListAppender<>();
    log.start();
    logger.addAppender(log);
    logger.setLevel(Level.WARN);
    try {
      assertNull(CompactImagePool.leaseImage(disabled, null, 600L), "a zero share refuses every lease");
      assertNull(CompactImagePool.leaseImage(disabled, null, 5_000L));
      assertEquals(List.of(), warnings(log), "retention the owner switched off is no shortfall to report");

      // One slab unit, carved into 1,024-byte blocks by the first lease: no other class can grow.
      final CompactImagePool.Block carved = CompactImagePool.leaseImage(oneUnit, null, 600L);
      assertNotNull(carved, "a share of one slab unit carves the class of the first lease");
      // 5,000 B and 5,100 B share the 5,120-byte class; 10,000 B takes the 10,240-byte class.
      assertNull(CompactImagePool.leaseImage(oneUnit, null, 5_000L), "the account cannot grow a second class");
      assertNull(CompactImagePool.leaseImage(oneUnit, null, 5_100L), "the same class is refused again");
      assertNull(CompactImagePool.leaseImage(oneUnit, null, 10_000L));
      carved.close();

      final List<String> noted = warnings(log);
      assertEquals(2, noted.size(), "one line per refused class, whatever the number of refusals: " + noted);
      assertTrue(noted.get(0).contains("5120 B"), noted.get(0));
      assertTrue(noted.get(0).contains(UNIT + " B"), "the share an operator would raise: " + noted.get(0));
      assertTrue(noted.get(1).contains("10240 B"), noted.get(1));
    } finally {
      logger.setLevel(previous);
      logger.detachAppender(log);
      log.stop();
      oneUnit.shutdown();
      disabled.shutdown();
      allocator.shutdown();
    }
  }

  private static List<String> warnings(final ListAppender<ILoggingEvent> log) {
    return log.list.stream()
                   .filter(event -> event.getLevel() == Level.WARN)
                   .map(ILoggingEvent::getFormattedMessage)
                   .toList();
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
      assertThrows(IllegalStateException.class, unguarded::segment,
          "the replaced image holds no memory of its own any more");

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
      assertEquals(-1, asked[0], "the smallest class carved no block, so no cached image can hold one");
      assertNull(CompactImagePool.leaseImage(pool, refusing, CompactImagePool.MAX_BLOCK_BYTES + 1L));
    } finally {
      held.forEach(CompactImagePool.Block::close);
      pool.shutdown();
      allocator.shutdown();
    }
  }

  @Test
  @DisplayName("a cached image a reader holds again is never evicted; the evicted key decodes anew")
  void aGuardedHitIsNeverEvicted() {
    final FrameSlotAllocator allocator = newAllocator();
    final CompactImagePool pool = new CompactImagePool(allocator, UNIT);
    try {
      final CompactImagePool.Image[] images = new CompactImagePool.Image[5];
      for (int key = 1; key <= 4; key++) {
        images[key] = pool.decode(key, 60_000);
        images[key].segment().set(ValueLayout.JAVA_LONG, 0L, key);
      }
      for (int key = 1; key <= 4; key++) {
        images[key].close();
      }
      // Key 1 released first, so it heads the eviction order until a reader holds it again.
      assertSame(images[1], pool.decode(1L, 60_000));
      final CompactImagePool.Image fifth = pool.decode(5L, 60_000);
      assertSame(images[2], fifth, "the least recently released unguarded image was evicted, not the held one");
      assertEquals(1L, images[1].segment().get(ValueLayout.JAVA_LONG, 0L), "the held image kept its bytes");
      assertTrue(images[1].retainedByCache());
      assertEquals(60_000L, pool.evictedImageBytes());
      final CompactImagePool.Image again = pool.decode(2L, 60_000);
      assertNotSame(fifth, again, "the evicted key is a miss, not the image that took its block");
      assertFalse(again.scratchBacked(), "key 3 was evicted for it");
      assertEquals(4, pool.cachedImageCount());
      final CompactImagePool.Image full = pool.decode(6L, 60_000);
      assertSame(images[4], full, "key 4 is the only unguarded image left");
      final CompactImagePool.Image overflow = pool.decode(7L, 60_000);
      assertTrue(overflow.scratchBacked(), "every image of the class is held, so the decode falls back");
      for (final CompactImagePool.Image image : List.of(images[1], fifth, again, full, overflow)) {
        image.close();
      }
    } finally {
      pool.shutdown();
      allocator.shutdown();
    }
  }

  @Test
  @DisplayName("a closed image shows no bytes, and the image that evicts it takes its handle; a guarded one keeps both")
  void aClosedImageShowsNoBytes() {
    final FrameSlotAllocator allocator = newAllocator();
    final CompactImagePool pool = new CompactImagePool(allocator, UNIT);
    try {
      final CompactImagePool.Image first = pool.decode(1L, 60_000);
      first.segment().set(ValueLayout.JAVA_LONG, 0L, 11L);
      first.close();
      assertTrue(first.retainedByCache(), "a closed image stays cached until it is evicted");
      assertThrows(IllegalStateException.class, first::segment,
          "a handle is valid from its decode until its close, cached or not");

      // One slab unit holds four 64 KiB blocks: three more guarded images fill the class.
      final CompactImagePool.Image second = pool.decode(2L, 60_000);
      final CompactImagePool.Image third = pool.decode(3L, 60_000);
      final CompactImagePool.Image fourth = pool.decode(4L, 60_000);
      second.segment().set(ValueLayout.JAVA_LONG, 0L, 22L);
      final CompactImagePool.Image fifth = pool.decode(5L, 58_000);
      assertSame(first, fifth, "the evicted image's handle serves the image that evicted it");
      assertEquals(60_000L, pool.evictedImageBytes());
      assertEquals(4, pool.cachedImageCount(), "the evicted key left the cache; the four guarded images stay");
      assertEquals(58_000L, fifth.segment().byteSize(),
          "a smaller image of the class reuses the block and shows only its own bytes");
      assertThrows(IndexOutOfBoundsException.class, () -> fifth.segment().get(ValueLayout.JAVA_BYTE, 58_000L),
          "what the evicted image left in the block is out of the new one's reach");

      final CompactImagePool.Image overflow = pool.decode(6L, 60_000);
      assertTrue(overflow.scratchBacked(), "every image of the class is guarded now");
      assertNotSame(second, overflow, "a guarded image is neither evicted nor rebound");
      assertEquals(22L, second.segment().get(ValueLayout.JAVA_LONG, 0L), "and keeps its own bytes");
      assertEquals(60_000L, second.segment().byteSize(), "a guarded image shows its own bytes, not its block's");
      for (final CompactImagePool.Image image : List.of(second, third, fourth, fifth, overflow)) {
        image.close();
      }
    } finally {
      pool.shutdown();
      allocator.shutdown();
    }
  }

  @Test
  @DisplayName("the largest block size is pooled and relieved; one byte more decodes into scratch")
  void theLargestBlockIsPooled() {
    final FrameSlotAllocator allocator = newAllocator();
    final CompactImagePool pool = new CompactImagePool(allocator, 2 * UNIT);
    try {
      final CompactImagePool.Image largest = pool.decode(1L, CompactImagePool.MAX_BLOCK_BYTES);
      assertFalse(largest.scratchBacked());
      assertTrue(largest.retainedByCache());
      final CompactImagePool.Image larger = pool.decode(2L, CompactImagePool.MAX_BLOCK_BYTES + 1L);
      assertTrue(larger.scratchBacked());
      larger.close();
      final CompactImagePool.Block second = pool.lease(CompactImagePool.MAX_BLOCK_BYTES);
      assertNotNull(second);
      final int[] asked = {-1};
      assertNull(CompactImagePool.leaseImage(pool, classIndex -> {
        asked[0] = classIndex;
        return false;
      }, CompactImagePool.MAX_BLOCK_BYTES), "the account holds two largest blocks");
      assertEquals(CompactImagePool.CLASS_COUNT - 1, asked[0], "a refused largest lease asks for relief");
      second.close();
      largest.close();
    } finally {
      pool.shutdown();
      allocator.shutdown();
    }
  }

  @Test
  @DisplayName("a pool whose allocator has shut down refuses leases and charges nothing")
  void aTerminatedAllocatorRefuses() {
    final FrameSlotAllocator allocator = newAllocator();
    final CompactImagePool pool = new CompactImagePool(allocator, 4 * UNIT);
    allocator.scratch();
    allocator.shutdown();
    assertNull(pool.lease(512));
    assertEquals(0L, pool.slabBytes(), "the admission was withdrawn");
    pool.shutdown();
  }

  @Test
  @DisplayName("shutdown unmaps and refunds every slab when unmapping fails, then reports every failure")
  void shutdownRefundsEverySlabWhenUnmappingFails() {
    final FrameSlotAllocator allocator = newAllocator();
    final FailingMemory memory = new FailingMemory(FrameSlotAllocator.virtualMemory());
    final CompactImagePool pool = new CompactImagePool(allocator, 4 * UNIT, memory);
    try {
      // Two 128 KiB blocks fill a slab, so three leases map two slabs of that class; one more
      // class maps a third.
      for (int i = 0; i < 3; i++) {
        assertNotNull(pool.lease(128 * 1024));
      }
      assertNotNull(pool.lease(512));
      assertEquals(3 * UNIT, pool.slabBytes());
      memory.failRelease = true;
      // The 512-byte class fails first; the 128 KiB class's failure carries its second slab's.
      final IllegalStateException failure = assertThrows(IllegalStateException.class, pool::shutdown);
      assertEquals(1, failure.getSuppressed().length, "the other class's failure is attached");
      assertEquals(1, failure.getSuppressed()[0].getSuppressed().length, "with its own second slab's failure");
      assertEquals(0L, pool.slabBytes(), "every slab left the account");
      memory.failRelease = false;
      allocator.scratch().reclaimAllIdle();
      assertEquals(0L, allocator.getPhysicalMemoryBytes(), "and the allocator was refunded");
    } finally {
      memory.failRelease = false;
      pool.shutdown();
      allocator.shutdown();
    }
  }

  @Test
  @DisplayName("a slab whose commit fails is unmapped and refunded; an unmapping failure is attached")
  void aFailedCommitIsUnmappedAndRefunded() {
    final FrameSlotAllocator allocator = newAllocator();
    final FailingMemory memory = new FailingMemory(FrameSlotAllocator.virtualMemory());
    final CompactImagePool pool = new CompactImagePool(allocator, 4 * UNIT, memory);
    try {
      allocator.scratch();
      final long committed = allocator.getPhysicalMemoryBytes();
      memory.failCommit = true;
      memory.failRelease = true;
      final IllegalStateException failure = assertThrows(IllegalStateException.class, () -> pool.lease(512));
      assertEquals("injected commit failure", failure.getMessage());
      assertEquals(1, failure.getSuppressed().length, "the unmapping failure is attached");
      assertEquals(0L, pool.slabBytes());
      assertEquals(committed, allocator.getPhysicalMemoryBytes());
    } finally {
      memory.failCommit = false;
      memory.failRelease = false;
      pool.shutdown();
      allocator.shutdown();
    }
  }

  @Test
  @DisplayName("a scratch image holds its lease until it is run, once")
  void aScratchImageReturnsItsLease() {
    final CompactImagePool.ScratchImage scratch = CompactImagePool.scratchImage(100);
    assertTrue(scratch.isHeld());
    assertTrue(scratch.segment().byteSize() >= 100L);
    scratch.run();
    assertFalse(scratch.isHeld(), "running the releaser returned the lease");
    scratch.run();
    assertFalse(scratch.isHeld());
  }

  /**
   * Model check of the cache half over seeded sequences of decodes and closes: a hit returns the
   * cached image, a miss that finds the class full evicts the least recently released unguarded image
   * of that class or falls back to scratch, a guarded image keeps its bytes, and the gauges and the
   * leased blocks match the model after every operation.
   */
  @Test
  @DisplayName("seeded decode and close sequences match a model of the cache half")
  void decodeSequencesMatchTheModel() {
    final long[] sizes = {3_000, 20_000, 70_000};
    // Hits, evictions, scratch fallbacks and size replacements the sequences reached.
    final int[] reached = new int[4];
    for (long seed = 1; seed <= 12; seed++) {
      final FrameSlotAllocator allocator = newAllocator();
      final CompactImagePool pool = new CompactImagePool(allocator, 3 * UNIT);
      try {
        runModel(pool, new SplittableRandom(seed), sizes, "seed " + seed, reached);
        pool.shutdown();
        assertEquals(0L, pool.slabBytes(), "seed " + seed);
      } finally {
        pool.shutdown();
        allocator.shutdown();
      }
    }
    for (int path = 0; path < reached.length; path++) {
      assertTrue(reached[path] > 0, "the sequences never reached path " + path + ": " + Arrays.toString(reached));
    }
  }

  private record Held(CompactImagePool.Image image, long key, long tag) {
  }

  private static void runModel(final CompactImagePool pool, final SplittableRandom random, final long[] sizes,
      final String label, final int[] reached) {
    final Map<Long, CompactImagePool.Image> cached = new HashMap<>();
    final Map<CompactImagePool.Image, Long> keyOf = new IdentityHashMap<>();
    final Map<CompactImagePool.Image, Integer> guards = new IdentityHashMap<>();
    final Map<CompactImagePool.Image, Long> tags = new IdentityHashMap<>();
    final Map<CompactImagePool.Image, Long> bytesWhenCached = new IdentityHashMap<>();
    final List<LinkedHashSet<CompactImagePool.Image>> lru = new ArrayList<>();
    for (int i = 0; i < CompactImagePool.CLASS_COUNT; i++) {
      lru.add(new LinkedHashSet<>());
    }
    final Map<Long, Long> sizeOfKey = new HashMap<>();
    final List<Held> held = new ArrayList<>();
    long evicted = 0L;
    long serial = 0L;
    for (int step = 0; step < 3_000; step++) {
      final String at = label + ", step " + step;
      // At most 40 holders, so the scratch fallbacks they keep stay within the allocator's scratch.
      if (held.isEmpty() || (held.size() < 40 && random.nextInt(2) == 0)) {
        final long key = random.nextInt(48);
        long size = sizeOfKey.computeIfAbsent(key, k -> sizes[(int) (k % sizes.length)]);
        if (random.nextInt(10) == 0) {
          size = sizes[random.nextInt(sizes.length)];
          sizeOfKey.put(key, size);
        }
        final CompactImagePool.Image prior = cached.get(key);
        final CompactImagePool.Image image = pool.decode(key, size);
        assertEquals(size, image.bytes(), at);
        if (prior != null && prior.bytes() == size) {
          assertSame(prior, image, at + ": a hit returns the cached image");
          reached[0]++;
          if (guards.merge(image, 1, Integer::sum) == 1) {
            lru.get(CompactImagePool.classIndexFor((int) size)).remove(image);
          }
          assertEquals(tags.get(image), image.segment().get(ValueLayout.JAVA_LONG, 0L), at);
          held.add(new Held(image, key, tags.get(image)));
        } else {
          if (prior != null) {
            reached[3]++;
            cached.remove(key);
            if (guards.get(prior) == 0) {
              lru.get(CompactImagePool.classIndexFor((int) prior.bytes())).remove(prior);
            }
          }
          final LinkedHashSet<CompactImagePool.Image> order = lru.get(CompactImagePool.classIndexFor((int) size));
          if (image.scratchBacked()) {
            assertFalse(image.retainedByCache(), at);
            assertTrue(order.isEmpty(), at + ": scratch only when no unguarded image of the class is left");
            reached[2]++;
          } else {
            assertTrue(image.retainedByCache(), at);
            final Long victimKey = keyOf.get(image);
            if (victimKey != null && cached.get(victimKey) == image) {
              assertSame(order.iterator().next(), image, at + ": the least recently released image is evicted");
              order.remove(image);
              cached.remove(victimKey);
              reached[1]++;
              evicted += bytesWhenCached.get(image);
            }
            cached.put(key, image);
            keyOf.put(image, key);
            bytesWhenCached.put(image, size);
          }
          final long tag = ++serial;
          image.segment().set(ValueLayout.JAVA_LONG, 0L, tag);
          tags.put(image, tag);
          guards.put(image, 1);
          held.add(new Held(image, key, tag));
        }
      } else {
        final Held release = held.remove(random.nextInt(held.size()));
        assertEquals(release.tag(), release.image().segment().get(ValueLayout.JAVA_LONG, 0L),
            at + ": a held image keeps its bytes");
        release.image().close();
        if (guards.merge(release.image(), -1, Integer::sum) == 0 && cached.get(release.key()) == release.image()) {
          lru.get(CompactImagePool.classIndexFor((int) release.image().bytes())).add(release.image());
        }
      }
      assertEquals(cached.size(), pool.cachedImageCount(), at);
      assertEquals(cached.values().stream().mapToLong(CompactImagePool.Image::bytes).sum(), pool.cachedImageBytes(),
          at);
      assertEquals(evicted, pool.evictedImageBytes(), at);
      assertTrue(pool.slabBytes() <= 3 * UNIT, at);
      final long pooledLive =
          guards.entrySet()
                .stream()
                .filter(e -> !e.getKey().scratchBacked()
                    && (cached.get(keyOf.getOrDefault(e.getKey(), -1L)) == e.getKey() || e.getValue() > 0))
                .count();
      assertEquals(pooledLive, pool.leasedBlockCount(), at + ": pooled images hold exactly the leased blocks");
    }
    for (final Held release : held) {
      release.image().close();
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

  /** A platform whose mappings, commits or unmappings fail while the matching switch is set. */
  private static final class FailingMemory implements VirtualMemory {
    private final VirtualMemory delegate;
    private volatile boolean fail;
    private volatile boolean failCommit;
    /** Unmaps the region, then reports a failure, so a test can see aggregation without a leak. */
    private volatile boolean failRelease;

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
      if (failCommit) {
        throw new IllegalStateException("injected commit failure");
      }
      return delegate.commitFresh(slot);
    }

    @Override
    public boolean release(final MemorySegment region) {
      final boolean released = delegate.release(region);
      if (failRelease) {
        throw new IllegalStateException("injected unmap failure at " + region.address());
      }
      return released;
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
