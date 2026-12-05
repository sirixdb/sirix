/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.cache;

import com.sun.management.ThreadMXBean;
import io.sirix.budget.ZeroAllocationBudget;
import io.sirix.budget.ZeroAllocationBudget.Lane;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.Isolated;
import org.junit.jupiter.api.parallel.ResourceLock;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * MEM-301: on a warm pool a lease, a release and a decode allocate no Java object and reserve no
 * budget (CONV-301). The bytes are counted per thread, never timed, as exact-zero budgets on
 * {@link ZeroAllocationBudget} (CONV-306), whose controls prove a zero cannot come from a harness
 * that sees nothing.
 *
 * <p>
 * Planned (step 3): the pool does not exist yet and is bound through {@link MemCompactSeam}. The
 * CONV-302 comparison on HOT read suites is a timed gate and is not part of this class.
 */
@MemPlanned(step = 3, value = {"MEM-301"})
@Isolated
@ResourceLock("FrameSlotAllocator.pressureListener")
final class CompactImageAllocationBudgetTest {

  private static final int OPERATIONS = 4_096;
  private static final int PAIRS = 3;
  private static final int SHARE_UNITS = 4;
  private static final int KEYS = 128;

  private static volatile Object sink;
  private static volatile long longSink;

  private static ThreadMXBean allocationBean() {
    return ZeroAllocationBudget.counter();
  }

  @Test
  @DisplayName("control: the seam's accessors allocate nothing, and the harness sees a real allocation")
  void controlsProveTheHarnessSeesAllocation() throws Exception {
    final ThreadMXBean bean = allocationBean();
    final long unit = MemCompactSeam.slabUnitBytes();
    final FrameSlotAllocator allocator = new FrameSlotAllocator(Math.max(32L * 1024 * 1024, 8L * unit));
    final MemCompactSeam.Pool pool = MemCompactSeam.create(allocator, SHARE_UNITS * unit);
    try {
      ZeroAllocationBudget.assertAllocatesNothing(Lane.NO_TOP_TIER, "reading the account through the seam", OPERATIONS,
          PAIRS, (operations, plantedObjects) -> {
            long read = 0;
            for (int i = 0; i < operations; i++) {
              longSink = pool.slabBytes() + pool.accountBytes();
              read++;
              if (i < plantedObjects) {
                ZeroAllocationBudget.plant();
              }
            }
            return read;
          });
      final long thread = Thread.currentThread().threadId();
      final long before = bean.getThreadAllocatedBytes(thread);
      for (int i = 0; i < OPERATIONS; i++) {
        sink = new byte[256];
      }
      assertTrue(bean.getThreadAllocatedBytes(thread) - before >= (long) OPERATIONS * 256,
          "positive control: a 256-byte array per operation is seen");
    } finally {
      pool.shutdown();
      allocator.shutdown();
    }
  }

  @Test
  @DisplayName("MEM-301: lease and release on a warm pool allocate nothing and reserve nothing")
  void warmLeaseAndReleaseAllocateAndReserveNothing() throws Exception {
    final long unit = MemCompactSeam.slabUnitBytes();
    final FrameSlotAllocator allocator = new FrameSlotAllocator(Math.max(32L * 1024 * 1024, 8L * unit));
    final MemCompactSeam.Pool pool = MemCompactSeam.create(allocator, SHARE_UNITS * unit);
    try {
      final long leaseBytes = unit / 16;
      final Object warm = pool.lease(leaseBytes);
      assertNotNull(warm, "the fixture must map a slab");
      pool.close(warm);
      final long committedBefore = allocator.getPhysicalMemoryBytes();
      ZeroAllocationBudget.assertAllocatesNothing(Lane.NO_TOP_TIER, "a lease and release on a warm pool", OPERATIONS,
          PAIRS, (operations, plantedObjects) -> {
            long leased = 0;
            for (int i = 0; i < operations; i++) {
              final Object lease = pool.lease(leaseBytes);
              sink = lease;
              pool.close(lease);
              leased++;
              if (i < plantedObjects) {
                ZeroAllocationBudget.plant();
              }
            }
            return leased;
          });
      assertEquals(committedBefore, allocator.getPhysicalMemoryBytes(),
          "MEM-301 lease and release on a warm pool must not reserve budget");
      assertNotNull(sink, "the measured leases must be real");
    } finally {
      pool.shutdown();
      allocator.shutdown();
    }
  }

  @Test
  @DisplayName("MEM-301: a decode (cache hit, and miss with eviction) on a warm pool allocates nothing")
  void warmDecodeAllocatesNothing() throws Exception {
    final long unit = MemCompactSeam.slabUnitBytes();
    final FrameSlotAllocator allocator = new FrameSlotAllocator(Math.max(32L * 1024 * 1024, 8L * unit));
    final MemCompactSeam.Pool pool = MemCompactSeam.create(allocator, SHARE_UNITS * unit);
    try {
      final long imageBytes = unit / 16;
      // Hits: the same key over and over.
      ZeroAllocationBudget.assertAllocatesNothing(Lane.NO_TOP_TIER, "a decode served from the warm cache", OPERATIONS,
          PAIRS, (operations, plantedObjects) -> decodeRepeatedly(pool, imageBytes, operations, plantedObjects, 1));
      // Misses: more keys than the account can hold, so every window evicts and decodes into reused
      // leases.
      final long evictedBefore = pool.evictedImageBytes();
      ZeroAllocationBudget.assertAllocatesNothing(Lane.NO_TOP_TIER, "a decode that evicts and reuses a pool lease",
          OPERATIONS, PAIRS,
          (operations, plantedObjects) -> decodeRepeatedly(pool, imageBytes, operations, plantedObjects, KEYS));
      assertTrue(pool.evictedImageBytes() > evictedBefore,
          "the miss loop must exercise eviction, or the zero above measures only hits");
    } finally {
      pool.shutdown();
      allocator.shutdown();
    }
  }

  private static long decodeRepeatedly(final MemCompactSeam.Pool pool, final long imageBytes, final int operations,
      final int plantedObjects, final int keys) {
    long decoded = 0;
    for (int i = 0; i < operations; i++) {
      final Object image = pool.decode(i % keys, imageBytes);
      sink = image;
      pool.closeDecoded(image);
      decoded++;
      if (i < plantedObjects) {
        ZeroAllocationBudget.plant();
      }
    }
    return decoded;
  }

}
