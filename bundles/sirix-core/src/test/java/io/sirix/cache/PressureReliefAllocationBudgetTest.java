/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.cache;

import io.sirix.budget.ZeroAllocationBudget;
import io.sirix.budget.ZeroAllocationBudget.Lane;
import io.sirix.budget.ZeroAllocationBudget.Windows;
import io.sirix.budget.ZeroAllocationBudget.Workload;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.Isolated;
import org.junit.jupiter.api.parallel.ResourceLock;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * MEM-202: relieving a byte shortfall allocates nothing. Once the frame caches share one budget
 * (MEM-201) a full pool refuses a request for every batch of new frames, so the relief that follows
 * runs on the reading thread as a matter of routine: the pressure listener, its tier walk, and the
 * clock eviction of each cache it asks. Measured as an exact-zero budget on
 * {@link ZeroAllocationBudget} (CONV-306), through the listener the buffer manager registers.
 *
 * <p>
 * One operation is one refusal: a byte shortfall of one byte, relieved by one batch. The pages are
 * weight-only stubs of one batch each, so the figure is the relief path's own and not a page
 * teardown's. A clock revolution starts with one iterator over the cache; every window's revolution
 * is started before the window opens, by the relief that ends its preparation.
 */
@Isolated
@ResourceLock("FrameSlotAllocator.pressureListener")
final class PressureReliefAllocationBudgetTest {

  private static final int REFUSALS = 2_048;
  private static final long BATCH_BYTES = FrameSlotAllocator.TRANSFER_BATCH_BYTES;
  private static final int SIXTY_FOUR_KIB_CLASS = 4;

  private FrameSlotAllocator.PressureListener previousListener;
  private BufferManagerImpl manager;
  private long nextPageKey;

  @BeforeEach
  void setUp() {
    previousListener = FrameSlotAllocator.pressureListener();
    final HeapCacheBudget heap = new HeapCacheBudget(Runtime.getRuntime().maxMemory(), ignored -> null);
    manager = new BufferManagerImpl(1L << 20, 64L << 20, 4, ignored -> null, heap);
  }

  @AfterEach
  void tearDown() {
    try {
      manager.close();
    } finally {
      FrameSlotAllocator.setPressureListener(previousListener);
    }
  }

  private void fill(final ShardedPageCache<CacheablePage> cache, final int pages) {
    cache.clear();
    for (int i = 0; i < pages; i++) {
      FramePageStub.ofFrame(nextPageKey++, BATCH_BYTES).cachedIn(cache);
    }
  }

  private static long relieve(final int refusals, final int plantedObjects) {
    final FrameSlotAllocator.PressureListener listener = FrameSlotAllocator.pressureListener();
    for (int refusal = 0; refusal < refusals; refusal++) {
      listener.onPressure(FrameSlotAllocator.ShortfallKind.BYTES, 1L, SIXTY_FOUR_KIB_CLASS);
      if (refusal < plantedObjects) {
        ZeroAllocationBudget.plant();
      }
    }
    return refusals;
  }

  @Test
  @DisplayName("MEM-202: a byte shortfall relieved from the record-page cache allocates nothing")
  void reliefFromTheFirstTierAllocatesNothing() throws Exception {
    final ShardedPageCache<CacheablePage> recordPages = MemCacheSeam.recordPages(manager);
    final Windows windows = ZeroAllocationBudget.assertAllocatesNothing(Lane.NO_TOP_TIER,
        "byte relief from the record-page cache", REFUSALS, 2, new Workload() {
          @Override
          public void prepare(final int operations) {
            fill(recordPages, operations + 1);
            relieve(1, 0);
            assertEquals(operations * BATCH_BYTES, recordPages.getCurrentWeightBytes());
          }

          @Override
          public long run(final int operations, final int plantedObjects) {
            return relieve(operations, plantedObjects);
          }

          @Override
          public void verify(final int operations, final long result) {
            assertEquals(0L, recordPages.getCurrentWeightBytes(), "every refusal evicted its batch");
          }
        });
    assertEquals(4, windows.bytes().length);
  }

  @Test
  @DisplayName("MEM-202: a byte shortfall relieved from the two fragment caches allocates nothing")
  void reliefFromTheFragmentsTierAllocatesNothing() throws Exception {
    final ShardedPageCache<CacheablePage> fragments = MemCacheSeam.recordFragments(manager);
    final ShardedPageCache<CacheablePage> hotFragments = MemCacheSeam.nativeHotFragments(manager);
    final Windows windows = ZeroAllocationBudget.assertAllocatesNothing(Lane.NO_TOP_TIER,
        "byte relief from the fragment caches", REFUSALS, 2, new Workload() {
          @Override
          public void prepare(final int operations) {
            // Equal weights: each cache owes half a batch, which is one page of each.
            fill(fragments, operations + 1);
            fill(hotFragments, operations + 1);
            relieve(1, 0);
            assertEquals(operations * BATCH_BYTES, fragments.getCurrentWeightBytes());
            assertEquals(operations * BATCH_BYTES, hotFragments.getCurrentWeightBytes());
          }

          @Override
          public long run(final int operations, final int plantedObjects) {
            return relieve(operations, plantedObjects);
          }

          @Override
          public void verify(final int operations, final long result) {
            assertEquals(0L, fragments.getCurrentWeightBytes(), "every refusal took a page of the record fragments");
            assertEquals(0L, hotFragments.getCurrentWeightBytes(), "and a page of the native HOT fragments");
          }
        });
    assertEquals(4, windows.bytes().length);
  }
}
