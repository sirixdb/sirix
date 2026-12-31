/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.index.hot;

import com.sun.management.ThreadMXBean;
import io.sirix.budget.ZeroAllocationBudget;
import io.sirix.budget.ZeroAllocationBudget.Lane;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.Isolated;

import java.util.concurrent.Executor;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The sort of a bulk build allocates for its passes and nothing for an entry (TXN-707, CONV-301).
 */
@Isolated
@Verifies("TXN-707")
final class BoundedParallelSortAllocationBudgetTest {

  /** Three helpers sort in at most sixteen parts: five passes and the starts of the parts. */
  private static final long SORT_BYTES = 1_024L;

  private static final Executor NO_HELPER = _ -> {
  };

  @Test
  void aSortAllocatesTheSameForAnyNumberOfEntries() {
    ZeroAllocationBudget.checkLane(Lane.NO_TOP_TIER);
    final ThreadMXBean counter = ZeroAllocationBudget.counter();
    final int[] many = new int[BoundedParallelSort.SEQUENTIAL_SIZE * 16 + 1];
    final int[] twice = new int[many.length * 2];
    for (int round = 0; round < 5; round++) {
      bytesOf(counter, many);
      bytesOf(counter, twice);
    }
    final long bytesOfMany = bytesOf(counter, many);
    assertEquals(bytesOfMany, bytesOf(counter, twice), "bytes for twice the entries");
    assertTrue(bytesOfMany <= SORT_BYTES, () -> "a sort allocated " + bytesOfMany + " bytes");
  }

  @Test
  void aSmallSortAllocatesNothing() {
    ZeroAllocationBudget.checkLane(Lane.NO_TOP_TIER);
    final ThreadMXBean counter = ZeroAllocationBudget.counter();
    final int[] few = new int[1_000];
    for (int round = 0; round < 50; round++) {
      bytesOf(counter, few);
    }
    assertEquals(0L, bytesOf(counter, few));
  }

  private static long bytesOf(final ThreadMXBean counter, final int[] values) {
    for (int i = 0; i < values.length; i++) {
      values[i] = i * 0x9E3779B9;
    }
    final long before = counter.getCurrentThreadAllocatedBytes();
    BoundedParallelSort.sort(values, Integer::compare, NO_HELPER, 3);
    return counter.getCurrentThreadAllocatedBytes() - before;
  }
}
