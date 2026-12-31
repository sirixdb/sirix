/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.access.trx.page;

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
 * The page serialization of a commit allocates for the pass and nothing for a page (TXN-707,
 * CONV-301).
 */
@Isolated
@Verifies("TXN-707")
final class BoundedParallelPassAllocationBudgetTest {

  /** The pass, its two counters, its failure slot and the thread it reads: no object per element. */
  private static final long PASS_BYTES = 128L;

  private static final Executor NO_HELPER = _ -> {
  };

  private long visited;

  @Test
  void aPassAllocatesTheSameForAnyNumberOfElements() {
    ZeroAllocationBudget.checkLane(Lane.NO_TOP_TIER);
    final ThreadMXBean counter = ZeroAllocationBudget.counter();
    final int few = 8;
    final int many = 8 * 1024;
    for (int round = 0; round < 50; round++) {
      bytesOf(counter, few);
      bytesOf(counter, many);
    }
    final long bytesOfFew = bytesOf(counter, few);
    assertEquals(bytesOfFew, bytesOf(counter, many), "bytes for 8,192 elements");
    assertTrue(bytesOfFew <= PASS_BYTES, () -> "a pass allocated " + bytesOfFew + " bytes");
    assertEquals(51L * (8 + 8 * 1024), visited);
  }

  private long bytesOf(final ThreadMXBean counter, final int elements) {
    final long before = counter.getCurrentThreadAllocatedBytes();
    final BoundedParallelPass pass = new BoundedParallelPass(elements, this::visit);
    pass.run(NO_HELPER, 3);
    return counter.getCurrentThreadAllocatedBytes() - before;
  }

  private void visit(final int element) {
    visited += element >= 0
        ? 1
        : 0;
  }
}
