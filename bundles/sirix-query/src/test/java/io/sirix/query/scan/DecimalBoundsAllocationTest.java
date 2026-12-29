/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.query.scan;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import com.sun.management.ThreadMXBean;
import io.sirix.spec.Verifies;
import java.lang.management.ManagementFactory;
import java.math.BigDecimal;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.Isolated;

/**
 * Every filtered count and aggregate builds decimal bounds for its filter, although most columns
 * hold no decimal. The filter pays for its literals and nothing for the scales it never meets.
 */
@Isolated
@Verifies("QRY-905")
final class DecimalBoundsAllocationTest {

  private static final int ROUNDS = 10_000;
  /** Five intervals and two ends of 24 bytes each. */
  private static final long CLOSED_INTERVAL_BYTES = 7L * 24L;

  @Test
  void anIntervalNoDecimalColumnReadsCostsItsEndsAlone() {
    final ThreadMXBean threads = (ThreadMXBean) ManagementFactory.getThreadMXBean();
    assumeTrue(threads.isThreadAllocatedMemorySupported(), "thread allocation accounting unsupported");
    final BigDecimal low = BigDecimal.valueOf(100L);
    final BigDecimal high = BigDecimal.valueOf(699L);
    DecimalBounds bounds = closed(low, high);
    final long before = threads.getCurrentThreadAllocatedBytes();
    for (int i = 0; i < ROUNDS; i++) {
      bounds = closed(low, high);
    }
    final long bytes = (threads.getCurrentThreadAllocatedBytes() - before) / ROUNDS;
    assertTrue(bytes <= CLOSED_INTERVAL_BYTES, bytes + " bytes for one filter, at most " + CLOSED_INTERVAL_BYTES);
    assertEquals(10_000L, bounds.lo(2));
    assertEquals(69_900L, bounds.hi(2));
  }

  /** What the planner builds for {@code x ge low and x le high}. */
  private static DecimalBounds closed(final BigDecimal low, final BigDecimal high) {
    final DecimalBounds from =
        DecimalBounds.both(DecimalBounds.all(), DecimalBounds.of(SirixVectorizedExecutor.OP_GE, low));
    return DecimalBounds.both(from, DecimalBounds.of(SirixVectorizedExecutor.OP_LE, high));
  }
}
