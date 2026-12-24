/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page.pax;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.sirix.budget.ZeroAllocationBudget;
import io.sirix.budget.ZeroAllocationBudget.Lane;
import io.sirix.budget.ZeroAllocationBudget.Workload;
import io.sirix.spec.Verifies;
import java.util.Random;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.parallel.Isolated;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/**
 * The compiled filtered aggregate allocates nothing, whatever the stored width: 7 and 56 bits take
 * the vector loop over packed values, 64 the vector loop over plain ones, 60 the scalar loop.
 *
 * <p>
 * An exact-zero budget on {@link ZeroAllocationBudget} in its drained top-tier lane (CONV-306): the
 * vector registers are objects until the top tier compiles the loop, and so the zero holds only
 * there.
 */
@Isolated
@Verifies("QRY-905")
final class NumberRegionFilteredAggregateAllocationTest {

  private static final int CALLS = 1024;
  private static final int VALUES = 1000;

  @AfterEach
  void restoreWarmup() {
    BitUnpackSimd.resetWarmupForTesting();
  }

  @ParameterizedTest
  @ValueSource(ints = {7, 56, 60, 64})
  void aCompiledCallAllocatesNothing(final int width) throws Exception {
    BitUnpackSimd.setWarmupRemainingForTesting(0);
    final Random random = new Random(width);
    final long[] residuals = new long[VALUES];
    final long[] liveBits = new long[ColumnLoad.bitmapWords(VALUES)];
    for (int i = 0; i < VALUES; i++) {
      residuals[i] = random.nextLong() >>> 64 - width;
      liveBits[i >>> 6] |= (long) (i % 3 & 1) << (i & 63);
    }
    final long base = width == 64
        ? 0L
        : -40L;
    final FilteredAggregateFixture column = FilteredAggregateFixture.perTag(residuals, width, base);
    final long lo = column.header.tagMin[0] + 1L;
    final long hi = column.header.tagMax[0] - 1L;
    column.assertMatchesReference(lo, hi, null, "width " + width);
    column.assertMatchesReference(lo, hi, liveBits, "width " + width + " masked");
    final long[] out = new long[NumberRegionSimd.AGG_SLOTS];
    assertTrue(NumberRegionSimd.aggregateMatching(column.payload, column.header, 0, lo, hi, null, out));
    long perPair = out[NumberRegionSimd.AGG_COUNT];
    assertTrue(NumberRegionSimd.aggregateMatching(column.payload, column.header, 0, lo, hi, liveBits, out));
    perPair += out[NumberRegionSimd.AGG_COUNT];
    final long expectedPerPair = perPair;
    ZeroAllocationBudget.assertAllocatesNothing(Lane.DRAINED_TOP_TIER, "filtered aggregate at width " + width, CALLS, 3,
        new Workload() {
          @Override
          public long run(final int operations, final int plantedObjects) {
            long matched = 0L;
            for (int i = 0; i < operations; i++) {
              if (NumberRegionSimd.aggregateMatching(column.payload, column.header, 0, lo, hi, null, out)) {
                matched += out[NumberRegionSimd.AGG_COUNT];
              }
              if (NumberRegionSimd.aggregateMatching(column.payload, column.header, 0, lo, hi, liveBits, out)) {
                matched += out[NumberRegionSimd.AGG_COUNT];
              }
              if (i < plantedObjects) {
                ZeroAllocationBudget.plant();
              }
            }
            return matched;
          }

          @Override
          public void verify(final int operations, final long result) {
            assertEquals(expectedPerPair * operations, result);
          }
        });
  }
}
