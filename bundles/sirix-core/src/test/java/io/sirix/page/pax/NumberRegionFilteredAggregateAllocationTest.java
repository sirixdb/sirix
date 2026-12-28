/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page.pax;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import io.sirix.budget.ZeroAllocationBudget;
import io.sirix.budget.ZeroAllocationBudget.Lane;
import io.sirix.budget.ZeroAllocationBudget.Workload;
import io.sirix.spec.Verifies;
import com.sun.management.ThreadMXBean;
import java.util.Random;
import java.util.function.LongSupplier;
import java.util.stream.LongStream;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.MethodOrderer;
import org.junit.jupiter.api.Order;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestMethodOrder;
import org.junit.jupiter.api.parallel.Isolated;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/**
 * The compiled aggregates over one number column allocate nothing, whatever the stored width. 7 and
 * 40 bits take the vector loop over packed values, with one and with two loads per group on 256-bit
 * vectors, 56 the same over a span whose sum leaves 64 bits, and 64 the vector loop over plain
 * values; 60 takes the scalar loop.
 *
 * <p>
 * An exact-zero budget on {@link ZeroAllocationBudget} in its drained top-tier lane (CONV-306): the
 * vector registers are objects until the top tier compiles the loop, and so the zero holds only
 * there. It runs with the machine's own vectors and again with 256-bit ones, because which vector
 * operations are compiled depends on the width.
 */
@Isolated
@TestMethodOrder(MethodOrderer.OrderAnnotation.class)
@Verifies("QRY-905")
final class NumberRegionFilteredAggregateAllocationTest {

  private static final int CALLS = 1024;
  private static final int VALUES = 1000;

  /** Bits the values spread over: few enough that all of them add up within 64 bits. */
  private static final int SPREAD = 40;

  /** Bits the values spread over whose sum leaves 64 bits. */
  private static final int WIDE_SPREAD = 64;

  @AfterEach
  void restoreWarmup() {
    BitUnpackSimd.resetWarmupForTesting();
  }

  private static FilteredAggregateFixture column(final int width) {
    return column(width, SPREAD);
  }

  private static FilteredAggregateFixture column(final int width, final int spread) {
    BitUnpackSimd.setWarmupRemainingForTesting(0);
    final Random random = new Random(width);
    final long[] residuals = new long[VALUES];
    for (int i = 0; i < VALUES; i++) {
      residuals[i] = random.nextLong() >>> 64 - Math.min(width, spread);
    }
    return FilteredAggregateFixture.perTag(residuals, width, width == 64
        ? 0L
        : -40L);
  }

  /**
   * Vector operations create objects until they are compiled. This runs first, while nothing is; the
   * second call is measured, because the first one links the code.
   */
  @Test
  @Order(1)
  void aCallBeforeTheKernelsAreWarmAllocatesNothing() {
    final FilteredAggregateFixture column = column(7);
    BitUnpackSimd.setWarmupRemainingForTesting(Integer.MAX_VALUE);
    final long lo = column.header.tagMin[0] + 1L;
    final long hi = column.header.tagMax[0] - 1L;
    final long[] out = new long[NumberRegionSimd.AGG_SLOTS];
    final ThreadMXBean counter = ZeroAllocationBudget.counter();
    final long thread = Thread.currentThread().threadId();
    long bytes = 0L;
    for (int call = 0; call < 2; call++) {
      final long before = counter.getThreadAllocatedBytes(thread);
      NumberRegionSimd.aggregateMatching(column.payload, column.header, 0, lo, hi, null, true, out);
      bytes = counter.getThreadAllocatedBytes(thread) - before;
    }
    assertNotEquals(0L, out[NumberRegionSimd.AGG_COUNT], "fixture");
    assertEquals(0L, bytes);
  }

  @ParameterizedTest
  @Order(2)
  @ValueSource(ints = {7, 40, 60, 64})
  void aCompiledCallAllocatesNothing(final int width) throws Exception {
    assertAggregatesAllocateNothing(width, column(width));
  }

  /** The sum of a wide span takes the same vector loop. */
  @ParameterizedTest
  @Order(2)
  @ValueSource(ints = {56, 64})
  void aCompiledCallOverAWideSpanAllocatesNothing(final int width) throws Exception {
    assertAggregatesAllocateNothing(width, column(width, WIDE_SPREAD));
  }

  private static void assertAggregatesAllocateNothing(final int width, final FilteredAggregateFixture column)
      throws Exception {
    final long[] liveBits = new long[ColumnLoad.bitmapWords(VALUES)];
    final long[] fewLiveBits = new long[liveBits.length];
    for (int i = 0; i < VALUES; i++) {
      liveBits[i >>> 6] |= (long) (i % 3 & 1) << (i & 63);
      fewLiveBits[i >>> 6] |= (i % 9 == 0
          ? 1L
          : 0L) << (i & 63);
    }
    final long lo = column.header.tagMin[0] + 1L;
    final long hi = column.header.tagMax[0] - 1L;
    column.assertMatchesReference(lo, hi, null, "width " + width);
    column.assertMatchesReference(lo, hi, liveBits, "width " + width + " masked");
    final long[] out = new long[NumberRegionSimd.AGG_SLOTS];
    assertAllocatesNothing("filtered aggregate at width " + width, () -> {
      long matched = 0L;
      for (int form = 0; form < 6; form++) {
        final long[] bits = form < 2
            ? null
            : form < 4
                ? liveBits
                : fewLiveBits;
        if (NumberRegionSimd.aggregateMatching(column.payload, column.header, 0, lo, hi, bits, (form & 1) == 0, out)) {
          matched += out[NumberRegionSimd.AGG_COUNT];
        }
      }
      return matched;
    });
  }

  /**
   * The aggregate without a filter ends its vector loop the same way. With two lanes unpacking itself
   * may allocate for each group, which this budget does not cover.
   */
  @ParameterizedTest
  @Order(3)
  @ValueSource(ints = {7, 40, 64})
  void aCompiledCallWithoutAFilterAllocatesNothing(final int width) throws Exception {
    assumeTrue(ColumnLoad.LANES >= 4 || width == 64, "unpacking with two lanes");
    final FilteredAggregateFixture column = column(width);
    final long[] out = new long[3];
    assertAllocatesNothing("unfiltered aggregate at width " + width,
        () -> NumberRegionSimd.aggregateRange(column.payload, column.header, 0, VALUES, out)
            ? out[0] ^ out[1] ^ out[2]
            : 0L);
    assertArrayEquals(new long[] {LongStream.of(column.values).sum(), column.header.tagMin[0], column.header.tagMax[0]},
        out);
  }

  private static void assertAllocatesNothing(final String what, final LongSupplier call) throws Exception {
    final long expected = call.getAsLong();
    assertNotEquals(0L, expected, "fixture: " + what);
    ZeroAllocationBudget.assertAllocatesNothing(Lane.DRAINED_TOP_TIER, what, CALLS, 3, new Workload() {
      @Override
      public long run(final int operations, final int plantedObjects) {
        long total = 0L;
        for (int i = 0; i < operations; i++) {
          total += call.getAsLong();
          if (i < plantedObjects) {
            ZeroAllocationBudget.plant();
          }
        }
        return total;
      }

      @Override
      public void verify(final int operations, final long result) {
        assertEquals(expected * operations, result);
      }
    });
  }
}
