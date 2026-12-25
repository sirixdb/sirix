/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page.pax;

import io.sirix.spec.Verifies;
import net.jqwik.api.ForAll;
import net.jqwik.api.Property;
import net.jqwik.api.constraints.IntRange;
import net.jqwik.api.lifecycle.AfterProperty;

import java.util.Random;

/**
 * For any width, size, base, interval and set of deleted values, the kernel equals the plain loop.
 * A bound is drawn from the stored values, their neighbours, the ends of the long range, or
 * anywhere.
 */
@Verifies("QRY-903")
final class NumberRegionFilteredAggregateProperty {

  @AfterProperty
  void restoreWarmup() {
    BitUnpackSimd.resetWarmupForTesting();
  }

  @Property(tries = 2000)
  void kernelEqualsThePlainLoop(@ForAll @IntRange(min = 1, max = 64) final int width,
      @ForAll @IntRange(min = 1, max = 1024) final int n, @ForAll final long seed, @ForAll final boolean vector,
      @ForAll final boolean deletes) {
    final Random random = new Random(seed);
    final long[] residuals = new long[n];
    final int used = 1 + random.nextInt(width); // often narrower than the field, so bounds are inside
    for (int i = 0; i < n; i++) {
      residuals[i] = random.nextLong() & BitUnpackSimd.maskFor(used);
    }
    final long base = width == 64
        ? 0L
        : baseFor(width, random);
    final FilteredAggregateFixture column = FilteredAggregateFixture.perTag(residuals, width, base);
    long[] live = null;
    if (deletes) {
      live = new long[ColumnLoad.bitmapWords(n)];
      for (int i = 0; i < live.length; i++) {
        live[i] = random.nextLong();
      }
    }
    BitUnpackSimd.setWarmupRemainingForTesting(vector
        ? 0
        : Integer.MAX_VALUE);
    for (int k = 0; k < 6; k++) {
      column.assertMatchesReference(bound(column.values, random), bound(column.values, random), live,
          "width " + width + ", " + n + " values, base " + base + ", seed " + seed);
    }
  }

  /** A base that keeps {@code base + maxResidual} inside the long range, with both ends reachable. */
  private static long baseFor(final int width, final Random random) {
    final long max = BitUnpackSimd.maskFor(width);
    return switch (random.nextInt(4)) {
      case 0 -> Long.MIN_VALUE;
      case 1 -> Long.MAX_VALUE - max;
      case 2 -> 0L;
      default -> Math.min(random.nextLong(), Long.MAX_VALUE - max);
    };
  }

  private static long bound(final long[] values, final Random random) {
    final long value = values[random.nextInt(values.length)];
    return switch (random.nextInt(6)) {
      case 0 -> Long.MIN_VALUE;
      case 1 -> Long.MAX_VALUE;
      case 2 -> value - 1L;
      case 3 -> value + 1L;
      case 4 -> random.nextLong();
      default -> value;
    };
  }
}
