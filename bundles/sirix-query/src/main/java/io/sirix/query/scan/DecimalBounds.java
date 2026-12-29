/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.query.scan;

import io.sirix.page.pax.DoubleRegion;
import org.jspecify.annotations.Nullable;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.util.concurrent.atomic.AtomicReferenceArray;

/**
 * The decimals a conjunction of comparisons admits, as inclusive bounds a decimal column can apply.
 *
 * <p>
 * Such a column stores a decimal as its unscaled integer, all of one tag at one scale. An inclusive
 * bound therefore exists only per scale. It is converted once per scale and query, when the first
 * column of that scale is met, so that a page allocates nothing and a query without decimal columns
 * converts nothing. Safe for all workers of a scan.
 */
final class DecimalBounds {

  private static final int SCALES = DoubleRegion.MAX_DECIMAL_SCALE + 1;
  private static final BigDecimal MIN_LONG = BigDecimal.valueOf(Long.MIN_VALUE);
  private static final BigDecimal MAX_LONG = BigDecimal.valueOf(Long.MAX_VALUE);
  private static final BigDecimal HALF = BigDecimal.valueOf(5, 1);
  /** Farther from zero than every value a column can hold, whose unscaled value is a long. */
  private static final double BEYOND_THE_COLUMN = 1.0e19;

  /** One end of the interval; {@code null} instead of an end admits everything on its side. */
  private record End(BigDecimal value, boolean inclusive) {
  }

  private final @Nullable End low;
  private final @Nullable End high;
  /**
   * Smallest and largest admitted unscaled value per scale, filled on first use. The first decimal
   * column creates it: most filters meet none, and each literal of a filter has bounds of its own.
   */
  private volatile @Nullable AtomicReferenceArray<long[]> unscaled;

  private DecimalBounds(final @Nullable End low, final @Nullable End high) {
    this.low = low;
    this.high = high;
  }

  /** The bounds that admit every decimal. */
  static DecimalBounds all() {
    return new DecimalBounds(null, null);
  }

  /**
   * The decimals {@code v} with {@code v <op> literal}, compared exactly.
   *
   * @param cmpOp one of the executor's operator codes
   * @return the bounds, or {@code null} for an operator that selects no interval
   */
  static @Nullable DecimalBounds of(final int cmpOp, final BigDecimal literal) {
    return switch (cmpOp) {
      case SirixVectorizedExecutor.OP_GT -> new DecimalBounds(new End(literal, false), null);
      case SirixVectorizedExecutor.OP_GE -> new DecimalBounds(new End(literal, true), null);
      case SirixVectorizedExecutor.OP_LT -> new DecimalBounds(null, new End(literal, false));
      case SirixVectorizedExecutor.OP_LE -> new DecimalBounds(null, new End(literal, true));
      case SirixVectorizedExecutor.OP_EQ -> new DecimalBounds(new End(literal, true), new End(literal, true));
      default -> null;
    };
  }

  /**
   * The decimals whose double satisfies {@code <op> literal} (QRY-904).
   *
   * <p>
   * All decimals from halfway to the previous double up to halfway to the next one have the literal
   * as their double. A decimal exactly halfway has the neighbour with the even significand.
   *
   * @param cmpOp one of the executor's operator codes
   * @return the bounds, or {@code null} for NaN or an operator that selects no interval
   */
  static @Nullable DecimalBounds of(final int cmpOp, final double literal) {
    if (Double.isNaN(literal)) {
      return null;
    }
    if (Double.doubleToRawLongBits(literal) == Long.MIN_VALUE) {
      return ofNegativeZero(cmpOp);
    }
    final double t = Math.clamp(literal, -BEYOND_THE_COLUMN, BEYOND_THE_COLUMN);
    final boolean even = (Double.doubleToRawLongBits(t) & 1L) == 0L;
    return switch (cmpOp) {
      case SirixVectorizedExecutor.OP_GT -> new DecimalBounds(new End(halfwayAbove(t), !even), null);
      case SirixVectorizedExecutor.OP_GE -> new DecimalBounds(new End(halfwayBelow(t), even), null);
      case SirixVectorizedExecutor.OP_LT -> new DecimalBounds(null, new End(halfwayBelow(t), !even));
      case SirixVectorizedExecutor.OP_LE -> new DecimalBounds(null, new End(halfwayAbove(t), even));
      case SirixVectorizedExecutor.OP_EQ ->
        new DecimalBounds(new End(halfwayBelow(t), even), new End(halfwayAbove(t), even));
      default -> null;
    };
  }

  /**
   * Negative zero orders below the double of the decimal zero, and no decimal has it as its double.
   */
  private static @Nullable DecimalBounds ofNegativeZero(final int cmpOp) {
    final End fromZero = new End(BigDecimal.ZERO, true);
    final End belowZero = new End(BigDecimal.ZERO, false);
    return switch (cmpOp) {
      case SirixVectorizedExecutor.OP_GT, SirixVectorizedExecutor.OP_GE -> new DecimalBounds(fromZero, null);
      case SirixVectorizedExecutor.OP_LT, SirixVectorizedExecutor.OP_LE -> new DecimalBounds(null, belowZero);
      case SirixVectorizedExecutor.OP_EQ -> new DecimalBounds(fromZero, belowZero);
      default -> null;
    };
  }

  private static BigDecimal halfwayBelow(final double t) {
    return halfway(Math.nextDown(t), t);
  }

  private static BigDecimal halfwayAbove(final double t) {
    return halfway(t, Math.nextUp(t));
  }

  /** The number halfway between two doubles, exactly. */
  @SuppressWarnings("java:S2111") // The exact expansion is what is meant.
  private static BigDecimal halfway(final double a, final double b) {
    return new BigDecimal(a).add(new BigDecimal(b)).multiply(HALF);
  }

  /** The decimals that both admit, or {@code null} when either has no bounds. */
  static @Nullable DecimalBounds both(final @Nullable DecimalBounds a, final @Nullable DecimalBounds b) {
    return a == null || b == null
        ? null
        : new DecimalBounds(narrower(a.low, b.low, true), narrower(a.high, b.high, false));
  }

  /**
   * The end that admits less; {@code low} tells which end they are.
   */
  private static @Nullable End narrower(final @Nullable End a, final @Nullable End b, final boolean low) {
    if (a == null) {
      return b;
    }
    if (b == null) {
      return a;
    }
    final int order = Integer.signum(a.value.compareTo(b.value));
    final int inwards = low
        ? 1
        : -1;
    return order == inwards || (order == 0 && !a.inclusive)
        ? a
        : b;
  }

  /** Smallest admitted unscaled value of a column with this scale. */
  long lo(final int scale) {
    return unscaled(scale)[0];
  }

  /** Largest admitted unscaled value of a column with this scale; below {@link #lo} for none. */
  long hi(final int scale) {
    return unscaled(scale)[1];
  }

  /** Two workers may both convert a scale, or both create the array; they get equal bounds. */
  private long[] unscaled(final int scale) {
    AtomicReferenceArray<long[]> perScale = unscaled;
    if (perScale == null) {
      perScale = new AtomicReferenceArray<>(SCALES);
      unscaled = perScale;
    }
    long[] bounds = perScale.get(scale);
    if (bounds == null) {
      bounds = convert(scale);
      perScale.set(scale, bounds);
    }
    return bounds;
  }

  private long[] convert(final int scale) {
    final BigDecimal first = low == null
        ? MIN_LONG
        : low.value.scaleByPowerOfTen(scale)
                   .setScale(0, low.inclusive
                       ? RoundingMode.CEILING
                       : RoundingMode.FLOOR)
                   .add(low.inclusive
                       ? BigDecimal.ZERO
                       : BigDecimal.ONE);
    final BigDecimal last = high == null
        ? MAX_LONG
        : high.value.scaleByPowerOfTen(scale)
                    .setScale(0, high.inclusive
                        ? RoundingMode.FLOOR
                        : RoundingMode.CEILING)
                    .subtract(high.inclusive
                        ? BigDecimal.ZERO
                        : BigDecimal.ONE);
    // Out of the column's reach on either side: no unscaled value is admitted.
    return first.compareTo(MAX_LONG) > 0 || last.compareTo(MIN_LONG) < 0
        ? new long[] {Long.MAX_VALUE, Long.MIN_VALUE}
        : new long[] {first.max(MIN_LONG).longValueExact(), last.min(MAX_LONG).longValueExact()};
  }
}
