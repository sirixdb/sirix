/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.query.scan;

import io.sirix.page.pax.DoubleRegion;
import org.jspecify.annotations.Nullable;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.util.Arrays;

/**
 * The decimals a conjunction of comparisons admits, as inclusive bounds a decimal column can apply.
 *
 * <p>
 * Such a column stores a decimal as its unscaled integer, all of one tag at one scale. An inclusive
 * bound therefore exists only per scale, and there are few scales: all of them are converted when
 * the query is planned, so that a page costs two array reads. Immutable once a factory returned it.
 */
final class DecimalBounds {

  private static final int SCALES = DoubleRegion.MAX_DECIMAL_SCALE + 1;
  private static final BigDecimal MIN_LONG = BigDecimal.valueOf(Long.MIN_VALUE);
  private static final BigDecimal MAX_LONG = BigDecimal.valueOf(Long.MAX_VALUE);
  private static final BigDecimal HALF = BigDecimal.valueOf(5, 1);
  /** Farther from zero than every value a column can hold, whose unscaled value is a long. */
  private static final double BEYOND_THE_COLUMN = 1.0e19;

  private final long[] lo = new long[SCALES];
  private final long[] hi = new long[SCALES];

  private DecimalBounds() {
    Arrays.fill(lo, Long.MIN_VALUE);
    Arrays.fill(hi, Long.MAX_VALUE);
  }

  /**
   * The decimals {@code v} with {@code v <op> literal}, compared exactly.
   *
   * @param cmpOp one of the executor's operator codes
   * @return the bounds, or {@code null} for an operator that selects no interval
   */
  static @Nullable DecimalBounds of(final int cmpOp, final BigDecimal literal) {
    final DecimalBounds bounds = new DecimalBounds();
    switch (cmpOp) {
      case SirixVectorizedExecutor.OP_GT -> bounds.raise(literal, false);
      case SirixVectorizedExecutor.OP_GE -> bounds.raise(literal, true);
      case SirixVectorizedExecutor.OP_LT -> bounds.lower(literal, false);
      case SirixVectorizedExecutor.OP_LE -> bounds.lower(literal, true);
      case SirixVectorizedExecutor.OP_EQ -> {
        bounds.raise(literal, true);
        bounds.lower(literal, true);
      }
      default -> {
        return null;
      }
    }
    return bounds;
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
    final BigDecimal below = halfway(Math.nextDown(t), t);
    final BigDecimal above = halfway(t, Math.nextUp(t));
    final DecimalBounds bounds = new DecimalBounds();
    switch (cmpOp) {
      case SirixVectorizedExecutor.OP_GT -> bounds.raise(above, !even);
      case SirixVectorizedExecutor.OP_GE -> bounds.raise(below, even);
      case SirixVectorizedExecutor.OP_LT -> bounds.lower(below, !even);
      case SirixVectorizedExecutor.OP_LE -> bounds.lower(above, even);
      case SirixVectorizedExecutor.OP_EQ -> {
        bounds.raise(below, even);
        bounds.lower(above, even);
      }
      default -> {
        return null;
      }
    }
    return bounds;
  }

  /**
   * Negative zero orders below the double of the decimal zero, and no decimal has it as its double.
   */
  private static @Nullable DecimalBounds ofNegativeZero(final int cmpOp) {
    return switch (cmpOp) {
      case SirixVectorizedExecutor.OP_GT, SirixVectorizedExecutor.OP_GE ->
        of(SirixVectorizedExecutor.OP_GE, BigDecimal.ZERO);
      case SirixVectorizedExecutor.OP_LT, SirixVectorizedExecutor.OP_LE ->
        of(SirixVectorizedExecutor.OP_LT, BigDecimal.ZERO);
      case SirixVectorizedExecutor.OP_EQ -> {
        final DecimalBounds nothing = new DecimalBounds();
        nothing.selectNothing();
        yield nothing;
      }
      default -> null;
    };
  }

  /** The number halfway between two doubles, exactly. */
  @SuppressWarnings("java:S2111") // The exact expansion is what is meant.
  private static BigDecimal halfway(final double a, final double b) {
    return new BigDecimal(a).add(new BigDecimal(b)).multiply(HALF);
  }

  /** The bounds that admit every decimal. */
  static DecimalBounds all() {
    return new DecimalBounds();
  }

  /** The decimals that both admit, or {@code null} when either has no bounds. */
  static @Nullable DecimalBounds both(final @Nullable DecimalBounds a, final @Nullable DecimalBounds b) {
    if (a == null || b == null) {
      return null;
    }
    final DecimalBounds both = new DecimalBounds();
    for (int scale = 0; scale < SCALES; scale++) {
      both.lo[scale] = Math.max(a.lo[scale], b.lo[scale]);
      both.hi[scale] = Math.min(a.hi[scale], b.hi[scale]);
    }
    return both;
  }

  /** Smallest admitted unscaled value of a column with this scale. */
  long lo(final int scale) {
    return lo[scale];
  }

  /** Largest admitted unscaled value of a column with this scale; below {@link #lo} for none. */
  long hi(final int scale) {
    return hi[scale];
  }

  private void raise(final BigDecimal threshold, final boolean inclusive) {
    for (int scale = 0; scale < SCALES; scale++) {
      final BigDecimal at = threshold.scaleByPowerOfTen(scale);
      final BigDecimal first = inclusive
          ? at.setScale(0, RoundingMode.CEILING)
          : at.setScale(0, RoundingMode.FLOOR).add(BigDecimal.ONE);
      if (first.compareTo(MAX_LONG) > 0) {
        selectNothing(scale);
      } else if (first.compareTo(MIN_LONG) > 0) {
        lo[scale] = first.longValueExact();
      }
    }
  }

  private void lower(final BigDecimal threshold, final boolean inclusive) {
    for (int scale = 0; scale < SCALES; scale++) {
      final BigDecimal at = threshold.scaleByPowerOfTen(scale);
      final BigDecimal last = inclusive
          ? at.setScale(0, RoundingMode.FLOOR)
          : at.setScale(0, RoundingMode.CEILING).subtract(BigDecimal.ONE);
      if (last.compareTo(MIN_LONG) < 0) {
        selectNothing(scale);
      } else if (last.compareTo(MAX_LONG) < 0) {
        hi[scale] = last.longValueExact();
      }
    }
  }

  private void selectNothing() {
    for (int scale = 0; scale < SCALES; scale++) {
      selectNothing(scale);
    }
  }

  /** An empty interval that stays empty whatever else narrows it. */
  private void selectNothing(final int scale) {
    lo[scale] = Long.MAX_VALUE;
    hi[scale] = Long.MIN_VALUE;
  }
}
