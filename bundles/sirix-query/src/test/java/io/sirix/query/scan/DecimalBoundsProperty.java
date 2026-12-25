/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.query.scan;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.sun.management.ThreadMXBean;
import io.sirix.budget.ZeroAllocationBudget;
import io.sirix.page.pax.DoubleRegion;
import io.sirix.spec.Verifies;
import java.math.BigDecimal;
import net.jqwik.api.Arbitraries;
import net.jqwik.api.Arbitrary;
import net.jqwik.api.Example;
import net.jqwik.api.ForAll;
import net.jqwik.api.Property;
import net.jqwik.api.Provide;
import net.jqwik.api.constraints.IntRange;
import net.jqwik.api.constraints.LongRange;

/**
 * QRY-904 for a decimal column: a value lies within the bounds exactly when the comparison itself
 * holds. A decimal literal is compared as a decimal, a double literal with the value's double.
 */
@Verifies("QRY-904")
final class DecimalBoundsProperty {

  private static final int GT = SirixVectorizedExecutor.OP_GT;
  private static final int LT = SirixVectorizedExecutor.OP_LT;
  private static final int GE = SirixVectorizedExecutor.OP_GE;
  private static final int LE = SirixVectorizedExecutor.OP_LE;
  private static final int EQ = SirixVectorizedExecutor.OP_EQ;

  /** An annotation needs a constant; {@link #everyScaleOfAColumnIsDrawn} compares it. */
  private static final int LARGEST_SCALE = 14;

  @Example
  void everyScaleOfAColumnIsDrawn() {
    assertEquals(DoubleRegion.MAX_DECIMAL_SCALE, LARGEST_SCALE);
  }

  @Provide
  Arbitrary<Integer> operators() {
    return Arbitraries.of(GT, LT, GE, LE, EQ);
  }

  /** Unscaled values of a decimal column: small ones, both ends of the range, and around 2^53. */
  @Provide
  Arbitrary<Long> unscaled() {
    final Arbitrary<Long> offsets = Arbitraries.longs().between(-20L, 20L);
    return Arbitraries.oneOf(Arbitraries.longs(), offsets, offsets.map(o -> Long.MAX_VALUE - Math.abs(o)),
        offsets.map(o -> Long.MIN_VALUE + Math.abs(o)), offsets.map(o -> (1L << 53) + o),
        offsets.map(o -> -(1L << 53) + o), offsets.map(o -> ((1L << 53) + o) * 1_000L));
  }

  @Property(tries = 5_000)
  void aDoubleLiteralIsComparedWithTheDoubleOfTheValue(@ForAll("unscaled") final long unscaled,
      @ForAll @IntRange(max = LARGEST_SCALE) final int scale, @ForAll("operators") final int op,
      @ForAll @IntRange(min = -2, max = 2) final int ulps, @ForAll("unscaled") final long nearby) {
    final BigDecimal value = BigDecimal.valueOf(unscaled, scale);
    double literal = value.doubleValue();
    for (int i = 0; i < Math.abs(ulps); i++) {
      literal = ulps < 0
          ? Math.nextDown(literal)
          : Math.nextUp(literal);
    }
    assertAdmits(op, literal, unscaled, scale);
    assertAdmits(op, literal, nearby, scale);
  }

  /** A decimal halfway between two doubles, which only some scales can hold. */
  @Property(tries = 2_000)
  void aValueHalfwayBetweenTwoDoublesHasTheEvenOne(@ForAll @IntRange(min = -50, max = 50) final int offset,
      @ForAll("operators") final int op, @ForAll @IntRange(min = -1, max = 1) final int doubles,
      @ForAll final boolean negative) {
    final long odd = ((1L << 53) + 1L + 2L * offset) * (negative
        ? -1L
        : 1L);
    final double image = (double) odd;
    final double literal = doubles == 0
        ? image
        : doubles < 0
            ? Math.nextDown(image)
            : Math.nextUp(image);
    for (long tenths = -1L; tenths <= 1L; tenths++) {
      assertAdmits(op, literal, odd * 10L + tenths, 1);
    }
  }

  @Property(tries = 5_000)
  void aDecimalLiteralIsComparedExactly(@ForAll("unscaled") final long unscaled,
      @ForAll @IntRange(max = LARGEST_SCALE) final int scale, @ForAll("operators") final int op,
      @ForAll("unscaled") final long literalUnscaled, @ForAll @IntRange(max = 40) final int literalScale,
      @ForAll final boolean near) {
    final BigDecimal value = BigDecimal.valueOf(unscaled, scale);
    final BigDecimal literal = near
        ? value.add(BigDecimal.valueOf(literalUnscaled % 3L, literalScale))
        : BigDecimal.valueOf(literalUnscaled, literalScale);
    final DecimalBounds bounds = DecimalBounds.of(op, literal);
    assertEquals(holds(op, value.compareTo(literal)), admits(bounds, unscaled, scale),
        () -> value + " " + op + " " + literal);
  }

  @Property
  void aConjunctionAdmitsWhatBothSidesAdmit(@ForAll("unscaled") final long unscaled,
      @ForAll @IntRange(max = LARGEST_SCALE) final int scale, @ForAll("operators") final int op1,
      @ForAll("unscaled") final long literal1, @ForAll("operators") final int op2, @ForAll final double literal2) {
    final DecimalBounds exact = DecimalBounds.of(op1, BigDecimal.valueOf(literal1));
    final DecimalBounds images = DecimalBounds.of(op2, literal2);
    final DecimalBounds both = DecimalBounds.both(exact, images);
    if (images == null) {
      assertNull(both, "NaN has no interval");
    } else {
      assertEquals(admits(exact, unscaled, scale) && admits(images, unscaled, scale), admits(both, unscaled, scale));
    }
  }

  /** {@code x ge 2.5 and x gt 2.5}, in either order. */
  @Property
  void aConjunctionOfOneLiteralAdmitsWhatBothSidesAdmit(@ForAll("unscaled") final long literal,
      @ForAll @IntRange(max = LARGEST_SCALE) final int scale, @ForAll("operators") final int op1,
      @ForAll("operators") final int op2, @ForAll @LongRange(min = -1, max = 1) final long distance) {
    final BigDecimal value = BigDecimal.valueOf(literal, scale);
    final long unscaled = literal + distance;
    final DecimalBounds first = DecimalBounds.of(op1, value);
    final DecimalBounds second = DecimalBounds.of(op2, value);
    assertEquals(admits(first, unscaled, scale) && admits(second, unscaled, scale),
        admits(DecimalBounds.both(first, second), unscaled, scale));
  }

  /** A page asks for the bounds of its scale: only the first page of a scale may pay for them. */
  @Example
  void aScaleIsConvertedOnce() {
    final DecimalBounds bounds = DecimalBounds.of(GT, 2.5d);
    long sum = bounds.lo(2) + bounds.hi(2);
    final ThreadMXBean counter = ZeroAllocationBudget.counter();
    final long thread = Thread.currentThread().threadId();
    final long before = counter.getThreadAllocatedBytes(thread);
    for (int page = 0; page < 1_000; page++) {
      sum += bounds.lo(2) + bounds.hi(2);
    }
    final long bytes = counter.getThreadAllocatedBytes(thread) - before;
    assertNotEquals(0L, sum);
    assertTrue(bytes < 1_000L * ZeroAllocationBudget.LARGEST_MINIMAL_OBJECT_BYTES, "allocated " + bytes);
  }

  @Example
  void literalsOutsideEveryColumnCompareLikeAnyOther() {
    for (final double literal : new double[] {-0.0d, 0.0d, Double.MIN_VALUE, -Double.MIN_VALUE, Double.MAX_VALUE,
        -Double.MAX_VALUE, Double.POSITIVE_INFINITY, Double.NEGATIVE_INFINITY, 1.0e19, -1.0e19, 9.3e18}) {
      for (final int op : new int[] {GT, LT, GE, LE, EQ}) {
        for (final long unscaled : new long[] {Long.MIN_VALUE, -1L, 0L, 1L, Long.MAX_VALUE}) {
          for (int scale = 0; scale <= DoubleRegion.MAX_DECIMAL_SCALE; scale++) {
            assertAdmits(op, literal, unscaled, scale);
          }
        }
      }
    }
  }

  @Example
  void whatSelectsNoIntervalHasNoBounds() {
    assertNull(DecimalBounds.of(GT, Double.NaN));
    assertNull(DecimalBounds.of(SirixVectorizedExecutor.OP_NE, 1.5d));
    assertNull(DecimalBounds.of(SirixVectorizedExecutor.OP_NE, -0.0d));
    assertNull(DecimalBounds.of(SirixVectorizedExecutor.OP_NE, BigDecimal.ONE));
    assertNull(DecimalBounds.both(null, DecimalBounds.all()));
    assertNull(DecimalBounds.both(DecimalBounds.all(), null));
  }

  private static void assertAdmits(final int op, final double literal, final long unscaled, final int scale) {
    final double image = BigDecimal.valueOf(unscaled, scale).doubleValue();
    final DecimalBounds bounds = DecimalBounds.of(op, literal);
    assertEquals(holds(op, Double.compare(image, literal)), admits(bounds, unscaled, scale),
        () -> unscaled + "e-" + scale + " " + op + " " + literal);
  }

  private static boolean admits(final DecimalBounds bounds, final long unscaled, final int scale) {
    assertNotNull(bounds);
    return bounds.lo(scale) <= unscaled && unscaled <= bounds.hi(scale);
  }

  private static boolean holds(final int op, final int comparison) {
    return switch (op) {
      case SirixVectorizedExecutor.OP_GT -> comparison > 0;
      case SirixVectorizedExecutor.OP_LT -> comparison < 0;
      case SirixVectorizedExecutor.OP_GE -> comparison >= 0;
      case SirixVectorizedExecutor.OP_LE -> comparison <= 0;
      default -> comparison == 0;
    };
  }
}
