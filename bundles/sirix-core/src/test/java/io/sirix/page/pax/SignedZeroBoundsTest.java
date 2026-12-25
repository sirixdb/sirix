/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page.pax;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.sirix.spec.Verifies;
import java.lang.foreign.MemorySegment;
import java.util.Arrays;
import java.util.Random;
import java.util.function.DoublePredicate;
import org.junit.jupiter.api.Test;

/**
 * The double kernels compare with {@code >=} and {@code <=}, which equate the two zeros; the query
 * language orders {@code -0.0} below {@code 0.0}. Bounds that separate them may be answered from a
 * column that cannot hold a negative zero, and are undecided for every other one.
 *
 * <p>
 * The reference is {@link Double#compare}, the order the record route uses.
 */
@Verifies("QRY-904")
final class SignedZeroBoundsTest {

  private static final int TAG = 11;
  private static final int VALUES = 300;
  /** The upper bound {@code < 0.0} folds to. */
  private static final double JUST_BELOW_ZERO = -Double.MIN_VALUE;

  private static MemorySegment encode(final double[] values, final byte expectedEncoding) {
    final int[] tags = new int[values.length];
    Arrays.fill(tags, TAG);
    final int[] ordinals = new int[values.length];
    Arrays.setAll(ordinals, i -> i);
    final MemorySegment payload = PaxTestSegments.of(
        DoubleRegion.encode(values, null, null, tags, ordinals, values.length, NumberRegion.TAG_KIND_NAME));
    assertEquals(expectedEncoding, headerOf(payload).tagEnc[0], "fixture: encoding");
    return payload;
  }

  private static DoubleRegion.Header headerOf(final MemorySegment payload) {
    final DoubleRegion.Header header = new DoubleRegion.Header().parseInto(payload);
    assertNotNull(header, "fixture: the payload must parse");
    return header;
  }

  /** Two-digit decimals on both sides of zero, zero among them. */
  private static double[] cents() {
    final double[] values = new double[VALUES];
    Arrays.setAll(values, i -> (i - VALUES / 2) / 100.0);
    return values;
  }

  /** Mantissas and exponents no other encoding takes. */
  private static double[] verbatim() {
    final Random random = new Random(5);
    final double[] values = new double[VALUES];
    Arrays.setAll(values, i -> Math.scalb(1.0 + random.nextDouble(), random.nextInt(1000) - 500) * (random.nextBoolean()
        ? 1.0
        : -1.0));
    return values;
  }

  private static void assertServed(final double[] values, final byte encoding, final double lo, final double hi,
      final DoublePredicate reference) {
    final MemorySegment payload = encode(values, encoding);
    final DoubleRegion.Header header = headerOf(payload);
    final long expected = Arrays.stream(values).filter(reference).count();
    final long[] all = new long[ColumnLoad.bitmapWords(values.length)];
    Arrays.fill(all, -1L);
    final long[] selected = new long[all.length];
    assertFalse(SignedZeroBounds.undecided(header, 0, lo, hi));
    assertEquals(expected, DoubleRegionSimd.countTagRange(payload, header, 0, lo, hi));
    assertEquals(expected, DoubleRegionSimd.countTagRangeMasked(payload, header, 0, lo, hi, all));
    assertTrue(DoubleRegionSimd.selectTagRange(payload, header, 0, lo, hi, selected));
    assertEquals(expected, Arrays.stream(selected).map(Long::bitCount).sum());
  }

  private static void assertUndecided(final double[] values, final byte encoding, final double lo, final double hi) {
    assertTrue(SignedZeroBounds.undecided(headerOf(encode(values, encoding)), 0, lo, hi));
  }

  @Test
  void anExceptionFreeDecimalColumnAnswersBothZeroBounds() {
    assertServed(cents(), DoubleRegion.ENC_ALP, 0.0, Double.POSITIVE_INFINITY, v -> Double.compare(v, 0.0) >= 0);
    assertServed(cents(), DoubleRegion.ENC_ALP, Double.NEGATIVE_INFINITY, JUST_BELOW_ZERO,
        v -> Double.compare(v, 0.0) < 0);
  }

  @Test
  void aStoredNegativeZeroIsAnExceptionAndTheColumnIsUndecided() {
    final double[] values = cents();
    values[7] = -0.0;
    assertUndecided(values, DoubleRegion.ENC_ALP, 0.0, Double.POSITIVE_INFINITY);
    assertUndecided(values, DoubleRegion.ENC_ALP, Double.NEGATIVE_INFINITY, JUST_BELOW_ZERO);
  }

  @Test
  void aStoredNegativeZeroDoesNotDisturbOtherBounds() {
    final double[] values = cents();
    values[7] = -0.0;
    assertServed(values, DoubleRegion.ENC_ALP, 0.25, 1.0, v -> v >= 0.25 && v <= 1.0);
    // Closed at zero from above: `le 0.0` admits both zeros, and so does the kernel.
    assertServed(values, DoubleRegion.ENC_ALP, Double.NEGATIVE_INFINITY, 0.0, v -> Double.compare(v, 0.0) <= 0);
  }

  @Test
  void verbatimDoublesAroundZeroAreUndecidedEvenWithoutAZero() {
    assertUndecided(verbatim(), DoubleRegion.ENC_PLAIN, 0.0, Double.POSITIVE_INFINITY);
    assertUndecided(verbatim(), DoubleRegion.ENC_PLAIN, Double.NEGATIVE_INFINITY, JUST_BELOW_ZERO);
  }

  @Test
  void verbatimDoublesOnOneSideOfZeroAnswer() {
    final double[] positive = Arrays.stream(verbatim()).map(Math::abs).toArray();
    final double[] negative = Arrays.stream(positive).map(v -> -v).toArray();
    assertServed(positive, DoubleRegion.ENC_PLAIN, 0.0, Double.POSITIVE_INFINITY, v -> Double.compare(v, 0.0) >= 0);
    assertServed(positive, DoubleRegion.ENC_PLAIN, Double.NEGATIVE_INFINITY, JUST_BELOW_ZERO,
        v -> Double.compare(v, 0.0) < 0);
    assertServed(negative, DoubleRegion.ENC_PLAIN, 0.0, Double.POSITIVE_INFINITY, v -> Double.compare(v, 0.0) >= 0);
    assertServed(negative, DoubleRegion.ENC_PLAIN, Double.NEGATIVE_INFINITY, JUST_BELOW_ZERO,
        v -> Double.compare(v, 0.0) < 0);
  }

  @Test
  void zeroAtEitherEndOfAColumnCountsAsAroundZero() {
    final double[] fromZero = Arrays.stream(verbatim()).map(Math::abs).toArray();
    fromZero[3] = -0.0;
    assertUndecided(fromZero, DoubleRegion.ENC_PLAIN, 0.0, Double.POSITIVE_INFINITY);
    final double[] toZero = Arrays.stream(fromZero).map(v -> -v).toArray();
    toZero[3] = -0.0;
    assertUndecided(toZero, DoubleRegion.ENC_PLAIN, 0.0, Double.POSITIVE_INFINITY);
  }
}
