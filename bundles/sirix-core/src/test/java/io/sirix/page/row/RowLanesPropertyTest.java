/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page.row;

import io.sirix.spec.Verifies;

import net.jqwik.api.ForAll;
import net.jqwik.api.Property;

import org.junit.jupiter.api.Test;

import java.math.BigInteger;
import java.util.Arrays;
import java.util.BitSet;
import java.util.Random;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * FMT-274: a lane is decoded without a look at each number exactly if none of its codes can be a
 * number that is refused.
 */
@Verifies("FMT-274")
final class RowLanesPropertyTest {

  private static final BigInteger WRAP = BigInteger.ONE.shiftLeft(Long.SIZE - 1);

  /** The smallest and the largest number of a class. */
  private static long[] range(final int valueClass) {
    return switch (valueClass) {
      case ValueClass.INTEGER -> new long[] {Integer.MIN_VALUE, Integer.MAX_VALUE};
      case ValueClass.BOOLEAN -> new long[] {0, 1};
      case ValueClass.LONG, ValueClass.DOUBLE -> new long[] {Long.MIN_VALUE, Long.MAX_VALUE};
      default -> new long[] {TimestampText.time(0, valueClass),
          TimestampText.time(TimestampText.times(valueClass) - 1, valueClass)};
    };
  }

  @Property(tries = 20_000)
  void aLaneIsTakenAtOnceExactlyIfEveryCodeIsANumber(@ForAll final long seed) {
    final Random random = new Random(seed);
    final int[] classes = {ValueClass.INTEGER, ValueClass.BOOLEAN, ValueClass.LONG, ValueClass.DOUBLE, ValueClass.DATE,
        ValueClass.TIME_T, ValueClass.TIME_SPACE, ValueClass.TIME_Z};
    final int valueClass = classes[random.nextInt(classes.length)];
    final long[] range = range(valueClass);
    final int width = random.nextInt(3) == 0
        ? random.nextInt(Long.SIZE + 1)
        : random.nextInt(34);
    final long divisor = random.nextInt(3) == 0
        ? 1 + (random.nextLong() >>> 32 + random.nextInt(32))
        : 1;
    final BigInteger most =
        BigInteger.ONE.shiftLeft(width).subtract(BigInteger.ONE).multiply(BigInteger.valueOf(divisor));
    // Near the smallest number, near the last base from which the largest code still fits, or anywhere.
    final long base = switch (random.nextInt(4)) {
      case 0 -> range[0] + random.nextInt(5) - 2;
      case 1 -> range[1] + random.nextInt(5) - 2;
      case 2 -> BigInteger.valueOf(range[1]).subtract(most).longValue() + random.nextInt(5) - 2;
      default -> random.nextLong() >> random.nextInt(Long.SIZE);
    };
    // A product must be a number; a long may go around, as the encoder counts from the smallest without
    // a sign.
    final boolean product = divisor == 1 || most.compareTo(WRAP) < 0;
    final boolean inRange = valueClass == ValueClass.LONG || valueClass == ValueClass.DOUBLE || base >= range[0]
        && base <= range[1] && BigInteger.valueOf(base).add(most).compareTo(BigInteger.valueOf(range[1])) <= 0;
    assertEquals(product && inRange, RowLanes.isAnyCodeANumber(valueClass, base, divisor, width),
        () -> "class " + valueClass + ", base " + base + ", divisor " + divisor + ", width " + width);
  }

  @Test
  void timesWithMillisecondsAreLookedAtOneByOne() {
    assertFalse(
        RowLanes.isAnyCodeANumber(ValueClass.TIME_MILLIS, TimestampText.time(0, ValueClass.TIME_MILLIS), 1, 28));
  }

  /**
   * Products that end one below the largest number still fit; so does a base of any sign with them,
   * for a long goes around.
   */
  @Test
  void theLargestProductThatIsANumberIsTakenAtOnce() {
    for (int shift = 7; shift < 32; shift++) {
      assertTrue(RowLanes.isAnyCodeANumber(ValueClass.LONG, -1, 1L << shift, 63 - shift));
      assertFalse(RowLanes.isAnyCodeANumber(ValueClass.LONG, -1, (1L << shift) + 1, 63 - shift));
    }
  }

  @Property(tries = 5_000)
  void aSetOfTextsIsOneRangeExactlyIfNoTextInBetweenIsMissing(@ForAll final long seed) {
    final Random random = new Random(seed);
    final int count = 1 + random.nextInt(random.nextBoolean()
        ? 200
        : 1_024);
    final BitSet texts = new BitSet();
    if (random.nextInt(8) != 0) {
      final int first = random.nextInt(count);
      texts.set(first, first + 1 + random.nextInt(count - first));
      for (int i = random.nextInt(4); i > 0; i--) {
        texts.flip(random.nextInt(count));
      }
    }
    final long[] set = Arrays.copyOf(texts.toLongArray(), count + 63 >>> 6);
    final int first = texts.nextSetBit(0);
    final long expected = first < 0
        ? RowLanes.NO_TEXT
        : texts.nextClearBit(first) == texts.length()
            ? first + (texts.length() - 1L) * (1L << 32)
            : RowLanes.SEVERAL_RANGES;
    assertEquals(expected, RowLanes.rangeOf(set, count), () -> count + " texts, of these " + texts);
  }
}
