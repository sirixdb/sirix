package io.sirix.index.aggregate;

import java.math.BigInteger;
import java.util.Arrays;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

final class AggregateSummaryTest {
  @Test
  void reusedSummaryPreservesWideSumsAndOwnsItsArrays() {
    final long[] sums = {5, 3, Long.MIN_VALUE, 0, 2, Long.MAX_VALUE, -1};
    final long[] minimum = {Long.MIN_VALUE, -7};
    final long[] maximum = {Long.MAX_VALUE, 11};
    final AggregateSummary summary = summary(sums, minimum, maximum);
    Arrays.fill(sums, 0);
    Arrays.fill(minimum, 0);
    Arrays.fill(maximum, 0);

    assertEquals(5, summary.count());
    assertEquals(3, summary.present(0));
    assertEquals(2, summary.present(1));
    assertEquals(BigInteger.ONE.shiftLeft(63), summary.sum(0));
    assertEquals(BigInteger.ONE.shiftLeft(63).negate().subtract(BigInteger.ONE), summary.sum(1));
    assertFalse(summary.sumFitsLong(0));
    assertThrows(ArithmeticException.class, () -> summary.sumLongExact(1));
    assertEquals(Long.MIN_VALUE, summary.min(0));
    assertEquals(Long.MAX_VALUE, summary.max(0));
    assertEquals(-7, summary.min(1));
    assertEquals(11, summary.max(1));
  }

  /**
   * A lane outside the answer is refused before its place is computed. The place of a lane far
   * outside wraps around: three times 1,431,655,765 is one below 2^32, the place of the record count,
   * and twice the smallest integer is 0, the minimum of the first lane.
   */
  @Test
  void aLaneOutsideTheAnswerIsRefusedAlsoWhereItsPlaceWrapsAround() {
    final AggregateSummary summary = summary(new long[] {5, 3, 40, 0, 2, 60, 0}, new long[] {4, 6}, new long[] {8, 9});
    assertEquals(3, summary.present(0));
    assertEquals(2, summary.present(1));
    assertEquals(6, summary.min(1));
    assertEquals(9, summary.max(1));
    for (final int lane : new int[] {-1, 2, 3, Integer.MAX_VALUE, Integer.MIN_VALUE, Integer.MIN_VALUE + 1,
        1_431_655_765, 1_431_655_766, -1_431_655_765, 715_827_883, -715_827_882}) {
      assertThrows(IndexOutOfBoundsException.class, () -> summary.present(lane), "present, lane " + lane);
      assertThrows(IndexOutOfBoundsException.class, () -> summary.min(lane), "minimum, lane " + lane);
      assertThrows(IndexOutOfBoundsException.class, () -> summary.max(lane), "maximum, lane " + lane);
      assertThrows(IndexOutOfBoundsException.class, () -> summary.sum(lane), "sum, lane " + lane);
      assertThrows(IndexOutOfBoundsException.class, () -> summary.sumFitsLong(lane), "sum, lane " + lane);
      assertThrows(IndexOutOfBoundsException.class, () -> summary.sumLongExact(lane), "sum, lane " + lane);
    }
  }

  @Test
  void mergingReusedSummaryDoesNotModifyItsInputs() {
    final long[] sums = {1, 1, 7, 0};
    final long[] minimum = {7};
    final long[] maximum = {7};
    final AggregateSummary summary = summary(sums, minimum, maximum);
    summary.add(summary(new long[] {1, 1, -9, -1}, new long[] {-9}, new long[] {-9}));

    assertEquals(2, summary.count());
    assertEquals(2, summary.present(0));
    assertEquals(-2, summary.sumLongExact(0));
    assertEquals(-9, summary.min(0));
    assertEquals(7, summary.max(0));
    assertEquals(7, sums[2]);
    assertEquals(7, minimum[0]);
    assertEquals(7, maximum[0]);
  }

  /**
   * Each lane is merged by itself, in place and in a table, and its sum is the exact sum of the two.
   */
  @Test
  void mergingAddsEveryLaneExactly() {
    final BigInteger[] values = {BigInteger.ZERO, BigInteger.ONE, BigInteger.ONE.negate(),
        BigInteger.valueOf(Long.MAX_VALUE), BigInteger.valueOf(Long.MIN_VALUE), BigInteger.ONE.shiftLeft(64),
        BigInteger.ONE.shiftLeft(64).subtract(BigInteger.ONE), BigInteger.valueOf(-3).shiftLeft(70)};
    for (int lanes = 1; lanes <= 16; lanes++) {
      for (int shift = 0; shift < values.length; shift++) {
        final AggregateSummary merged = lanes(lanes, 1, 0, values);
        final AggregateSummary added = lanes(lanes, 100, shift, values);
        final AggregateSummary.Table table = new AggregateSummary.Table(lanes, 1);
        table.append(merged);
        table.add(0, added);
        merged.add(added);
        final AggregateSummary row = new AggregateSummary(lanes);
        table.read(0, row);
        assertEquals(101, merged.count());
        assertEquals(101, row.count());
        for (int lane = 0; lane < lanes; lane++) {
          final String context = lanes + " lanes, shift " + shift + ", lane " + lane;
          assertEquals(101 + 2 * lane, merged.present(lane), context);
          assertEquals(values[lane % values.length].add(values[(lane + shift) % values.length]), merged.sum(lane),
              context);
          assertEquals(1 - lane, merged.min(lane), context);
          assertEquals(100 + lane, merged.max(lane), context);
          assertEquals(values[(lane + shift) % values.length], added.sum(lane), context);
          final BigInteger sum = merged.sum(lane);
          assertEquals(sum.bitLength() < Long.SIZE, merged.sumFitsLong(lane), context);
          if (merged.sumFitsLong(lane)) {
            assertEquals(sum.longValueExact(), merged.sumLongExact(lane), context);
          }
          assertEquals(merged.present(lane), row.present(lane), context);
          assertEquals(sum, row.sum(lane), context);
          assertEquals(merged.min(lane), row.min(lane), context);
          assertEquals(merged.max(lane), row.max(lane), context);
        }
      }
    }
  }

  /**
   * Two summaries of two lanes are added lane by lane: the present values, the low word of a sum with
   * its carry into the high word, and high words that are not zero themselves. A table adds the same.
   */
  @Test
  void summariesOfTwoLanesAreAddedLaneByLaneWithTheirHighWords() {
    final long[] first = {4, 3, -1, 5, 2, Long.MIN_VALUE, 7};
    final long[] second = {6, 5, 2, 9, 4, Long.MIN_VALUE, 11};
    final AggregateSummary summary = summary(first, new long[] {-3, 10}, new long[] {8, 20});
    summary.add(summary(second, new long[] {-5, 12}, new long[] {6, 30}));
    final AggregateSummary.Table table = new AggregateSummary.Table(2, 1);
    table.append(summary(first, new long[] {-3, 10}, new long[] {8, 20}));
    table.add(0, summary(second, new long[] {-5, 12}, new long[] {6, 30}));
    final AggregateSummary row = new AggregateSummary(2);
    table.read(0, row);
    for (final AggregateSummary result : new AggregateSummary[] {summary, row}) {
      assertEquals(10, result.count());
      assertEquals(8, result.present(0));
      assertEquals(6, result.present(1));
      // -1 and 2 as unsigned words are 2^64 + 1: the carry goes to the high words 5 and 9.
      assertEquals(BigInteger.valueOf(15).shiftLeft(64).add(BigInteger.ONE), result.sum(0));
      // Twice 2^63 is 2^64: the low word is 0, the carry goes to the high words 7 and 11.
      assertEquals(BigInteger.valueOf(19).shiftLeft(64), result.sum(1));
      assertEquals(-5, result.min(0));
      assertEquals(8, result.max(0));
      assertEquals(10, result.min(1));
      assertEquals(30, result.max(1));
    }
  }

  /** A sum of zero fits a long. A sum of minus 2^64 has a low word of zero too, and does not. */
  @Test
  void aSumWithALowWordOfZeroFitsALongOnlyIfItIsZero() {
    final AggregateSummary zero = summary(new long[] {1, 1, 0, 0}, new long[] {0}, new long[] {0});
    assertTrue(zero.sumFitsLong(0));
    assertEquals(0, zero.sumLongExact(0));
    final AggregateSummary wide = summary(new long[] {1, 1, 0, -1}, new long[] {0}, new long[] {0});
    assertEquals(BigInteger.ONE.shiftLeft(64).negate(), wide.sum(0));
    assertFalse(wide.sumFitsLong(0));
    assertThrows(ArithmeticException.class, () -> wide.sumLongExact(0));
  }

  @Test
  void tableCopiesRowsAndSupportsGrowthAndMergingWithoutEscapingState() {
    final AggregateSummary.Table table = new AggregateSummary.Table(1, 0);
    final AggregateSummary source = summary(new long[] {1, 1, 7, 0}, new long[] {7}, new long[] {7});
    for (int row = 0; row < 100; row++) {
      assertEquals(row, table.append(source));
    }
    source.add(summary(new long[] {1, 1, -9, -1}, new long[] {-9}, new long[] {-9}));
    table.add(50, source);
    final AggregateSummary destination = new AggregateSummary(1);
    table.read(50, destination);
    assertEquals(3, destination.count());
    assertEquals(3, destination.present(0));
    assertEquals(5, destination.sumLongExact(0));
    assertEquals(-9, destination.min(0));
    assertEquals(7, destination.max(0));
    destination.add(source);
    table.read(49, destination);
    assertEquals(1, destination.count());
    assertEquals(7, destination.sumLongExact(0));
    assertEquals(7, destination.min(0));
    table.read(50, destination);
    assertEquals(3, destination.count());
    assertEquals(5, destination.sumLongExact(0));
    assertEquals(100, table.size());
  }

  @Test
  void tableKeepsWideCarriesAndSignedExtremaExact() {
    final AggregateSummary.Table table = new AggregateSummary.Table(2, 1);
    table.append(summary(new long[] {1, 1, Long.MAX_VALUE, 0, 1, Long.MIN_VALUE, -1},
        new long[] {Long.MAX_VALUE, Long.MIN_VALUE}, new long[] {Long.MAX_VALUE, Long.MIN_VALUE}));
    table.add(0, summary(new long[] {1, 1, 1, 0, 1, -1, -1}, new long[] {1, -1}, new long[] {1, -1}));
    final AggregateSummary result = new AggregateSummary(2);
    table.read(0, result);
    assertEquals(BigInteger.ONE.shiftLeft(63), result.sum(0));
    assertEquals(BigInteger.ONE.shiftLeft(63).negate().subtract(BigInteger.ONE), result.sum(1));
    assertEquals(1, result.min(0));
    assertEquals(Long.MAX_VALUE, result.max(0));
    assertEquals(Long.MIN_VALUE, result.min(1));
    assertEquals(-1, result.max(1));
  }

  @Test
  void tableValidatesRowsLanesCapacityAndCountOverflow() {
    assertThrows(IllegalArgumentException.class, () -> new AggregateSummary.Table(17, 0));
    assertThrows(IllegalArgumentException.class, () -> new AggregateSummary.Table(1, -1));
    assertThrows(IllegalArgumentException.class, () -> new AggregateSummary.Table(16, Integer.MAX_VALUE));
    final AggregateSummary.Table table = new AggregateSummary.Table(0, 0);
    table.append(summary(new long[] {Long.MAX_VALUE}, new long[0], new long[0]));
    assertThrows(ArithmeticException.class, () -> table.add(0, summary(new long[] {1}, new long[0], new long[0])));
    assertThrows(IndexOutOfBoundsException.class, () -> table.read(1, new AggregateSummary(0)));
    assertThrows(IllegalArgumentException.class, () -> table.append(new AggregateSummary(1)));
    assertThrows(IllegalArgumentException.class, () -> table.read(0, new AggregateSummary(1)));
    assertThrows(IllegalArgumentException.class, () -> table.add(0, new AggregateSummary(1)));
    final AggregateSummary.Table wide = new AggregateSummary.Table(16, 0);
    wide.append(new AggregateSummary(16));
    final AggregateSummary destination = new AggregateSummary(16);
    wide.read(0, destination);
    assertEquals(Long.MAX_VALUE, destination.min(15));
    assertEquals(Long.MIN_VALUE, destination.max(15));
  }

  private static AggregateSummary lanes(final int lanes, final int base, final int shift, final BigInteger[] values) {
    final long[] sums = new long[1 + 3 * lanes];
    final long[] minimum = new long[lanes];
    final long[] maximum = new long[lanes];
    sums[0] = base;
    for (int lane = 0; lane < lanes; lane++) {
      final BigInteger value = values[(lane + shift) % values.length];
      sums[1 + 3 * lane] = base + lane;
      sums[2 + 3 * lane] = value.longValue();
      sums[3 + 3 * lane] = value.shiftRight(64).longValue();
      minimum[lane] = base - lane;
      maximum[lane] = base + lane;
    }
    return summary(sums, minimum, maximum);
  }

  private static AggregateSummary summary(final long[] sums, final long[] minimum, final long[] maximum) {
    final AggregateSummary result = new AggregateSummary(minimum.length);
    assertEquals(sums.length, result.totals().length);
    System.arraycopy(sums, 0, result.totals(), 0, sums.length);
    for (int lane = 0; lane < minimum.length; lane++) {
      result.setExtrema(lane, minimum[lane], maximum[lane]);
    }
    return result;
  }
}
