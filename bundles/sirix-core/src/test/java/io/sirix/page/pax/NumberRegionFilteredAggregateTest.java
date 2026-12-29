/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page.pax;

import io.sirix.spec.Verifies;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.lang.foreign.MemorySegment;
import java.math.BigInteger;
import java.util.Arrays;
import java.util.Random;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The filtered aggregate over one tag of a number column gives the count, the exact sum and the
 * extremes of the values inside a closed interval, for every stored width and layout, or declines.
 *
 * <p>
 * Every case runs twice: with the vector loop allowed from the first call, and with the scalar loop
 * alone, which is what a cold process runs.
 */
@Verifies("QRY-906")
@Verifies("QRY-903")
final class NumberRegionFilteredAggregateTest {

  private static final int[] SIZES = {1, 2, 15, 16, 17, 63, 64, 65, 500, 1024};

  @AfterEach
  void restoreWriterAndWarmup() {
    BitUnpackSimd.resetWarmupForTesting();
    NumberRegion.clearPerTagWidthOverride();
    NumberRegion.clearCompactWriteOverride();
    NumberRegion.clearDeltaWriteOverride();
  }

  private static void inBothLoops(final Runnable check) {
    BitUnpackSimd.setWarmupRemainingForTesting(0);
    check.run();
    BitUnpackSimd.setWarmupRemainingForTesting(Integer.MAX_VALUE);
    check.run();
  }

  private static long[] randomResiduals(final int n, final int width, final long seed) {
    final Random random = new Random(seed);
    final long[] residuals = new long[n];
    for (int i = 0; i < n; i++) {
      residuals[i] = random.nextLong() & BitUnpackSimd.maskFor(width);
    }
    return residuals;
  }

  private static long[] randomLiveBits(final int n, final long seed) {
    final long[] bits = new long[ColumnLoad.bitmapWords(n)];
    final Random random = new Random(seed);
    for (int i = 0; i < n; i++) {
      if (random.nextInt(3) != 0) {
        bits[i >>> 6] |= 1L << (i & 63);
      }
    }
    return bits;
  }

  @Test
  void everyWidthAndSizeMatchesThePlainLoop() {
    for (int width = 1; width <= 64; width++) {
      for (final int n : SIZES) {
        final long base = width == 64
            ? 0L
            : -(1L << (width - 1));
        final FilteredAggregateFixture column =
            FilteredAggregateFixture.perTag(randomResiduals(n, width, width * 31L + n), width, base);
        final long[] sorted = column.values.clone();
        Arrays.sort(sorted);
        final long lower = sorted[n / 4];
        final long upper = sorted[n - 1 - n / 4];
        final long[] live = randomLiveBits(n, n);
        final String what = "width " + width + ", " + n + " values";
        inBothLoops(() -> {
          column.assertMatchesReference(lower, upper, null, what);
          column.assertMatchesReference(lower, Long.MAX_VALUE, null, what);
          column.assertMatchesReference(Long.MIN_VALUE, upper, null, what);
          column.assertMatchesReference(lower, upper, live, what + ", some deleted");
          column.assertMatchesReference(Long.MIN_VALUE, Long.MAX_VALUE, live, what + ", some deleted");
          column.assertMatchesReference(sorted[n / 2], sorted[n / 2], null, what);
        });
      }
    }
  }

  /** One match at every position in turn: no lane, no group and no tail position is skipped. */
  @ParameterizedTest
  @ValueSource(ints = {1, 7, 13, 56, 57, 59, 63, 64})
  void aSingleMatchIsFoundAtEveryPosition(final int width) {
    final int n = 73;
    for (int position = 0; position < n; position++) {
      final long[] residuals = new long[n];
      residuals[position] = 1L;
      final FilteredAggregateFixture column = FilteredAggregateFixture.perTag(residuals, width, 1000L);
      final String what = "width " + width + ", match at " + position;
      inBothLoops(() -> column.assertMatchesReference(1001L, 1001L, null, what));
    }
  }

  @Test
  void sumsBeyondTheLongRangeAreExact() {
    final long[] largest = new long[1024];
    Arrays.fill(largest, Long.MAX_VALUE);
    largest[0] = Long.MAX_VALUE - 1;
    final FilteredAggregateFixture positive = FilteredAggregateFixture.perTag(largest, 64, 0L);
    final long[] smallest = new long[1024];
    Arrays.fill(smallest, Long.MIN_VALUE);
    smallest[1023] = Long.MIN_VALUE + 1;
    final FilteredAggregateFixture negative = FilteredAggregateFixture.perTag(smallest, 64, 0L);
    final long[] both = new long[1024];
    for (int i = 0; i < both.length; i++) {
      both[i] = i % 3 == 0
          ? Long.MIN_VALUE + i
          : Long.MAX_VALUE - i;
    }
    final FilteredAggregateFixture mixed = FilteredAggregateFixture.perTag(both, 64, 0L);
    final FilteredAggregateFixture highBase =
        FilteredAggregateFixture.perTag(randomResiduals(1024, 10, 5L), 10, Long.MAX_VALUE - 1023L);
    inBothLoops(() -> {
      positive.assertMatchesReference(0L, Long.MAX_VALUE, null, "all near the largest long");
      negative.assertMatchesReference(Long.MIN_VALUE, 0L, null, "all near the smallest long");
      mixed.assertMatchesReference(Long.MIN_VALUE, Long.MAX_VALUE, null, "both ends of the range");
      mixed.assertMatchesReference(0L, Long.MAX_VALUE, null, "upper end of the range");
      highBase.assertMatchesReference(Long.MAX_VALUE - 500L, Long.MAX_VALUE, null, "narrow values over a high base");
    });
  }

  /**
   * A value that is not current stays out, however far the column's values and the interval reach.
   */
  @ParameterizedTest
  @ValueSource(longs = {0L, 1L, 50L, -50L, 1000L, 1L << 40, -(1L << 40)})
  void deletedValuesStayOutWhereverTheColumnLies(final long base) {
    final FilteredAggregateFixture column = FilteredAggregateFixture.perTag(randomResiduals(1024, 10, base), 10, base);
    final long[] live = randomLiveBits(1024, 29L);
    inBothLoops(() -> {
      column.assertMatchesReference(base + 100L, base + 100L + (1L << 45), live, "deleted, interval above");
      column.assertMatchesReference(base + 900L - (1L << 45), base + 900L, live, "deleted, interval below");
    });
  }

  /**
   * The interval of all longs excludes no value. A value that is not current stays out all the same,
   * from the count and from the extremes, whichever end of the range it holds.
   */
  @Test
  void theWidestIntervalLeavesOutWhatIsNotCurrent() {
    final long[] values = randomResiduals(1024, 64, 3L);
    values[5] = Long.MIN_VALUE;
    values[700] = Long.MAX_VALUE;
    final FilteredAggregateFixture column = FilteredAggregateFixture.perTag(values, 64, 0L);
    final long[] live = randomLiveBits(1024, 17L);
    for (int ends = 0; ends < 4; ends++) {
      live[5 >>> 6] = live[5 >>> 6] & ~(1L << 5) | (ends & 1L) << 5;
      live[700 >>> 6] = live[700 >>> 6] & ~(1L << (700 & 63)) | (ends >>> 1 & 1L) << (700 & 63);
      final String what = "current ends " + ends;
      inBothLoops(() -> column.assertMatchesReference(Long.MIN_VALUE, Long.MAX_VALUE, live, what));
    }
  }

  /**
   * The offsets the vector loop adds are {@code value - lo}. Their sum fits 64 bits only up to a
   * span; one below it, at it and above it must all be exact.
   */
  @Test
  void sumsAroundTheVectorLimitAreExact() {
    final int n = 1024;
    for (final long span : new long[] {(1L << 54) - 1L, 1L << 54, (1L << 54) + 1L, (1L << 55) - 1L}) {
      final long[] residuals = new long[n];
      Arrays.fill(residuals, span);
      residuals[7] = 0L;
      final FilteredAggregateFixture column = FilteredAggregateFixture.perTag(residuals, 56, -5L);
      inBothLoops(() -> column.assertMatchesReference(Long.MIN_VALUE, Long.MAX_VALUE, null, "span " + span));
    }
  }

  /** {@code low - base} would overflow for a low bound far below, or above, the stored range. */
  @Test
  void boundsFarOutsideTheStoredRangeDoNotOverflow() {
    for (final long base : new long[] {Long.MAX_VALUE - 1023L, Long.MIN_VALUE, 0L, -512L}) {
      final FilteredAggregateFixture column = FilteredAggregateFixture.perTag(randomResiduals(200, 10, 3L), 10, base);
      final long middle = column.values[0];
      final String what = "base " + base;
      inBothLoops(() -> {
        column.assertMatchesReference(Long.MIN_VALUE, middle, null, what);
        column.assertMatchesReference(middle, Long.MAX_VALUE, null, what);
        column.assertMatchesReference(Long.MIN_VALUE, Long.MAX_VALUE, null, what);
        column.assertMatchesReference(Long.MIN_VALUE, Long.MIN_VALUE, null, what);
        column.assertMatchesReference(Long.MAX_VALUE, Long.MAX_VALUE, null, what);
        column.assertMatchesReference(1L, 0L, null, what);
      });
    }
  }

  @Test
  void storedBoundsAloneAnswerWhenNothingMatches() {
    final FilteredAggregateFixture column = FilteredAggregateFixture.perTag(new long[] {3L, 9L, 5L}, 4, 100L);
    final long[] out = new long[NumberRegionSimd.AGG_SLOTS];
    for (final long[] interval : new long[][] {{110L, 200L}, {0L, 102L}, {105L, 104L}}) {
      assertTrue(FilteredAggregateFixture.aggregate(MemorySegment.NULL, column.header, 0, interval[0], interval[1],
          null, out));
      FilteredAggregateFixture.assertAggregate(column.values, interval[0], interval[1], null, out, "no value read");
    }
  }

  @Test
  void constantColumnIsAnsweredFromItsHeader() {
    for (final long constant : new long[] {0L, -3L, 41L, Long.MAX_VALUE, Long.MIN_VALUE}) {
      final long[] residuals = new long[1000];
      final FilteredAggregateFixture column = FilteredAggregateFixture.perTag(residuals, 0, constant);
      final long[] live = randomLiveBits(1000, 11L);
      final long[] out = new long[NumberRegionSimd.AGG_SLOTS];
      final String what = "constant " + constant;
      assertTrue(
          FilteredAggregateFixture.aggregate(MemorySegment.NULL, column.header, 0, constant, constant, null, out));
      FilteredAggregateFixture.assertAggregate(column.values, constant, constant, null, out, what);
      assertTrue(
          FilteredAggregateFixture.aggregate(MemorySegment.NULL, column.header, 0, constant, constant, live, out));
      FilteredAggregateFixture.assertAggregate(column.values, constant, constant, live, out, what + ", some deleted");
      final long[] none = new long[live.length];
      assertTrue(
          FilteredAggregateFixture.aggregate(MemorySegment.NULL, column.header, 0, constant, constant, none, out));
      FilteredAggregateFixture.assertAggregate(column.values, constant, constant, none, out, what + ", all deleted");
    }
  }

  /** Three fields on one page, in every layout the writer has for them; each tag answers alone. */
  @Test
  void everyWriterLayoutMatchesThePlainLoop() {
    final int perField = 300;
    final Random random = new Random(17L);
    final long[] values = new long[3 * perField];
    final int[] tags = new int[values.length];
    final long[][] byTag = new long[3][perField];
    for (int i = 0; i < values.length; i++) {
      final int tag = i % 3;
      values[i] = switch (tag) {
        case 0 -> 5_000_000L + random.nextInt(100);
        case 1 -> -70_000L + random.nextInt(140_000);
        default -> random.nextInt(9);
      };
      tags[i] = 100 + tag;
      byTag[tag][i / 3] = values[i];
    }
    NumberRegion.setDeltaWriteEnabled(false);
    for (final boolean perTag : new boolean[] {true, false}) {
      for (final boolean compact : new boolean[] {true, false}) {
        NumberRegion.setPerTagWidthEnabled(perTag);
        NumberRegion.setCompactWriteEnabled(compact);
        final MemorySegment payload =
            FilteredAggregateFixture.poisoned(NumberRegion.encode(values, tags, values.length));
        final NumberRegion.Header header = new NumberRegion.Header().parseInto(payload);
        assertEquals(perTag, header.isPerTag());
        assertEquals(!perTag && compact, NumberRegion.isCompact(header.encodingKind));
        final long[] live = randomLiveBits(perField, 23L);
        inBothLoops(() -> {
          for (int field = 0; field < 3; field++) {
            final int tag = NumberRegion.lookupTag(header, 100 + field);
            final long[] sorted = byTag[field].clone();
            Arrays.sort(sorted);
            for (final long[] bits : new long[][] {null, live}) {
              final long[] out = new long[NumberRegionSimd.AGG_SLOTS];
              assertTrue(FilteredAggregateFixture.aggregate(payload, header, tag, sorted[40], sorted[250], bits, out));
              FilteredAggregateFixture.assertAggregate(byTag[field], sorted[40], sorted[250], bits, out,
                  "layout " + header.encodingKind + ", field " + field);
            }
          }
        });
      }
    }
  }

  /** Two fields whose values need 64 bits page-wide: verbatim longs, the second field not at zero. */
  @Test
  void verbatimLongsMatchThePlainLoop() {
    NumberRegion.setPerTagWidthEnabled(false);
    NumberRegion.setDeltaWriteEnabled(false);
    final int perField = 101;
    final long[] values = new long[2 * perField];
    final int[] tags = new int[values.length];
    final long[] second = new long[perField];
    final Random random = new Random(3L);
    for (int i = 0; i < values.length; i++) {
      values[i] = i == 7
          ? Long.MIN_VALUE
          : i == 9
              ? Long.MAX_VALUE
              : random.nextLong();
      tags[i] = 1 + (i & 1);
      if ((i & 1) == 1) {
        second[i >>> 1] = values[i];
      }
    }
    final MemorySegment payload = FilteredAggregateFixture.poisoned(NumberRegion.encode(values, tags, values.length));
    final NumberRegion.Header header = new NumberRegion.Header().parseInto(payload);
    assertEquals(NumberRegion.ENC_PLAIN_LONG_ZM, header.encodingKind);
    final int tag = NumberRegion.lookupTag(header, 2);
    inBothLoops(() -> {
      for (final long lo : new long[] {Long.MIN_VALUE, -(1L << 61), 0L}) {
        final long[] out = new long[NumberRegionSimd.AGG_SLOTS];
        for (final long hi : new long[] {1L << 61, Long.MAX_VALUE}) {
          for (final long[] live : new long[][] {null, randomLiveBits(perField, 5L)}) {
            assertTrue(FilteredAggregateFixture.aggregate(payload, header, tag, lo, hi, live, out));
            FilteredAggregateFixture.assertAggregate(second, lo, hi, live, out, "verbatim longs");
          }
        }
      }
    });
  }

  /** QRY-907: a delta column is not read by position, so the page's records answer. */
  @Test
  @Verifies("QRY-907")
  void deltaColumnIsDeclinedUnlessItsBoundsDecide() {
    final long[] values = new long[600];
    for (int i = 0; i < values.length; i++) {
      values[i] = 1_700_000_000_000L + 1000L * i;
    }
    final MemorySegment payload =
        FilteredAggregateFixture.poisoned(NumberRegion.encode(values, new int[values.length], values.length));
    final NumberRegion.Header header = new NumberRegion.Header().parseInto(payload);
    assertTrue(NumberRegion.isDelta(header.encodingKind), "the fixture must elect the delta layout");
    final long[] out = new long[NumberRegionSimd.AGG_SLOTS];
    assertFalse(FilteredAggregateFixture.aggregate(payload, header, 0, values[10], values[20], null, out));
    assertTrue(FilteredAggregateFixture.aggregate(payload, header, 0, 0L, values[0] - 1L, null, out));
    FilteredAggregateFixture.assertAggregate(values, 0L, values[0] - 1L, null, out, "delta, nothing matches");
  }

  /**
   * QRY-905: the span decides nothing but the form of the sum. Every value here is as far from the
   * lower bound as its width allows, so whole offsets overflow 64 bits after a few of them.
   */
  @ParameterizedTest
  @Verifies("QRY-905")
  @ValueSource(ints = {55, 56, 57, 58, 63, 64})
  void sumsOfTheWidestSpansAreExact(final int width) {
    final int n = 1024;
    final long[] residuals = new long[n];
    Arrays.fill(residuals, BitUnpackSimd.maskFor(width));
    residuals[3] = 0L;
    residuals[900] = BitUnpackSimd.maskFor(width) >>> 1;
    if (width == Long.SIZE) {
      Arrays.fill(residuals, Long.MAX_VALUE);
      residuals[3] = Long.MIN_VALUE;
      residuals[900] = 0xFFFF_FFFFL;
    }
    final FilteredAggregateFixture column = FilteredAggregateFixture.perTag(residuals, width, width == Long.SIZE
        ? 0L
        : -(1L << (width - 1)));
    final long[] live = randomLiveBits(n, width);
    inBothLoops(() -> {
      column.assertMatchesReference(Long.MIN_VALUE, Long.MAX_VALUE, null, "width " + width);
      column.assertMatchesReference(Long.MIN_VALUE, Long.MAX_VALUE, live, "width " + width + ", some deleted");
      column.assertMatchesReference(column.header.tagMin[0] + 1L, Long.MAX_VALUE, null, "width " + width + ", open");
    });
  }

  /**
   * The offsets of these values add up to 2^64 exactly, and only the carries out of their low halves
   * take them there.
   */
  @Test
  void aSumThatCrossesTheLimbByItsLowHalvesIsExact() {
    final long[] values = new long[64];
    Arrays.fill(values, Long.MIN_VALUE);
    values[9] = -1L;
    values[40] = -1L;
    values[63] = Long.MIN_VALUE + 2L;
    final FilteredAggregateFixture column = FilteredAggregateFixture.perTag(values, Long.SIZE, 0L);
    inBothLoops(() -> column.assertMatchesReference(Long.MIN_VALUE, Long.MAX_VALUE, null, "carry of the low halves"));
  }

  /**
   * Groups never reach behind the last one that may start, and a tail of values stays behind them.
   */
  @Test
  void wholeGroupsEndWithTheLastOneThatMayStart() {
    final int lanes = ColumnLoad.LANES;
    for (final int start : new int[] {0, 5}) {
      assertEquals(start, NumberRegionSimd.groupsEnd(start, -1), "no group fits the payload");
      for (int last = start - lanes; last <= start + 3 * lanes; last++) {
        int expected = start;
        while (expected <= last) {
          expected += lanes;
        }
        assertEquals(expected, NumberRegionSimd.groupsEnd(start, last), "start " + start + ", last " + last);
      }
    }
  }

  /** QRY-905: few current values, in every position of a word, across words that hold none. */
  @Test
  @Verifies("QRY-905")
  void fewCurrentValuesMatchThePlainLoop() {
    final int n = 700;
    final FilteredAggregateFixture column = FilteredAggregateFixture.perTag(randomResiduals(n, 11, 29L), 11, -900L);
    inBothLoops(() -> {
      for (int only = 0; only < n; only++) {
        final long[] live = new long[ColumnLoad.bitmapWords(n)];
        live[only >>> 6] |= 1L << (only & 63);
        column.assertMatchesReference(Long.MIN_VALUE, Long.MAX_VALUE, live, "only value " + only);
        live[0] |= 1L;
        live[(n - 1) >>> 6] |= 1L << ((n - 1) & 63);
        column.assertMatchesReference(Long.MIN_VALUE, Long.MAX_VALUE, live, "both ends and value " + only);
      }
    });
  }

  /** QRY-905: how many current values mean value by value, and that one more means groups. */
  @Test
  @Verifies("QRY-905")
  void theShareOfCurrentValuesDecidesTheLoop() {
    for (final int width : new int[] {1, 40, 56}) {
      assertEquals(0, NumberRegionSimd.valuesWorthGrouping(0, 1000, width));
      assertEquals(0, NumberRegionSimd.valuesWorthGrouping(125, 1000, width));
      assertEquals(1000, NumberRegionSimd.valuesWorthGrouping(126, 1000, width));
      assertEquals(1000, NumberRegionSimd.valuesWorthGrouping(1000, 1000, width));
    }
    assertEquals(0, NumberRegionSimd.valuesWorthGrouping(64, 1024, 64));
    assertEquals(1024, NumberRegionSimd.valuesWorthGrouping(65, 1024, 64));
  }

  /** The next current value: from any position, over words that hold none, and never past the end. */
  @Test
  void theNextCurrentValueIsTheFirstSetBitInsideTheColumn() {
    final int start = 5;
    final int n = 200;
    final Random random = new Random(41L);
    for (int round = 0; round < 50; round++) {
      final long[] live = new long[ColumnLoad.bitmapWords(n)];
      for (int bit = 0; bit < round % 7; bit++) {
        final int k = random.nextInt(live.length * Long.SIZE); // bits behind the last value may be set
        live[k >>> 6] |= 1L << (k & 63);
      }
      for (int k = 0; k <= n; k++) {
        int expected = k;
        while (expected < n && (live[expected >>> 6] >>> (expected & 63) & 1L) == 0L) {
          expected++;
        }
        assertEquals(start + expected, NumberRegionSimd.nextLive(live, start + k, start, start + n));
        assertEquals(start + k, NumberRegionSimd.nextLive(null, start + k, start, start + n));
      }
    }
  }

  /** A bitmap may end with the column's last word: the search reads no word behind it. */
  @Test
  void theSearchForACurrentValueStaysInsideTheBitmap() {
    for (final int start : new int[] {0, 64}) {
      final long[] live = {1L, 0L};
      final int end = start + 2 * Long.SIZE;
      assertEquals(start, NumberRegionSimd.nextLive(live, start, start, end));
      assertEquals(end, NumberRegionSimd.nextLive(live, start + 1, start, end));
    }
  }

  /** The prefix that one 8-byte load decodes is as long as the bytes allow, and never longer. */
  @Test
  void oneLoadDecodesExactlyThePrefixWhoseEightBytesAreStored() {
    for (int width = 1; width <= 64; width++) {
      for (int bytes = 0; bytes <= 80; bytes++) {
        int expected = 0;
        if (width <= 57 || width == 64) {
          while ((((long) expected * width) >>> 3) + Long.BYTES <= bytes) {
            expected++;
          }
        }
        assertEquals(expected, NumberRegionSimd.oneWordEnd(bytes, width), "width " + width + ", bytes " + bytes);
      }
    }
    assertEquals(Integer.MAX_VALUE, NumberRegionSimd.oneWordEnd(1L << 40, 1));
  }

  @Test
  void theSumHasASignedHighLimb() {
    final FilteredAggregateFixture column = FilteredAggregateFixture.perTag(new long[] {1L, 2L, 3L}, 2, -10L);
    final long[] out = new long[NumberRegionSimd.AGG_SLOTS];
    assertTrue(FilteredAggregateFixture.aggregate(column.payload, column.header, 0, -9L, -8L, null, out));
    assertEquals(BigInteger.valueOf(-17L), FilteredAggregateFixture.sumOf(out));
    assertEquals(-1L, out[NumberRegionSimd.AGG_SUM_HI]);
  }
}
