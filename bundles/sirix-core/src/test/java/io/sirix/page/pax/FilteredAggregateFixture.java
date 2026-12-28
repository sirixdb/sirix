/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page.pax;

import java.lang.foreign.Arena;
import java.lang.foreign.MemorySegment;
import java.lang.foreign.ValueLayout;
import java.math.BigInteger;
import java.util.Arrays;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * One tag's column at a chosen bit width, and the reference every filtered-aggregate kernel test
 * compares with: a loop over the plain values that sums in {@link BigInteger}.
 *
 * <p>
 * The payload ends with the last value's last byte, so a checked read past the end throws. The
 * bytes behind it are all ones, so an unchecked read past the end changes the decoded value.
 */
final class FilteredAggregateFixture {

  private static final int SLACK_BYTES = 256;

  final long[] values;
  final NumberRegion.Header header;
  final MemorySegment payload;

  private FilteredAggregateFixture(final long[] values, final NumberRegion.Header header, final MemorySegment payload) {
    this.values = values;
    this.header = header;
    this.payload = payload;
  }

  /**
   * A per-tag column of {@code residuals}, each {@code width} bits wide, over {@code base}. The
   * writer emits no width between 57 and 63; the reader accepts them, so the header is built by hand.
   */
  static FilteredAggregateFixture perTag(final long[] residuals, final int width, final long base) {
    final int n = residuals.length;
    final long[] values = new long[n];
    long min = Long.MAX_VALUE;
    long max = Long.MIN_VALUE;
    for (int i = 0; i < n; i++) {
      values[i] = base + (residuals[i] & BitUnpackSimd.maskFor(width));
      min = Math.min(min, values[i]);
      max = Math.max(max, values[i]);
    }
    final NumberRegion.Header h = new NumberRegion.Header();
    h.encodingKind = NumberRegion.ENC_PER_TAG_FOR;
    h.count = n;
    h.dictSize = 1;
    h.tagStart = new int[] {0};
    h.tagCount = new int[] {n};
    h.tagMin = new long[] {min};
    h.tagMax = new long[] {max};
    h.tagWidth = new byte[] {(byte) width};
    h.tagDecodeBase = new long[] {base};
    h.tagValueOffset = new int[] {0};
    return new FilteredAggregateFixture(values, h, poisoned(packTight(residuals, width)));
  }

  /** The payload in native memory, followed by bytes that are all ones. */
  static MemorySegment poisoned(final byte[] bytes) {
    final MemorySegment whole = Arena.ofAuto().allocate((long) bytes.length + SLACK_BYTES, Long.BYTES).fill((byte) -1);
    MemorySegment.copy(bytes, 0, whole, ValueLayout.JAVA_BYTE, 0L, bytes.length);
    return whole.asSlice(0L, bytes.length);
  }

  /** Little-endian bit packing without padding: value {@code i} starts at bit {@code i * width}. */
  static byte[] packTight(final long[] residuals, final int width) {
    final byte[] out = new byte[(int) (((long) residuals.length * width + 7L) >>> 3)];
    for (int i = 0; i < residuals.length; i++) {
      for (int b = 0; b < width; b++) {
        if ((residuals[i] >>> b & 1L) != 0L) {
          final long bit = (long) i * width + b;
          out[(int) (bit >>> 3)] |= (byte) (1 << (bit & 7L));
        }
      }
    }
    return out;
  }

  /**
   * All five results of the kernel: it is asked once for the sum and once for the extremes. Both
   * answers must count alike, and hold in the slots not asked for what no value would give.
   */
  static boolean aggregate(final MemorySegment payload, final NumberRegion.Header header, final int tag, final long lo,
      final long hi, final long[] liveBits, final long[] out) {
    final long[] extremes = {-7L, -7L, -7L, -7L, -7L};
    Arrays.fill(out, -7L);
    final boolean answered = NumberRegionSimd.aggregateMatching(payload, header, tag, lo, hi, liveBits, false, out);
    assertEquals(answered, NumberRegionSimd.aggregateMatching(payload, header, tag, lo, hi, liveBits, true, extremes));
    if (answered) {
      assertEquals(out[NumberRegionSimd.AGG_COUNT], extremes[NumberRegionSimd.AGG_COUNT], "both forms count alike");
      assertEquals(Long.MAX_VALUE, out[NumberRegionSimd.AGG_MIN], "minimum not asked for");
      assertEquals(Long.MIN_VALUE, out[NumberRegionSimd.AGG_MAX], "maximum not asked for");
      assertEquals(BigInteger.ZERO, sumOf(extremes), "sum not asked for");
      out[NumberRegionSimd.AGG_MIN] = extremes[NumberRegionSimd.AGG_MIN];
      out[NumberRegionSimd.AGG_MAX] = extremes[NumberRegionSimd.AGG_MAX];
    }
    return answered;
  }

  /** Runs the kernel over the whole tag and compares every result with the reference. */
  void assertMatchesReference(final long lo, final long hi, final long[] liveBits, final String what) {
    final long[] out = new long[NumberRegionSimd.AGG_SLOTS];
    assertTrue(aggregate(payload, header, 0, lo, hi, liveBits, out), what + ": declined");
    assertAggregate(values, lo, hi, liveBits, out, what);
  }

  static void assertAggregate(final long[] values, final long lo, final long hi, final long[] liveBits,
      final long[] out, final String what) {
    long count = 0L;
    BigInteger sum = BigInteger.ZERO;
    long min = Long.MAX_VALUE;
    long max = Long.MIN_VALUE;
    for (int i = 0; i < values.length; i++) {
      final boolean live = liveBits == null || (liveBits[i >>> 6] >>> (i & 63) & 1L) != 0L;
      if (live && values[i] >= lo && values[i] <= hi) {
        count++;
        sum = sum.add(BigInteger.valueOf(values[i]));
        min = Math.min(min, values[i]);
        max = Math.max(max, values[i]);
      }
    }
    final String where = what + " [" + lo + ", " + hi + "]";
    assertEquals(count, out[NumberRegionSimd.AGG_COUNT], where + " count");
    assertEquals(sum, sumOf(out), where + " sum");
    assertEquals(min, out[NumberRegionSimd.AGG_MIN], where + " min");
    assertEquals(max, out[NumberRegionSimd.AGG_MAX], where + " max");
  }

  /** The kernel's 128-bit sum. */
  static BigInteger sumOf(final long[] out) {
    return BigInteger.valueOf(out[NumberRegionSimd.AGG_SUM_HI])
                     .shiftLeft(Long.SIZE)
                     .add(new BigInteger(Long.toUnsignedString(out[NumberRegionSimd.AGG_SUM_LO])));
  }
}
