/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page.pax;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;

import java.lang.foreign.MemorySegment;
import java.util.Arrays;
import java.util.SplittableRandom;
import org.junit.jupiter.api.Test;

/** The vector plans of {@link BitUnpackSimd} against columns that are put together bit by bit. */
final class BitUnpackPlanTest {
  private static final byte DIRT = (byte) 0xa5;

  /** Every phase of a group, with a plan of its own instead of the one kept for the width. */
  @Test
  void aPlanUnpacksEveryWidthInGroups() {
    final SplittableRandom random = new SplittableRandom(5);
    final int lanes = BitUnpackSimd.lanes();
    final long[] group = new long[lanes];
    for (int width = 1; width <= BitUnpackSimd.MAX_BIT_WIDTH; width++) {
      final long[] residuals = residuals(random, width, 64 + lanes);
      // Two vectors are loaded from the word a group starts in.
      final byte[] column = model(residuals, width, 3, 2 * Long.BYTES * lanes + Long.BYTES);
      final BitUnpackSimd.Plan plan = new BitUnpackSimd.Plan(width);
      for (int from = 0; from <= 64; from++) {
        plan.unpack(MemorySegment.ofArray(column), 3, from).intoArray(group, 0);
        assertArrayEquals(Arrays.copyOfRange(residuals, from, from + lanes), group, width + " bits from " + from);
      }
    }
  }

  /**
   * The last group whose two loads end inside the buffer: found here by trying every group. One more
   * would read behind the page, one less would leave values to the slow tail.
   */
  @Test
  void theLastGroupIsTheLastOneWhoseLoadsStayInTheBuffer() {
    final int loaded = Long.BYTES * BitUnpackSimd.lanes() + Long.BYTES;
    for (int width = 1; width <= BitUnpackSimd.MAX_BIT_WIDTH; width++) {
      for (final int offset : new int[] {0, 3, 8, 21}) {
        for (int length = 0; length <= offset + loaded + 40; length++) {
          int expected = -1;
          while (offset + ((expected + 1) * width >>> 6) * Long.BYTES + loaded <= length) {
            expected++;
          }
          assertEquals(expected, BitUnpackSimd.lastVectorGroupStart(length, offset, width),
              width + " bits at " + offset + " of " + length + " bytes");
        }
      }
    }
    assertEquals(-1, BitUnpackSimd.lastVectorGroupStart(1L << 20, 0, BitUnpackSimd.MAX_BIT_WIDTH + 1));
  }

  private static long[] residuals(final SplittableRandom random, final int width, final int count) {
    final long[] result = new long[count];
    for (int i = 0; i < count; i++) {
      final long bits = switch (random.nextInt(4)) {
        case 0 -> 0L;
        case 1 -> -1L;
        default -> random.nextLong();
      };
      result[i] = bits & HeapBits.maskFor(width);
    }
    return result;
  }

  /** Bit {@code b} of value {@code i} is bit {@code i * width + b} of the column. */
  private static byte[] model(final long[] residuals, final int width, final int offset, final int slack) {
    final int bytes = (residuals.length * width + 7) / 8;
    final byte[] result = new byte[offset + bytes + slack];
    Arrays.fill(result, DIRT);
    Arrays.fill(result, offset, offset + bytes, (byte) 0);
    for (int i = 0; i < residuals.length; i++) {
      for (int b = 0; b < width; b++) {
        if ((residuals[i] >>> b & 1) != 0) {
          final int bit = i * width + b;
          result[offset + bit / 8] |= (byte) (1 << bit % 8);
        }
      }
    }
    return result;
  }
}
