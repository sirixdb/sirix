/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page.pax;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import io.sirix.spec.Verifies;
import java.lang.foreign.Arena;
import java.lang.foreign.MemorySegment;
import java.lang.foreign.ValueLayout;
import java.util.Arrays;
import java.util.SplittableRandom;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import java.util.stream.IntStream;

/** The packed column of FMT-233: writer and scalar readers against a bit-by-bit model. */
@Verifies("FMT-233")
final class BitPackingTest {
  private static final int[] COUNTS = {0, 1, 2, 7, 8, 9, 63, 64, 65, 512};
  private static final byte DIRT = (byte) 0xa5;

  static IntStream widths() {
    return IntStream.rangeClosed(0, 64);
  }

  @ParameterizedTest
  @MethodSource("widths")
  void packsAndReadsEveryWidth(final int width) {
    final SplittableRandom random = new SplittableRandom(width);
    for (final int count : COUNTS) {
      for (int offset = 0; offset < 3; offset++) {
        final long base = random.nextLong();
        final int from = random.nextInt(3);
        final long[] residuals = residuals(random, width, count);
        final long[] values = new long[from + count + 1];
        for (int i = 0; i < count; i++) {
          values[from + i] = base + residuals[i];
        }
        final byte[] expected = model(residuals, width, offset, 9);
        final byte[] actual = new byte[expected.length];
        Arrays.fill(actual, DIRT);

        final int end = BitUnpackSimd.pack(actual, offset, values, from, count, base, width);

        assertEquals(offset + BitUnpackSimd.packedBytes(count, width), end);
        assertArrayEquals(expected, actual, "width " + width + " count " + count);
        // Once with bytes behind the column and once with the column at the very end.
        assertReads(residuals, actual, offset, width);
        assertReads(residuals, Arrays.copyOf(actual, end), offset, width);
      }
    }
  }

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

  @Test
  void keepsOnlyTheBitsOfTheWidth() {
    final byte[] target = new byte[2];
    BitUnpackSimd.pack(target, 0, new long[] {-1, 0, -1}, 0, 3, 0, 5);
    assertArrayEquals(new byte[] {0x1f, 0x7c}, target);
  }

  @Test
  void refusesAWidthOutsideTheWord() {
    assertThrows(IllegalArgumentException.class, () -> BitUnpackSimd.pack(new byte[16], 0, new long[1], 0, 1, 0, -1));
    assertThrows(IllegalArgumentException.class, () -> BitUnpackSimd.pack(new byte[16], 0, new long[1], 0, 1, 0, 65));
  }

  private static void assertReads(final long[] residuals, final byte[] column, final int offset, final int width) {
    final long mask = BitUnpackSimd.maskFor(width);
    try (final Arena arena = Arena.ofConfined()) {
      final MemorySegment segment = arena.allocate(Math.max(1, column.length)).asSlice(0, column.length);
      MemorySegment.copy(column, 0, segment, ValueLayout.JAVA_BYTE, 0, column.length);
      for (int i = 0; i < residuals.length; i++) {
        assertEquals(residuals[i], BitUnpackSimd.decodeAt(column, offset, width, mask, i), "array " + i);
        assertEquals(residuals[i], BitUnpackSimd.decodeAt(segment, offset, width, mask, i), "segment " + i);
      }
    }
  }

  private static long[] residuals(final SplittableRandom random, final int width, final int count) {
    final long[] result = new long[count];
    for (int i = 0; i < count; i++) {
      final long bits = switch (random.nextInt(4)) {
        case 0 -> 0L;
        case 1 -> -1L;
        default -> random.nextLong();
      };
      result[i] = bits & BitUnpackSimd.maskFor(width);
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
