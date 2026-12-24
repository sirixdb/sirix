/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page.pax;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import java.lang.foreign.MemorySegment;
import java.util.Arrays;
import java.util.Random;
import java.util.stream.IntStream;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * The shared packer of {@link BitUnpackSimd} against an image written bit by bit, and the scalar
 * readers against the packed values, for every width.
 */
final class BitUnpackSimdPackTest {

  /** Counts around byte and word boundaries of the lane. */
  private static final int[] COUNTS = {0, 1, 2, 7, 8, 9, 63, 64, 65, 200};

  private static IntStream everyWidth() {
    return IntStream.rangeClosed(0, 64);
  }

  private static long mask(final int width) {
    return width == 64
        ? -1L
        : (1L << width) - 1;
  }

  /** The specified image: value i starts at bit i * width, least significant bit first. */
  private static byte[] bitByBit(final long[] residuals, final int width) {
    final byte[] image = new byte[(residuals.length * width + 7) / 8];
    for (int i = 0; i < residuals.length; i++) {
      for (int bit = 0; bit < width; bit++) {
        if ((residuals[i] >>> bit & 1) != 0) {
          final int position = i * width + bit;
          image[position / 8] |= (byte) (1 << position % 8);
        }
      }
    }
    return image;
  }

  private static long[] residuals(final int width, final int count) {
    final Random random = new Random(31L * width + count);
    final long[] residuals = new long[count];
    for (int i = 0; i < count; i++) {
      residuals[i] = switch (i % 4) {
        case 0 -> mask(width);
        case 1 -> 0;
        default -> random.nextLong() & mask(width);
      };
    }
    return residuals;
  }

  @ParameterizedTest
  @MethodSource("everyWidth")
  void packedLaneHasTheSpecifiedBytesAndTouchesNoOthers(final int width) {
    for (final int count : COUNTS) {
      for (final long base : new long[] {0, -5, Long.MAX_VALUE}) {
        final long[] residuals = residuals(width, count);
        final long[] values = new long[count + 5];
        Arrays.fill(values, 0x5555_5555_5555_5555L);
        for (int i = 0; i < count; i++) {
          values[3 + i] = residuals[i] + base;
        }
        final byte[] lane = bitByBit(residuals, width);
        final byte[] expected = new byte[lane.length + 14];
        Arrays.fill(expected, (byte) 0xA7);
        System.arraycopy(lane, 0, expected, 5, lane.length);

        // The target holds leftovers of an earlier page: the whole lane must be assigned.
        final byte[] target = new byte[expected.length];
        Arrays.fill(target, (byte) 0xA7);
        BitUnpackSimd.pack(target, 5, values, 3, count, base, width);

        assertArrayEquals(expected, target, "width " + width + ", count " + count + ", base " + base);
      }
    }
  }

  @ParameterizedTest
  @MethodSource("everyWidth")
  void laneAtTheEndOfTheTargetFits(final int width) {
    final long[] residuals = residuals(width, 9);
    final byte[] lane = bitByBit(residuals, width);
    final byte[] target = new byte[lane.length];
    BitUnpackSimd.pack(target, 0, residuals, 0, 9, 0, width);
    assertArrayEquals(lane, target);
  }

  @ParameterizedTest
  @MethodSource("everyWidth")
  void scalarReadersReturnEveryPackedValue(final int width) {
    for (final int count : COUNTS) {
      final long[] residuals = residuals(width, count);
      final byte[] lane = bitByBit(residuals, width);
      final MemorySegment exact = MemorySegment.ofArray(lane);
      final MemorySegment padded = MemorySegment.ofArray(Arrays.copyOf(lane, lane.length + Long.BYTES));
      for (int i = 0; i < count; i++) {
        assertEquals(residuals[i], BitUnpackSimd.decodeAt(exact, 0, width, mask(width), i),
            "width " + width + ", value " + i);
        if (width <= BitUnpackSimd.MAX_BIT_WIDTH) {
          assertEquals(residuals[i], BitUnpackSimd.decodeOneLoad(padded, 0, width, mask(width), i),
              "width " + width + ", value " + i);
        }
      }
    }
  }

  @ParameterizedTest
  @MethodSource("everyWidth")
  void bitsBeyondTheWidthDoNotReachTheNeighbours(final int width) {
    assertEquals(mask(width), BitUnpackSimd.maskFor(width));
    final long[] wide = {-1L, 0L, -1L, 0L, 0L};
    final long[] cut = {mask(width), 0L, mask(width), 0L, 0L};
    final byte[] target = new byte[bitByBit(cut, width).length];
    BitUnpackSimd.pack(target, 0, wide, 0, wide.length, 0, width);
    assertArrayEquals(bitByBit(cut, width), target);
  }

  @Test
  void widthsOutsideZeroToSixtyFourAreRefused() {
    for (final int width : new int[] {-1, 65}) {
      assertThrows(IllegalArgumentException.class,
          () -> BitUnpackSimd.pack(new byte[64], 0, new long[1], 0, 1, 0, width));
    }
  }
}
