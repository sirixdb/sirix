/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page.row;

import io.sirix.spec.Verifies;

import net.jqwik.api.Assume;
import net.jqwik.api.ForAll;
import net.jqwik.api.Property;
import net.jqwik.api.constraints.IntRange;

import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.Test;

import java.lang.foreign.Arena;
import java.lang.foreign.MemorySegment;
import java.lang.foreign.ValueLayout;
import java.math.BigInteger;
import java.util.Arrays;
import java.util.Random;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;

/**
 * FMT-279, rules 2 to 4: a loop over a lane gives what a plain loop over bits gives, for every
 * width and stride.
 */
@Verifies("FMT-279")
final class LaneKernelsPropertyTest {

  private static final long UNTOUCHED = 0x5A5A_5A5A_5A5A_5A5AL;

  /** The definition of a lane: bit by bit. */
  private static long code(final byte[] memory, final long firstBit, final int width) {
    long code = 0;
    for (int i = 0; i < width; i++) {
      final long bit = firstBit + i;
      code |= (long) (memory[(int) (bit >>> 3)] >>> (bit & 7) & 1) << i;
    }
    return code;
  }

  private static BigInteger unsigned(final long value) {
    return new BigInteger(Long.toUnsignedString(value));
  }

  /** @param spare bytes of the memory behind the word of the last row */
  private static void check(final Random random, final int offset, final int stride, final int width, final int rows,
      final int spare) {
    // A word that is wider than 56 bits starts at a whole byte (FMT-264).
    final long firstBit = 8L * random.nextInt(20) + offset;
    final long end = firstBit + (long) Math.max(0, rows - 1) * stride;
    final byte[] bytes = new byte[(int) (end >>> 3) + Long.BYTES + spare];
    random.nextBytes(bytes);
    if (random.nextInt(4) == 0) {
      Arrays.fill(bytes, (byte) (random.nextBoolean()
          ? -1
          : 0));
    }
    final long[] expected = new long[rows];
    for (int row = 0; row < rows; row++) {
      expected[row] = code(bytes, firstBit + (long) row * stride, width);
    }
    try (final Arena arena = Arena.ofConfined()) {
      final MemorySegment memory = arena.allocate(bytes.length);
      MemorySegment.copy(bytes, 0, memory, ValueLayout.JAVA_BYTE, 0, bytes.length);
      final String what = "first bit " + firstBit + ", stride " + stride + ", width " + width + ", rows " + rows;
      final long[] codes = new long[rows + 1];
      codes[rows] = UNTOUCHED;
      LaneKernels.decode(memory, firstBit, stride, width, rows, codes);
      for (int row = 0; row < rows; row++) {
        assertEquals(expected[row], codes[row], what + ", row " + row);
      }
      assertEquals(UNTOUCHED, codes[rows], what + " wrote behind its rows");
      for (int i = 0; i < 4; i++) {
        final long one = i == 0 || rows == 0
            ? 0
            : expected[random.nextInt(rows)];
        final long other = i == 1 || rows == 0
            ? -1
            : expected[random.nextInt(rows)] + random.nextInt(3) - 1;
        final long low = Long.compareUnsigned(one, other) <= 0
            ? one
            : other;
        final long high = low == one
            ? other
            : one;
        final int words = rows + 63 >>> 6;
        final long[] bits = new long[words + 1];
        Arrays.fill(bits, UNTOUCHED);
        LaneKernels.select(memory, firstBit, stride, width, rows, low, high, bits);
        for (int row = 0; row < words << 6; row++) {
          final boolean in = row < rows && unsigned(expected[row]).compareTo(unsigned(low)) >= 0
              && unsigned(expected[row]).compareTo(unsigned(high)) <= 0;
          assertEquals(in, (bits[row >>> 6] >>> row & 1) != 0,
              what + ", row " + row + " in " + unsigned(low) + " to " + unsigned(high));
        }
        assertEquals(UNTOUCHED, bits[words], what + " wrote behind its words");
      }
    }
  }

  /**
   * Every width with every stride that can hold it, from every bit, for rows around each bound of the
   * loops.
   */
  @Test
  void everyWidthAndStride() {
    final Random random = new Random(20_261_229);
    final int[] rowCounts = {0, 1, 7, 8, 15, 16, 17, 23, 24, 63, 64, 65, 72, 129};
    int which = 0;
    for (int stride = 0; stride <= 64; stride++) {
      if (stride > 56 && stride < 64) {
        continue;
      }
      for (int width = 0; width <= stride; width++) {
        if (width > 56 && width < 64) {
          continue;
        }
        for (int offset = 0; offset < (width == 64
            ? 1
            : 8); offset++) {
          check(random, offset, stride, width, rowCounts[which++ % rowCounts.length], random.nextInt(40));
        }
      }
    }
  }

  @Property(tries = 1_000)
  void anyLane(@ForAll @IntRange(max = 64) final int stride, @ForAll @IntRange(max = 64) final int width,
      @ForAll @IntRange(max = 1_024) final int rows, @ForAll @IntRange(max = 7) final int offset,
      @ForAll @IntRange(max = 40) final int spare, @ForAll final long seed) {
    Assume.that(width <= stride && (stride <= 56 || stride == 64) && (width <= 56 || width == 64));
    check(new Random(seed), width == 64
        ? 0
        : offset, stride, width, rows, spare);
  }

  /**
   * Four codes of a stride start at any bit of a byte; a plan says for each which bytes it needs and
   * how far to shift.
   */
  @Test
  void aPlanBringsEveryCodeToTheFrontOfItsLane() {
    for (int stride = 0; stride <= 64; stride++) {
      for (int firstBit = 0; firstBit < 8; firstBit++) {
        final LaneKernels.Plan plan = LaneKernels.makePlan(firstBit, stride);
        final String what = "first bit " + firstBit + ", stride " + stride;
        for (int lane = 0; lane < 4; lane++) {
          final int bit = firstBit + lane * stride;
          assertEquals(bit % 8, plan.shifts().lane(lane), what);
          for (int i = 0; i < 8; i++) {
            assertEquals(Math.min(bit / 8 + i, 31), plan.bytes().laneSource(8 * lane + i), what);
          }
        }
        assertSame(LaneKernels.plan(firstBit, stride), LaneKernels.plan(firstBit, stride), what + " is made again");
      }
    }
  }

  /**
   * The rows of whole vectors go to the vector loop whenever 32 bytes from its last load on belong to
   * the memory.
   */
  @Test
  void theVectorLoopTakesAllThatItMay() {
    Assumptions.assumeTrue(LaneKernels.HAS_VECTORS);
    try (final Arena arena = Arena.ofConfined()) {
      for (final int stride : new int[] {0, 3, 8, 17, 56, 64}) {
        for (final int rows : new int[] {LaneKernels.FEWEST_ROWS, 23, 24, 64, 1_024}) {
          final int whole = rows / 8 * 8;
          final long enough = (5 + (whole - 4L) * stride) / 8 + 32;
          assertEquals(whole, LaneKernels.vectorRows(arena.allocate(enough), 5, stride, rows));
          assertEquals(0, LaneKernels.vectorRows(arena.allocate(enough - 1), 5, stride, rows));
        }
        assertEquals(0, LaneKernels.vectorRows(arena.allocate(4_096), 5, stride, LaneKernels.FEWEST_ROWS - 1));
      }
    }
  }
}
