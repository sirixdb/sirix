/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.index.projection;

import io.sirix.spec.Verifies;
import org.junit.jupiter.api.Test;

import java.lang.foreign.Arena;
import java.lang.foreign.MemorySegment;
import java.lang.foreign.ValueLayout;
import java.util.Arrays;
import java.util.Random;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * The unpackers that take several narrow codes from one load agree with
 * {@link ProjectionIndexRowGroupCodec#unpackInto(byte[], int, int, int, long, long[], int)} for
 * every width and count, also where the run ends with the array, and leave the cells around their
 * output alone.
 */
@Verifies("FMT-231")
final class NarrowCodeUnpackTest {

  private static final long UNTOUCHED = 0x5A5A5A5A5A5A5A5AL;
  /** Every remainder of eight, both sides of a block, and runs shorter than one load. */
  private static final int[] COUNTS = {1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 15, 16, 17, 23, 31, 64, 100, 1_019, 1_023, 1_024};
  private static final int[] PADDING = {0, 1, 7, 8, 40};

  private interface Unpacker {
    int unpack(byte[] src, int pos, int count, long[] heap, MemorySegment slab);
  }

  /** {@code expected[i]} is what code {@code codes[i]} has to become. */
  private static void check(final byte[] src, final int pos, final int count, final int width, final long[] expected,
      final Unpacker unpacker, final String what) {
    final long[] heap = new long[count + 2];
    Arrays.fill(heap, UNTOUCHED);
    try (Arena arena = Arena.ofConfined()) {
      final MemorySegment slab = arena.allocate(8L * (count + 2), 8);
      slab.fill((byte) 0x5A);
      assertEquals(pos + (count * width + 7) / 8, unpacker.unpack(src, pos, count, heap, slab), what);
      final long[] framed = new long[count + 2];
      framed[0] = UNTOUCHED;
      framed[count + 1] = UNTOUCHED;
      System.arraycopy(expected, 0, framed, 1, count);
      assertArrayEquals(framed, heap, what);
      assertArrayEquals(framed, slab.toArray(ValueLayout.JAVA_LONG), what + ", segment");
    }
  }

  private static long[] codes(final byte[] src, final int pos, final int count, final int width) {
    final long[] codes = new long[count];
    ProjectionIndexRowGroupCodec.unpackInto(src, pos, count, width, 0L, codes, 0);
    return codes;
  }

  private static byte[] randomRun(final Random random, final int pos, final int count, final int width,
      final int padding) {
    final byte[] src = new byte[pos + (count * width + 7) / 8 + padding];
    random.nextBytes(src);
    return src;
  }

  @Test
  void scaledCodesOfEveryWidth() {
    final Random random = new Random(28);
    for (int width = 1; width <= ProjectionIndexRowGroupCodec.MAX_PAIRED_WIDTH; width++) {
      for (final int count : COUNTS) {
        for (final int padding : PADDING) {
          final byte[] src = randomRun(random, 5, count, width, padding);
          final long base = random.nextLong();
          final long scale = random.nextLong();
          final long[] expected = Arrays.stream(codes(src, 5, count, width)).map(code -> base + scale * code).toArray();
          final int w = width;
          check(src, 5, count, width, expected, (bytes, pos, n, heap, slab) -> {
            final int end = ProjectionIndexRowGroupCodec.unpackScaledInto(bytes, pos, n, w, base, scale, heap, 1);
            assertEquals(end,
                ProjectionIndexRowGroupCodec.unpackScaledInto(bytes, pos, n, w, base, scale, slab, Long.BYTES));
            return end;
          }, "width " + width + ", count " + count + ", padding " + padding);
        }
      }
    }
  }

  @Test
  void pairedSumOfEveryWidth() {
    final Random random = new Random(56);
    for (int width = 1; width <= ProjectionIndexRowGroupCodec.MAX_PAIRED_WIDTH; width++) {
      for (final int count : COUNTS) {
        for (final int padding : PADDING) {
          final byte[] src = randomRun(random, 5, count, width, padding);
          assertEquals(Arrays.stream(codes(src, 5, count, width)).sum(),
              ProjectionIndexRowGroupCodec.sumPaired(src, 5, count, width),
              "width " + width + ", count " + count + ", padding " + padding);
        }
      }
    }
  }

  @Test
  void mappedCodesAndTheirSumOfEveryWidth() {
    final Random random = new Random(8);
    for (int width = 1; width <= ProjectionIndexRowGroupCodec.MAX_GROUPED_WIDTH; width++) {
      for (final int count : COUNTS) {
        for (final int padding : PADDING) {
          final byte[] src = randomRun(random, 3, count, width, padding);
          final long[] table = random.longs(1L << width).toArray();
          final long[] expected = Arrays.stream(codes(src, 3, count, width)).map(code -> table[(int) code]).toArray();
          final int w = width;
          final String what = "width " + width + ", count " + count + ", padding " + padding;
          check(src, 3, count, width, expected, (bytes, pos, n, heap, slab) -> {
            final int end = ProjectionIndexRowGroupCodec.unpackMappedInto(bytes, pos, n, w, table, heap, 1);
            assertEquals(end, ProjectionIndexRowGroupCodec.unpackMappedInto(bytes, pos, n, w, table, slab, Long.BYTES));
            return end;
          }, what);
          assertEquals(Arrays.stream(expected).sum(),
              ProjectionIndexRowGroupCodec.sumMapped(src, 3, count, width, table), what);
        }
      }
    }
  }

  @Test
  void anEmptyRunReadsNothing() {
    final byte[] none = new byte[0];
    final long[] out = {UNTOUCHED};
    assertEquals(0, ProjectionIndexRowGroupCodec.unpackScaledInto(none, 0, 0, 5, 1, 1, out, 0));
    assertEquals(0, ProjectionIndexRowGroupCodec.unpackMappedInto(none, 0, 0, 5, new long[32], out, 0));
    assertEquals(0, ProjectionIndexRowGroupCodec.sumPaired(none, 0, 0, 5));
    assertEquals(0, ProjectionIndexRowGroupCodec.sumMapped(none, 0, 0, 5, new long[32]));
    assertArrayEquals(new long[] {UNTOUCHED}, out);
  }
}
