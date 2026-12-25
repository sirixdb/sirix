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
import java.util.stream.IntStream;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * Every unpacker agrees with codes read bit by bit for every width and count, also where the run
 * ends with the array, and leaves the cells around its output alone.
 */
@Verifies("FMT-240")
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

  /** The codes read bit by bit, so that no unpacker is its own reference. */
  private static long[] codes(final byte[] src, final int pos, final int count, final int width) {
    final long[] codes = new long[count];
    long bit = 8L * pos;
    for (int i = 0; i < count; i++) {
      for (int b = 0; b < width; b++, bit++) {
        codes[i] |= (long) (src[(int) (bit >>> 3)] >>> (bit & 7) & 1) << b;
      }
    }
    return codes;
  }

  private static byte[] randomRun(final Random random, final int pos, final int count, final int width,
      final int padding) {
    final byte[] src = new byte[pos + (count * width + 7) / 8 + padding];
    random.nextBytes(src);
    return src;
  }

  @Test
  void plainCodesOfEveryWidth() {
    final Random random = new Random(64);
    // A writer emits no width of 57 to 63 bits, the unpacker makes no exception for them.
    for (final int width : IntStream.rangeClosed(0, Long.SIZE).toArray()) {
      for (final int count : COUNTS) {
        for (final int padding : PADDING) {
          final byte[] src = randomRun(random, 5, count, width, padding);
          final long base = random.nextLong();
          final long[] expected = Arrays.stream(codes(src, 5, count, width)).map(code -> base + code).toArray();
          check(src, 5, count, width, expected, (bytes, pos, n, heap, slab) -> {
            final int end = ProjectionIndexRowGroupCodec.unpackInto(bytes, pos, n, width, base, heap, 1);
            assertEquals(end, ProjectionIndexRowGroupCodec.unpackInto(bytes, pos, n, width, base, slab, Long.BYTES));
            return end;
          }, "width " + width + ", count " + count + ", padding " + padding);
        }
      }
    }
  }

  /** What a native image does; the JVM takes the other loop for the wider codes. */
  @Test
  void codesOfEveryWidthWithALoadEach() {
    final Random random = new Random(56);
    for (final int width : IntStream.rangeClosed(1, 56).toArray()) {
      for (final int count : COUNTS) {
        for (final int padding : PADDING) {
          final byte[] src = randomRun(random, 5, count, width, padding);
          final long base = random.nextLong();
          final long[] expected = Arrays.stream(codes(src, 5, count, width)).map(code -> base + code).toArray();
          check(src, 5, count, width, expected, (bytes, pos, n, heap, slab) -> {
            final int end = ProjectionIndexRowGroupCodec.unpackInto(bytes, pos, n, width, base, heap, 1, 57);
            assertEquals(end,
                ProjectionIndexRowGroupCodec.unpackInto(bytes, pos, n, width, base, slab, Long.BYTES, 57));
            return end;
          }, "width " + width + ", count " + count + ", padding " + padding);
        }
      }
    }
  }

  @Test
  void aCutRunIsRefusedBeforeTheFirstCell() {
    final MemorySegment slab = MemorySegment.ofArray(new long[100]);
    for (final int width : new int[] {1, 5, 28, 29, 40, 56}) {
      final int bytes = (100 * width + 7) / 8;
      final byte[] cut = new byte[3 + bytes - 1];
      Arrays.fill(cut, (byte) 1);
      final long[] heap = new long[100];
      assertThrows(IndexOutOfBoundsException.class,
          () -> ProjectionIndexRowGroupCodec.unpackInto(cut, 3, 100, width, 0, heap, 0), "width " + width);
      assertThrows(IndexOutOfBoundsException.class,
          () -> ProjectionIndexRowGroupCodec.unpackInto(cut, 3, 100, width, 0, slab, 0L), "width " + width);
      assertArrayEquals(new long[100], heap, "width " + width);
      assertArrayEquals(new long[100], slab.toArray(ValueLayout.JAVA_LONG), "width " + width);
    }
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
  void sumOfEveryWidth() {
    final Random random = new Random(56);
    for (int width = 0; width <= Long.SIZE; width++) {
      for (final int count : COUNTS) {
        for (final int padding : PADDING) {
          final byte[] src = randomRun(random, 5, count, width, padding);
          final long expected = Arrays.stream(codes(src, 5, count, width)).sum();
          final String what = "width " + width + ", count " + count + ", padding " + padding;
          assertEquals(expected, ProjectionIndexRowGroupCodec.sumPacked(src, 5, count, width), what);
          assertEquals(expected, ProjectionIndexRowGroupCodec.sumPacked(src, 5, count, width, 57), what);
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
    assertEquals(0, ProjectionIndexRowGroupCodec.unpackInto(none, 0, 0, 5, 1, out, 0));
    assertEquals(0, ProjectionIndexRowGroupCodec.unpackInto(none, 0, 0, 40, 1, out, 0));
    assertEquals(0, ProjectionIndexRowGroupCodec.unpackScaledInto(none, 0, 0, 5, 1, 1, out, 0));
    assertEquals(0, ProjectionIndexRowGroupCodec.unpackMappedInto(none, 0, 0, 5, new long[32], out, 0));
    assertEquals(0, ProjectionIndexRowGroupCodec.sumPacked(none, 0, 0, 5));
    assertEquals(0, ProjectionIndexRowGroupCodec.sumMapped(none, 0, 0, 5, new long[32]));
    assertArrayEquals(new long[] {UNTOUCHED}, out);
  }
}
