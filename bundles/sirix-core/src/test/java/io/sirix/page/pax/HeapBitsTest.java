package io.sirix.page.pax;

import net.jqwik.api.ForAll;
import net.jqwik.api.Property;
import net.jqwik.api.constraints.IntRange;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import java.lang.foreign.MemorySegment;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.Random;
import java.util.stream.IntStream;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * The one packed layout of the format, FMT-237 names it {@code lane(w, n)}, written and read on
 * heap arrays: every function against an image that is put together bit by bit.
 */
final class HeapBitsTest {
  private static final byte FILL = (byte) 0xA5;
  /** Counts around the boundaries of bytes and words. */
  private static final int[] COUNTS = {0, 1, 2, 3, 7, 8, 9, 63, 64, 65, 200};

  private static IntStream everyWidth() {
    return IntStream.rangeClosed(0, 64);
  }

  @ParameterizedTest
  @MethodSource("everyWidth")
  void aRunHasTheSpecifiedBytesAndTouchesNoOthers(final int width) {
    final Random random = new Random(width);
    for (final int count : COUNTS) {
      for (final long base : new long[] {0, -5, Long.MAX_VALUE, random.nextLong()}) {
        final long[] residuals = values(random, count);
        final long[] values = new long[count + 5];
        Arrays.fill(values, 0x5555_5555_5555_5555L);
        for (int i = 0; i < count; i++) {
          values[3 + i] = residuals[i] + base;
        }
        // Once with bytes behind the run and once with the run ending the array.
        for (final int behind : new int[] {9, 0}) {
          final byte[] expected = image(residuals, width, 5, behind);
          // The target holds leftovers, so that every byte of the run has to be assigned.
          final byte[] target = new byte[expected.length];
          Arrays.fill(target, FILL);
          final int end = HeapBits.pack(target, 5, values, 3, count, base, width);
          assertEquals(5 + HeapBits.packedBytes(count, width), end);
          assertArrayEquals(expected, target, "width " + width + ", count " + count + ", base " + base);
        }
      }
    }
  }

  @Property(tries = 2000)
  void packedValuesReadBackThroughEveryReader(@ForAll @IntRange(max = 64) final int width,
      @ForAll @IntRange(max = 200) final int count, @ForAll @IntRange(max = 9) final int offset,
      @ForAll @IntRange(max = 3) final int from, @ForAll final long seed) {
    final long[] values = values(new Random(seed), count);
    final long mask = HeapBits.maskFor(width);
    for (final int behind : new int[] {9, 0}) {
      final byte[] packed = image(values, width, offset, behind);
      final long[] actual = new long[from + count + 2];
      Arrays.fill(actual, -7);
      HeapBits.unpack(packed, offset, width, actual, from, count);
      final MemorySegment segment = PaxTestSegments.of(packed);
      for (int i = 0; i < actual.length; i++) {
        final boolean inside = i >= from && i < from + count;
        assertEquals(inside
            ? values[i - from] & mask
            : -7, actual[i]);
        if (inside) {
          assertEquals(actual[i], BitUnpackSimd.decodeAt(segment, offset, width, mask, i - from));
        }
      }
    }
  }

  @Property(tries = 2000)
  void narrowValuesUnpackToBytes(@ForAll @IntRange(max = 8) final int width,
      @ForAll @IntRange(max = 100) final int count, @ForAll @IntRange(max = 9) final int offset,
      @ForAll @IntRange(max = 3) final int from, @ForAll final long seed) {
    final long[] values = values(new Random(seed), count);
    final byte[] expected = new byte[from + count + 2];
    Arrays.fill(expected, FILL);
    for (int i = 0; i < count; i++) {
      expected[from + i] = (byte) (values[i] & HeapBits.maskFor(width));
    }
    for (final int behind : new int[] {9, 0}) {
      final byte[] actual = new byte[expected.length];
      Arrays.fill(actual, FILL);
      HeapBits.unpackBytes(image(values, width, offset, behind), offset, width, actual, from, count);
      assertArrayEquals(expected, actual);
    }
  }

  @Test
  void layoutIsFrozen() {
    final byte[] three = new byte[2];
    HeapBits.pack(three, 0, new long[] {1, 2, 7, 4}, 0, 4, 0, 3);
    assertArrayEquals(HexFormat.of().parseHex("d109"), three);
    final byte[] five = new byte[2];
    HeapBits.pack(five, 0, new long[] {-1, 0, -1}, 0, 3, 0, 5);
    assertArrayEquals(HexFormat.of().parseHex("1f7c"), five);
    final byte[] wide = new byte[16];
    HeapBits.pack(wide, 0, new long[] {Long.MIN_VALUE, -2}, 0, 2, 0, 64);
    assertArrayEquals(HexFormat.of().parseHex("0000000000000080feffffffffffffff"), wide);
    final byte[] odd = new byte[16];
    HeapBits.pack(odd, 0, new long[] {-1, 0}, 0, 2, 0, 63);
    assertArrayEquals(HexFormat.of().parseHex("ffffffffffffff7f0000000000000000"), odd);
  }

  @Test
  void masksAndSizesCoverTheWholeRange() {
    assertEquals(0, HeapBits.maskFor(0));
    assertEquals(1, HeapBits.maskFor(1));
    assertEquals(Long.MAX_VALUE, HeapBits.maskFor(63));
    assertEquals(-1, HeapBits.maskFor(64));
    assertEquals(HeapBits.maskFor(17), BitUnpackSimd.maskFor(17));
    assertEquals(0, HeapBits.packedBytes(9, 0));
    assertEquals(2, HeapBits.packedBytes(9, 1));
    // The number of bits exceeds an int.
    assertEquals(536_870_920, HeapBits.packedBytes(67_108_865, 64));
  }

  @Test
  void rangesAndWidthsAreChecked() {
    final long[] values = new long[4];
    final byte[] bytes = new byte[4];
    for (final int width : new int[] {-1, 65}) {
      assertThrows(IllegalArgumentException.class, () -> HeapBits.pack(bytes, 0, values, 0, 1, 0, width));
      assertThrows(IllegalArgumentException.class, () -> HeapBits.unpack(bytes, 0, width, values, 0, 1));
    }
    assertThrows(IndexOutOfBoundsException.class, () -> HeapBits.pack(bytes, 0, values, 1, 4, 0, 1));
    assertThrows(IndexOutOfBoundsException.class, () -> HeapBits.pack(bytes, 1, values, 0, 4, 0, 8));
    assertThrows(IndexOutOfBoundsException.class, () -> HeapBits.pack(bytes, 0, values, 0, 3, 0, 11));
    assertThrows(IndexOutOfBoundsException.class, () -> HeapBits.unpack(bytes, 1, 8, values, 0, 4));
    assertThrows(IndexOutOfBoundsException.class, () -> HeapBits.unpack(bytes, 0, 1, values, -1, 1));
    assertEquals(4, HeapBits.pack(bytes, 0, values, 0, 4, 0, 8));
    HeapBits.unpack(bytes, 4, 0, values, 4, 0);
  }

  @Test
  void rangesAndWidthsOfBytesAreChecked() {
    final byte[] bytes = new byte[4];
    final byte[] values = new byte[4];
    for (final int width : new int[] {-1, 9}) {
      assertThrows(IllegalArgumentException.class, () -> HeapBits.unpackBytes(bytes, 0, width, values, 0, 1));
    }
    assertThrows(IndexOutOfBoundsException.class, () -> HeapBits.unpackBytes(bytes, 1, 8, values, 0, 4));
    assertThrows(IndexOutOfBoundsException.class, () -> HeapBits.unpackBytes(bytes, 4, 1, values, 0, 1));
    assertThrows(IndexOutOfBoundsException.class, () -> HeapBits.unpackBytes(bytes, 0, 1, values, 1, 4));
    assertThrows(IndexOutOfBoundsException.class, () -> HeapBits.unpackBytes(bytes, 0, 1, values, -1, 1));
    HeapBits.unpackBytes(bytes, 0, 8, values, 0, 4);
    HeapBits.unpackBytes(bytes, 4, 0, values, 4, 0);
  }

  /** Bit {@code b} of value {@code i} is bit {@code i * width + b} of the run; all else is filled. */
  private static byte[] image(final long[] values, final int width, final int offset, final int behind) {
    final int bytes = (values.length * width + 7) / 8;
    final byte[] image = new byte[offset + bytes + behind];
    Arrays.fill(image, FILL);
    Arrays.fill(image, offset, offset + bytes, (byte) 0);
    for (int i = 0; i < values.length; i++) {
      for (int bit = 0; bit < width; bit++) {
        if ((values[i] >>> bit & 1) != 0) {
          final int at = i * width + bit;
          image[offset + at / 8] |= (byte) (1 << at % 8);
        }
      }
    }
    return image;
  }

  private static long[] values(final Random random, final int count) {
    final long[] values = new long[count];
    for (int i = 0; i < count; i++) {
      values[i] = switch (random.nextInt(4)) {
        case 0 -> 0;
        case 1 -> -1;
        case 2 -> 1L << random.nextInt(64);
        default -> random.nextLong();
      };
    }
    return values;
  }
}
