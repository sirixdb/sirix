package io.sirix.page.pax;

import net.jqwik.api.ForAll;
import net.jqwik.api.Property;
import net.jqwik.api.constraints.IntRange;
import org.junit.jupiter.api.Test;

import java.lang.foreign.MemorySegment;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.Random;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

/** The packed layout FMT-237 names {@code lane(w, n)}, written and read on heap arrays. */
final class BitPackHeapTest {
  private static final byte FILL = (byte) 0xA5;

  @Property(tries = 2000)
  void packedValuesReadBackThroughEveryReader(@ForAll @IntRange(max = 64) final int width,
      @ForAll @IntRange(max = 200) final int count, @ForAll @IntRange(max = 9) final int offset,
      @ForAll @IntRange(max = 3) final int from, @ForAll final long seed) {
    final long[] values = values(new Random(seed), from + count + 2);
    final int bytes = NumberRegion.packedBytes(count, width);
    final byte[] packed = new byte[offset + bytes + 9];
    Arrays.fill(packed, FILL);
    BitUnpackSimd.pack(values, from, count, width, packed, offset);
    final byte[] expected = new byte[packed.length];
    Arrays.fill(expected, FILL);
    Arrays.fill(expected, offset, offset + bytes, (byte) 0);
    for (int i = 0; i < count; i++) {
      for (int bit = 0; bit < width; bit++) {
        if ((values[from + i] >>> bit & 1) != 0) {
          final int at = i * width + bit;
          expected[offset + at / 8] |= (byte) (1 << at % 8);
        }
      }
    }
    assertArrayEquals(expected, packed, "bits in place, unused bits zero, neighbours untouched");

    // Once with bytes behind the run and once with the run ending the array.
    for (final byte[] source : new byte[][] {packed, Arrays.copyOf(packed, offset + bytes)}) {
      final long[] actual = new long[from + count + 2];
      Arrays.fill(actual, -7);
      BitUnpackSimd.unpack(source, offset, width, actual, from, count);
      final MemorySegment segment = PaxTestSegments.of(source);
      final long mask = BitUnpackSimd.maskFor(width);
      for (int i = 0; i < actual.length; i++) {
        final boolean inside = i >= from && i < from + count;
        assertEquals(inside
            ? values[i] & mask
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
    final int end = offset + NumberRegion.packedBytes(count, width);
    final byte[] packed = new byte[end + 9];
    Arrays.fill(packed, FILL);
    BitUnpackSimd.pack(values, 0, count, width, packed, offset);
    final byte[] expected = new byte[from + count + 2];
    Arrays.fill(expected, FILL);
    for (int i = 0; i < count; i++) {
      expected[from + i] = (byte) (values[i] & BitUnpackSimd.maskFor(width));
    }
    // Once with bytes behind the run and once with the run ending the array.
    for (final byte[] source : new byte[][] {packed, Arrays.copyOf(packed, end)}) {
      final byte[] actual = new byte[expected.length];
      Arrays.fill(actual, FILL);
      BitUnpackSimd.unpackBytes(source, offset, width, actual, from, count);
      assertArrayEquals(expected, actual);
    }
  }

  @Test
  void rangesAndWidthsOfBytesAreChecked() {
    final byte[] bytes = new byte[4];
    final byte[] values = new byte[4];
    for (final int width : new int[] {-1, 9}) {
      assertThrows(IllegalArgumentException.class, () -> BitUnpackSimd.unpackBytes(bytes, 0, width, values, 0, 1));
    }
    assertThrows(IndexOutOfBoundsException.class, () -> BitUnpackSimd.unpackBytes(bytes, 1, 8, values, 0, 4));
    assertThrows(IndexOutOfBoundsException.class, () -> BitUnpackSimd.unpackBytes(bytes, 4, 1, values, 0, 1));
    assertThrows(IndexOutOfBoundsException.class, () -> BitUnpackSimd.unpackBytes(bytes, 0, 1, values, 1, 4));
    assertThrows(IndexOutOfBoundsException.class, () -> BitUnpackSimd.unpackBytes(bytes, 0, 1, values, -1, 1));
    BitUnpackSimd.unpackBytes(bytes, 0, 8, values, 0, 4);
    BitUnpackSimd.unpackBytes(bytes, 4, 0, values, 4, 0);
  }

  @Test
  void layoutIsFrozen() {
    final byte[] three = new byte[2];
    BitUnpackSimd.pack(new long[] {1, 2, 7, 4}, 0, 4, 3, three, 0);
    assertArrayEquals(HexFormat.of().parseHex("d109"), three);
    final byte[] wide = new byte[16];
    BitUnpackSimd.pack(new long[] {Long.MIN_VALUE, -2}, 0, 2, 64, wide, 0);
    assertArrayEquals(HexFormat.of().parseHex("0000000000000080feffffffffffffff"), wide);
    final byte[] odd = new byte[16];
    BitUnpackSimd.pack(new long[] {-1, 0}, 0, 2, 63, odd, 0);
    assertArrayEquals(HexFormat.of().parseHex("ffffffffffffff7f0000000000000000"), odd);
  }

  @Test
  void rangesAndWidthsAreChecked() {
    final long[] values = new long[4];
    final byte[] bytes = new byte[4];
    for (final int width : new int[] {-1, 65}) {
      assertThrows(IllegalArgumentException.class, () -> BitUnpackSimd.pack(values, 0, 1, width, bytes, 0));
      assertThrows(IllegalArgumentException.class, () -> BitUnpackSimd.unpack(bytes, 0, width, values, 0, 1));
    }
    assertThrows(IndexOutOfBoundsException.class, () -> BitUnpackSimd.pack(values, 1, 4, 1, bytes, 0));
    assertThrows(IndexOutOfBoundsException.class, () -> BitUnpackSimd.pack(values, 0, 4, 8, bytes, 1));
    assertThrows(IndexOutOfBoundsException.class, () -> BitUnpackSimd.pack(values, 0, 3, 11, bytes, 0));
    assertThrows(IndexOutOfBoundsException.class, () -> BitUnpackSimd.unpack(bytes, 1, 8, values, 0, 4));
    assertThrows(IndexOutOfBoundsException.class, () -> BitUnpackSimd.unpack(bytes, 0, 1, values, -1, 1));
    BitUnpackSimd.pack(values, 0, 4, 8, bytes, 0);
    BitUnpackSimd.unpack(bytes, 4, 0, values, 4, 0);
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
