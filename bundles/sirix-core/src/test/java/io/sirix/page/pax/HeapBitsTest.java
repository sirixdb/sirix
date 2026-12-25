package io.sirix.page.pax;

import it.unimi.dsi.fastutil.longs.LongArrayList;
import it.unimi.dsi.fastutil.longs.LongArrays;
import net.jqwik.api.Arbitraries;
import net.jqwik.api.Arbitrary;
import net.jqwik.api.ForAll;
import net.jqwik.api.Property;
import net.jqwik.api.Provide;
import net.jqwik.api.constraints.IntRange;
import org.junit.jupiter.api.Test;

import java.lang.foreign.Arena;
import java.lang.foreign.MemorySegment;
import java.lang.foreign.ValueLayout;
import java.math.BigInteger;
import java.util.Arrays;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * Packing and point decoding on heap arrays, against the bits written out by hand and BigInteger.
 */
final class HeapBitsTest {
  /** A value and the width it is packed in. */
  private record Field(int width, long value) {
    private long expected() {
      return width == 64
          ? value
          : value & ((1L << width) - 1);
    }
  }

  @Test
  void bitsRunFromTheLeastSignificantBitOfTheFirstByte() {
    final byte[] packed = new byte[3];
    new HeapBits.Appender(packed, 0).append(0b101, 3).append(0b1_0000_0011, 9).append(0xABC, 12).finish();
    assertArrayEquals(new byte[] {0b0001_1101, (byte) 0b1100_1000, (byte) 0xAB}, packed);
    assertEquals(0b101, HeapBits.decodeAt(packed, 0, 3));
    assertEquals(0b1_0000_0011, HeapBits.decodeAt(packed, 3, 9));
    assertEquals(0xABC, HeapBits.decodeAt(packed, 12, 12));
  }

  @Test
  void everyWidthReadsBackAtEveryBitOfAByteAndUpToTheLastBit() {
    final long[] samples = {0, 1, -1, Long.MIN_VALUE, Long.MAX_VALUE, 0x0123_4567_89AB_CDEFL, 0xAAAA_AAAA_AAAA_AAAAL};
    for (int width = 0; width <= 64; width++) {
      for (int shift = 0; shift < 8; shift++) {
        for (int slack = 0; slack <= 9; slack++) {
          for (final long sample : samples) {
            final Field field = new Field(width, sample);
            final byte[] packed = new byte[(shift + width + 7) / 8 + slack];
            new HeapBits.Appender(packed, 0).append(0, shift).append(sample, width).finish();
            assertEquals(field.expected(), HeapBits.decodeAt(packed, shift, width));
            assertEquals(BigInteger.valueOf(field.expected()).and(mask(64)).shiftLeft(shift), number(packed),
                "All other bits are zero");
          }
        }
      }
    }
  }

  @Property(tries = 500)
  void fieldsOfMixedWidthsAreIndependent(@ForAll("fields") final List<Field> fields,
      @ForAll @IntRange(max = 100) final int start) {
    long bits = start;
    for (final Field field : fields) {
      bits += field.width();
    }
    final byte[] packed = new byte[(int) ((bits + 7) / 8)];
    BigInteger model = BigInteger.ZERO;
    long at = start;
    final HeapBits.Appender appender = new HeapBits.Appender(packed, 0);
    for (int bit = 0; bit < start; bit++) {
      appender.append(0, 1);
    }
    for (final Field field : fields) {
      appender.append(field.value(), field.width());
      model = model.or(BigInteger.valueOf(field.expected()).and(mask(64)).shiftLeft((int) at));
      at += field.width();
    }
    appender.finish();
    assertEquals(model, number(packed));
    at = start;
    for (final Field field : fields) {
      assertEquals(field.expected(), HeapBits.decodeAt(packed, at, field.width()));
      at += field.width();
    }
  }

  @Property(tries = 200)
  void heapAndSegmentDecodersReadTheSameColumn(@ForAll @IntRange(min = 1, max = 64) final int width,
      @ForAll final long[] values) {
    final byte[] packed = new byte[(values.length * width + 7) / 8];
    final HeapBits.Appender appender = new HeapBits.Appender(packed, 0);
    for (final long value : values) {
      appender.append(value, width);
    }
    appender.finish();
    try (Arena arena = Arena.ofConfined()) {
      final MemorySegment segment = arena.allocate(Math.max(1, packed.length));
      MemorySegment.copy(packed, 0, segment, ValueLayout.JAVA_BYTE, 0, packed.length);
      for (int index = 0; index < values.length; index++) {
        assertEquals(BitUnpackSimd.decodeAt(segment, 0, width, BitUnpackSimd.maskFor(width), index),
            HeapBits.decodeAt(packed, (long) index * width, width));
      }
    }
  }

  @Test
  void valuesOutsideTheArrayAreRefused() {
    final byte[] packed = new byte[16];
    assertThrows(IndexOutOfBoundsException.class, () -> HeapBits.decodeAt(packed, 65, 64));
    assertThrows(IndexOutOfBoundsException.class, () -> HeapBits.decodeAt(packed, 128, 1));
    assertThrows(IndexOutOfBoundsException.class, () -> HeapBits.decodeAt(packed, -1, 1));
    // Offsets whose byte number needs more than 32 bits: an array index of 32 bits would wrap to 0.
    for (final long wrapping : new long[] {1L << 35, 1L << 36, Long.MAX_VALUE - 63, Long.MIN_VALUE}) {
      assertThrows(IndexOutOfBoundsException.class, () -> HeapBits.decodeAt(packed, wrapping, 8));
    }
    assertArrayEquals(new byte[16], packed);
    assertEquals(0, HeapBits.decodeAt(packed, 128, 0));
    assertEquals(0, HeapBits.decodeAt(packed, 64, 64));
  }

  @Test
  void anAppenderStartsAtItsByteAndRefusesWhatDoesNotFit() {
    final byte[] packed = new byte[12];
    Arrays.fill(packed, 0, 3, (byte) 0x7F);
    new HeapBits.Appender(packed, 3).append(-1, 64).append(0b11, 2).finish();
    assertArrayEquals(new byte[] {0x7F, 0x7F, 0x7F, -1, -1, -1, -1, -1, -1, -1, -1, 0b11}, packed);

    assertThrows(IllegalArgumentException.class, () -> new HeapBits.Appender(packed, 0).append(1, 65));
    assertThrows(IllegalArgumentException.class, () -> new HeapBits.Appender(packed, 0).append(1, -1));
    assertThrows(IndexOutOfBoundsException.class, () -> new HeapBits.Appender(packed, 13));
    assertThrows(IndexOutOfBoundsException.class, () -> new HeapBits.Appender(packed, -1));
    assertThrows(IndexOutOfBoundsException.class, () -> new HeapBits.Appender(packed, 5).append(1, 64));
    assertThrows(IndexOutOfBoundsException.class, () -> new HeapBits.Appender(packed, 12).append(1, 1).finish());
  }

  @Property(tries = 1000)
  void countsTheValuesUpToABoundLikeALinearSearch(@ForAll @IntRange(max = 64) final int width,
      @ForAll final long[] content, @ForAll @IntRange(max = 20) final int start,
      @ForAll @IntRange(max = 12) final int slack, @ForAll final long anyBound) {
    final long[] values = new long[content.length];
    for (int index = 0; index < values.length; index++) {
      values[index] = content[index] & BitUnpackSimd.maskFor(width);
    }
    LongArrays.quickSort(values, Long::compareUnsigned);
    final byte[] packed = new byte[(start + values.length * width + 7) / 8 + slack];
    final HeapBits.Appender appender = new HeapBits.Appender(packed, 0).append(-1, start);
    for (final long value : values) {
      appender.append(value, width);
    }
    appender.finish();
    final LongArrayList bounds =
        new LongArrayList(new long[] {0, -1, anyBound, anyBound & BitUnpackSimd.maskFor(width)});
    for (final long value : values) {
      bounds.add(value);
      bounds.add(value - 1);
    }
    for (final long bound : bounds) {
      int expected = 0;
      while (expected < values.length && Long.compareUnsigned(values[expected], bound) <= 0) {
        expected++;
      }
      assertEquals(expected, HeapBits.countThrough(packed, start, width, values.length, bound));
    }
  }

  /**
   * The answer depends neither on where a column starts nor on how much of the array lies behind it.
   */
  @Test
  void aSearchFindsTheSameCountWhereverTheColumnLies() {
    for (int width = 0; width <= 64; width++) {
      final long largest = width == 64
          ? -1L
          : (1L << width) - 1;
      final long[] values = {0, largest >>> 1, largest, largest, largest};
      for (int start = 0; start < 8; start++) {
        for (int behind = 0; behind <= 9; behind++) {
          final byte[] packed = new byte[(start + values.length * width + 7) / 8 + behind];
          final HeapBits.Appender appender = new HeapBits.Appender(packed, 0).append(0, start);
          for (final long value : values) {
            appender.append(value, width);
          }
          appender.finish();
          for (final long bound : new long[] {0, largest >>> 1, largest - 1, largest}) {
            int expected = 0;
            for (final long value : values) {
              if (Long.compareUnsigned(value, bound) <= 0) {
                expected++;
              }
            }
            assertEquals(expected, HeapBits.countThrough(packed, start, width, values.length, bound));
          }
        }
      }
    }
  }

  @Test
  void columnsOutsideTheArrayAreNotSearched() {
    final byte[] packed = new byte[16];
    assertEquals(16, HeapBits.countThrough(packed, 0, 8, 16, 0));
    assertEquals(0, HeapBits.countThrough(packed, 128, 8, 0, 0));
    assertEquals(9, HeapBits.countThrough(packed, 128, 0, 9, 0));
    assertThrows(IndexOutOfBoundsException.class, () -> HeapBits.countThrough(packed, 1, 8, 16, 0));
    assertThrows(IndexOutOfBoundsException.class, () -> HeapBits.countThrough(packed, 0, 8, 17, 0));
    // The values that decide this search lie in the array, but not all values of the column do.
    Arrays.fill(packed, 2, 16, (byte) 1);
    assertThrows(IndexOutOfBoundsException.class, () -> HeapBits.countThrough(packed, 0, 8, 17, 0));
    assertThrows(IndexOutOfBoundsException.class, () -> HeapBits.countThrough(packed, -1, 8, 1, 0));
    assertThrows(IllegalArgumentException.class, () -> HeapBits.countThrough(packed, 0, 65, 1, 0));
    assertThrows(IllegalArgumentException.class, () -> HeapBits.countThrough(packed, 0, -1, 1, 0));
    assertThrows(IllegalArgumentException.class, () -> HeapBits.countThrough(packed, 0, 8, -1, 0));
  }

  @Provide
  Arbitrary<List<Field>> fields() {
    return Arbitraries.integers()
                      .between(0, 64)
                      .flatMap(width -> Arbitraries.longs().map(value -> new Field(width, value)))
                      .list()
                      .ofMaxSize(80);
  }

  private static BigInteger mask(final int bits) {
    return BigInteger.ONE.shiftLeft(bits).subtract(BigInteger.ONE);
  }

  /** The array as one little-endian unsigned number. */
  private static BigInteger number(final byte[] packed) {
    final byte[] reversed = new byte[packed.length + 1];
    for (int index = 0; index < packed.length; index++) {
      reversed[packed.length - index] = packed[index];
    }
    return new BigInteger(reversed);
  }
}
