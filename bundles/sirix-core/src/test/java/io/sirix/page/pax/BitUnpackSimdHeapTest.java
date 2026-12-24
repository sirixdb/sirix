package io.sirix.page.pax;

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
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * Packing and point decoding on heap arrays, against the bits written out by hand and BigInteger.
 */
final class BitUnpackSimdHeapTest {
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
    BitUnpackSimd.encodeAt(packed, 0, 3, 0b101);
    BitUnpackSimd.encodeAt(packed, 3, 9, 0b1_0000_0011);
    BitUnpackSimd.encodeAt(packed, 12, 12, 0xABC);
    assertArrayEquals(new byte[] {0b0001_1101, (byte) 0b1100_1000, (byte) 0xAB}, packed);
    assertEquals(0b101, BitUnpackSimd.decodeAt(packed, 0, 3));
    assertEquals(0b1_0000_0011, BitUnpackSimd.decodeAt(packed, 3, 9));
    assertEquals(0xABC, BitUnpackSimd.decodeAt(packed, 12, 12));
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
            BitUnpackSimd.encodeAt(packed, shift, width, sample);
            assertEquals(field.expected(), BitUnpackSimd.decodeAt(packed, shift, width));
            assertEquals(BigInteger.valueOf(field.expected()).and(mask(64)).shiftLeft(shift), number(packed),
                "Only the target bits change");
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
    for (final Field field : fields) {
      BitUnpackSimd.encodeAt(packed, at, field.width(), field.value());
      model = model.or(BigInteger.valueOf(field.expected()).and(mask(64)).shiftLeft((int) at));
      at += field.width();
    }
    assertEquals(model, number(packed));
    at = start;
    for (final Field field : fields) {
      assertEquals(field.expected(), BitUnpackSimd.decodeAt(packed, at, field.width()));
      at += field.width();
    }
  }

  @Property(tries = 200)
  void heapAndSegmentDecodersReadTheSameColumn(@ForAll @IntRange(min = 1, max = 64) final int width,
      @ForAll final long[] values) {
    final byte[] packed = new byte[(values.length * width + 7) / 8];
    for (int index = 0; index < values.length; index++) {
      BitUnpackSimd.encodeAt(packed, (long) index * width, width, values[index]);
    }
    try (Arena arena = Arena.ofConfined()) {
      final MemorySegment segment = arena.allocate(Math.max(1, packed.length));
      MemorySegment.copy(packed, 0, segment, ValueLayout.JAVA_BYTE, 0, packed.length);
      for (int index = 0; index < values.length; index++) {
        assertEquals(BitUnpackSimd.decodeAt(segment, 0, width, BitUnpackSimd.maskFor(width), index),
            BitUnpackSimd.decodeAt(packed, (long) index * width, width));
      }
    }
  }

  @Test
  void valuesOutsideTheArrayAreRefused() {
    final byte[] packed = new byte[16];
    assertThrows(IndexOutOfBoundsException.class, () -> BitUnpackSimd.decodeAt(packed, 65, 64));
    assertThrows(IndexOutOfBoundsException.class, () -> BitUnpackSimd.decodeAt(packed, 128, 1));
    assertThrows(IndexOutOfBoundsException.class, () -> BitUnpackSimd.decodeAt(packed, -1, 1));
    assertThrows(IndexOutOfBoundsException.class, () -> BitUnpackSimd.encodeAt(packed, 65, 64, 1));
    assertThrows(IndexOutOfBoundsException.class, () -> BitUnpackSimd.encodeAt(packed, -1, 1, 1));
    assertThrows(IllegalArgumentException.class, () -> BitUnpackSimd.encodeAt(packed, 0, 65, 1));
    assertThrows(IllegalArgumentException.class, () -> BitUnpackSimd.encodeAt(packed, 0, -1, 1));
    // Offsets whose byte number needs more than 32 bits: an array index of 32 bits would wrap to 0.
    for (final long wrapping : new long[] {1L << 35, 1L << 36, Long.MAX_VALUE - 63, Long.MIN_VALUE}) {
      assertThrows(IndexOutOfBoundsException.class, () -> BitUnpackSimd.decodeAt(packed, wrapping, 8));
      assertThrows(IndexOutOfBoundsException.class, () -> BitUnpackSimd.encodeAt(packed, wrapping, 8, 1));
    }
    assertArrayEquals(new byte[16], packed);
    assertEquals(0, BitUnpackSimd.decodeAt(packed, 128, 0));
    assertEquals(0, BitUnpackSimd.decodeAt(packed, 64, 64));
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
