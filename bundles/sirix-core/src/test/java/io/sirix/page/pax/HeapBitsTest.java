package io.sirix.page.pax;

import io.sirix.spec.Verifies;
import it.unimi.dsi.fastutil.longs.LongArrayList;
import it.unimi.dsi.fastutil.longs.LongArrays;
import net.jqwik.api.Arbitraries;
import net.jqwik.api.Arbitrary;
import net.jqwik.api.ForAll;
import net.jqwik.api.Property;
import net.jqwik.api.Provide;
import net.jqwik.api.constraints.IntRange;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import java.lang.foreign.MemorySegment;
import java.math.BigInteger;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.List;
import java.util.Random;
import java.util.stream.IntStream;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * The one packed layout of the format: a packed column in FMT-233, {@code lane(w, n)} in FMT-237,
 * written and read on heap arrays: every function against an image that is put together bit by bit.
 */
@Verifies("FMT-233")
@Verifies("FMT-237")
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
          assertEquals(actual[i], HeapBits.decodeAt(packed, 8L * offset + (long) (i - from) * width, width));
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

  /**
   * FMT-241 reads single values with one load, in lanes that end eight bytes before the page does.
   */
  @ParameterizedTest
  @MethodSource("everyWidth")
  void oneLoadReadsEveryPackedValueOfUpToFiftySixBits(final int width) {
    Assumptions.assumeTrue(width <= BitUnpackSimd.MAX_BIT_WIDTH);
    final long mask = HeapBits.maskFor(width);
    for (final int count : COUNTS) {
      final long[] values = values(new Random(31L * width + count), count);
      final byte[] page = new byte[3 + HeapBits.packedBytes(count, width) + Long.BYTES];
      HeapBits.pack(page, 3, values, 0, count, 0, width);
      final MemorySegment segment = MemorySegment.ofArray(page);
      for (int i = 0; i < count; i++) {
        assertEquals(values[i] & mask, BitUnpackSimd.decodeOneLoad(segment, 3, width, mask, i));
        assertEquals(values[i] & mask, BitUnpackSimd.decodeAt(segment, 3, width, mask, i));
      }
    }
  }

  /** The keys and postings of a HOT leaf are read as words, up to the last byte of the image. */
  @Test
  void aWordReadsZeroForTheBytesBehindTheArray() {
    for (int length = 0; length <= 20; length++) {
      final byte[] bytes = new byte[length];
      new Random(length).nextBytes(bytes);
      final byte[] padded = Arrays.copyOf(bytes, length + 2 * Long.BYTES + 3);
      for (int position = 0; position <= length + Long.BYTES + 2; position++) {
        long expected = 0;
        for (int k = 7; k >= 0; k--) {
          expected = expected << 8 | padded[position + k] & 0xFF;
        }
        assertEquals(expected, HeapBits.wordAt(bytes, position), length + " bytes, word at " + position);
      }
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

    final var appenderValue = new HeapBits.Appender(packed, 0);
    assertThrows(IllegalArgumentException.class, () -> appenderValue.append(1, 65));
    final var appenderValue2 = new HeapBits.Appender(packed, 0);
    assertThrows(IllegalArgumentException.class, () -> appenderValue2.append(1, -1));
    assertThrows(IndexOutOfBoundsException.class, () -> new HeapBits.Appender(packed, 13));
    assertThrows(IndexOutOfBoundsException.class, () -> new HeapBits.Appender(packed, -1));
    final var appenderValue3 = new HeapBits.Appender(packed, 5);
    assertThrows(IndexOutOfBoundsException.class, () -> appenderValue3.append(1, 64));
    final var appendValue = new HeapBits.Appender(packed, 12).append(1, 1);
    assertThrows(IndexOutOfBoundsException.class, appendValue::finish);
  }

  @Property(tries = 1000)
  void countsTheValuesUpToABoundLikeALinearSearch(@ForAll @IntRange(max = 64) final int width,
      @ForAll final long[] content, @ForAll @IntRange(max = 20) final int start,
      @ForAll @IntRange(max = 12) final int slack, @ForAll final long anyBound) {
    final long[] values = new long[content.length];
    for (int index = 0; index < values.length; index++) {
      values[index] = content[index] & HeapBits.maskFor(width);
    }
    LongArrays.quickSort(values, Long::compareUnsigned);
    final byte[] packed = new byte[(start + values.length * width + 7) / 8 + slack];
    final HeapBits.Appender appender = new HeapBits.Appender(packed, 0).append(-1, start);
    for (final long value : values) {
      appender.append(value, width);
    }
    appender.finish();
    final LongArrayList bounds = new LongArrayList(new long[] {0, -1, anyBound, anyBound & HeapBits.maskFor(width)});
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
