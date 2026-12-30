package io.sirix.index.aggregate;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import io.sirix.index.aggregate.TemporalAggregatePacking.Output;
import io.sirix.page.pax.HeapBits;
import it.unimi.dsi.fastutil.bytes.ByteArrayList;
import java.lang.foreign.Arena;
import java.lang.foreign.MemorySegment;
import java.lang.foreign.ValueLayout;
import java.util.Arrays;
import java.util.SplittableRandom;
import net.jqwik.api.ForAll;
import net.jqwik.api.Property;
import net.jqwik.api.constraints.IntRange;
import org.junit.jupiter.api.Test;

/**
 * Numbers of aggregate slots in their only valid form: the shortest LEB128 one of a group head
 * (FMT-602), and the fewest bytes with the length stored apart of a part (FMT-601).
 */
final class TemporalAggregatePackingTest {
  /** The definition: seven bits at a time, the lowest first, every byte but the last one marked. */
  private static byte[] model(final long value) {
    final ByteArrayList bytes = new ByteArrayList();
    long rest = value;
    do {
      final int group = (int) (rest & 127);
      rest >>>= 7;
      bytes.add((byte) (rest == 0
          ? group
          : group | 128));
    } while (rest != 0);
    return bytes.toByteArray();
  }

  /** The number behind some bytes and before others, which must not matter. */
  private static byte[] surrounded(final byte[] number, final int before, final int after, final int filler) {
    final byte[] bytes = new byte[before + number.length + after];
    Arrays.fill(bytes, (byte) filler);
    System.arraycopy(number, 0, bytes, before, number.length);
    return bytes;
  }

  private static void check(final long value) {
    final byte[] number = model(value);
    assertEquals(number.length, TemporalAggregatePacking.unsignedSize(value));
    assertArrayEquals(number, new Output(number.length, 0).unsigned(value).bytes());
    for (int after = 0; after <= 9; after++) {
      for (final int filler : new int[] {0, 0x7F, 0x80, 0xFF}) {
        assertEquals(value, TemporalAggregatePacking.unsignedAt(surrounded(number, 3, after, filler), 3));
      }
    }
  }

  @Test
  void numbersOfEveryLengthHaveOneForm() {
    check(0);
    for (int bits = 1; bits <= 64; bits++) {
      final long largest = -1L >>> (64 - bits);
      check(largest);
      check(largest ^ largest >>> 1);
      check(0x5555_5555_5555_5555L & largest | largest ^ largest >>> 1);
    }
  }

  @Property(tries = 500)
  void anyNumberReadsBack(@ForAll final long value, @ForAll @IntRange(max = 63) final int shift) {
    check(value >>> shift);
    final long signed = value >> shift;
    final byte[] bytes = new Output(TemporalAggregatePacking.signedSize(signed), 0).signed(signed).bytes();
    assertEquals(signed, TemporalAggregatePacking.signed(TemporalAggregatePacking.unsignedAt(bytes, 0)));
  }

  @Test
  void longerFormsAndTruncatedNumbersAreRefused() {
    for (int length = 2; length <= 11; length++) {
      final byte[] padded = new byte[length];
      Arrays.fill(padded, 0, length - 1, (byte) 0x81);
      for (int after = 0; after <= 9; after++) {
        final byte[] bytes = surrounded(padded, 2, after, 1);
        assertThrows(IllegalStateException.class, () -> TemporalAggregatePacking.unsignedAt(bytes, 2),
            "A last byte of zero after " + (length - 1) + " bytes");
      }
      final byte[] endless = Arrays.copyOf(padded, length - 1);
      assertThrows(IllegalStateException.class, () -> TemporalAggregatePacking.unsignedAt(endless, 0));
    }
    final byte[] above64Bits = model(-1);
    above64Bits[9] = 2;
    assertThrows(IllegalStateException.class, () -> TemporalAggregatePacking.unsignedAt(above64Bits, 0));
    assertThrows(IllegalStateException.class, () -> TemporalAggregatePacking.unsignedAt(new byte[0], 0));
  }

  /**
   * The definition of a part's number: its bytes from the lowest on, up to the last that is not zero.
   */
  private static byte[] plain(final long value) {
    final ByteArrayList bytes = new ByteArrayList();
    for (long rest = value; rest != 0; rest >>>= 8) {
      bytes.add((byte) rest);
    }
    return bytes.toByteArray();
  }

  private static void checkPlain(final long value) {
    final byte[] number = plain(value);
    assertEquals(number.length, TemporalAggregatePacking.numberSize(value));
    assertArrayEquals(number, new Output(number.length, 0).number(value).bytes());
    // The read ends with the number: what lies before and behind it must not matter.
    for (final int filler : new int[] {0, 0x7F, 0x80, 0xFF}) {
      for (int before = 8; before <= 16; before++) {
        final byte[] bytes = surrounded(number, before, 3, filler);
        assertEquals(value, TemporalAggregatePacking.numberBefore(bytes, before + number.length, number.length));
      }
      // A number at the very end of the slot is read without a byte behind it.
      final byte[] last = surrounded(number, 8, 0, filler);
      assertEquals(value, TemporalAggregatePacking.numberBefore(last, last.length, number.length));
    }
  }

  @Test
  void numbersOfAPartHaveTheirFewestBytes() {
    checkPlain(0);
    for (int bits = 1; bits <= 64; bits++) {
      final long largest = -1L >>> (64 - bits);
      checkPlain(largest);
      checkPlain(largest ^ largest >>> 1);
      checkPlain(0x5555_5555_5555_5555L & largest | largest ^ largest >>> 1);
    }
  }

  @Property(tries = 500)
  void anyNumberOfAPartReadsBack(@ForAll final long value, @ForAll @IntRange(max = 63) final int shift) {
    checkPlain(value >>> shift);
  }

  @Test
  void aNumberOfAPartWithALastByteOfZeroIsRefused() {
    for (int size = 1; size <= 8; size++) {
      final byte[] bytes = new byte[16];
      Arrays.fill(bytes, (byte) 0xFF);
      bytes[8 + size - 1] = 0;
      final int length = size;
      assertThrows(IllegalStateException.class, () -> TemporalAggregatePacking.numberBefore(bytes, 8 + length, length));
      // Without a byte the number is 0, whatever lies before it.
      assertEquals(0, TemporalAggregatePacking.numberBefore(bytes, 8 + size, 0));
    }
  }

  @Test
  void theHalfBytesOfAWordAreAddedUp() {
    assertEquals(0, TemporalAggregatePacking.halfSum(0));
    assertEquals(16 * 15, TemporalAggregatePacking.halfSum(-1L));
    assertEquals(16 * 8, TemporalAggregatePacking.halfSum(0x8888_8888_8888_8888L));
    for (int half = 0; half < 16; half++) {
      for (int value = 0; value < 16; value++) {
        assertEquals(value, TemporalAggregatePacking.halfSum((long) value << 4 * half));
        assertEquals(16 * 15 - 15 + value,
            TemporalAggregatePacking.halfSum(~(15L << 4 * half) | (long) value << 4 * half));
      }
    }
    assertEquals(1 + 2 + 3 + 4 + 5 + 6 + 7 + 8, TemporalAggregatePacking.halfSum(0x8765_4321L));
    assertEquals(0x0123_4567_89AB_CDEFL, TemporalAggregatePacking.wordAt(
        new byte[] {0, (byte) 0xEF, (byte) 0xCD, (byte) 0xAB, (byte) 0x89, 0x67, 0x45, 0x23, 0x01}, 1));
  }

  /** The bytes in memory outside the heap, as a leaf lends a chunk. */
  private static MemorySegment lent(final byte[] bytes) {
    final MemorySegment segment = Arena.ofAuto().allocate(bytes.length);
    MemorySegment.copy(bytes, 0, segment, ValueLayout.JAVA_BYTE, 0, bytes.length);
    return segment;
  }

  /** A lent chunk gives every word, octet and number that the array of the same bytes gives. */
  @Test
  void aLentChunkGivesTheWordsOctetsAndNumbersOfItsBytes() {
    final byte[] bytes = new byte[24];
    new SplittableRandom(601).nextBytes(bytes);
    bytes[23] = 0;
    final MemorySegment chunk = lent(bytes);
    for (int offset = 0; offset < bytes.length; offset++) {
      assertEquals(bytes[offset] & 0xFF, TemporalAggregatePacking.octetAt(chunk, offset));
    }
    for (int offset = 0; offset <= bytes.length - Long.BYTES; offset++) {
      assertEquals(TemporalAggregatePacking.wordAt(bytes, offset), TemporalAggregatePacking.wordAt(chunk, offset));
    }
    for (int end = Long.BYTES; end < bytes.length; end++) {
      for (int size = 0; size <= Long.BYTES; size++) {
        assertEquals(TemporalAggregatePacking.numberBefore(bytes, end, size),
            TemporalAggregatePacking.numberBefore(chunk, end, size));
      }
    }
    // The last byte is zero: no number of a byte or more ends there, and one of no byte is 0.
    assertEquals(0, TemporalAggregatePacking.numberBefore(chunk, 24, 0));
    for (int size = 1; size <= Long.BYTES; size++) {
      final int length = size;
      assertThrows(IllegalStateException.class, () -> TemporalAggregatePacking.numberBefore(chunk, 24, length));
    }
    assertThrows(IndexOutOfBoundsException.class, () -> TemporalAggregatePacking.wordAt(chunk, 17));
    assertThrows(IndexOutOfBoundsException.class, () -> TemporalAggregatePacking.octetAt(chunk, 24));
  }

  /**
   * A field of a lent chunk is the field of the array, at every place, of every width, in every
   * length.
   */
  @Test
  void aFieldOfALentChunkIsTheFieldOfItsBytes() {
    final SplittableRandom random = new SplittableRandom(605);
    for (int length = 8; length <= 19; length++) {
      final byte[] bytes = new byte[length];
      random.nextBytes(bytes);
      final MemorySegment chunk = lent(bytes);
      for (int width = 0; width <= Long.SIZE; width++) {
        final int bits = width;
        for (long offset = 0; offset <= (long) length * Byte.SIZE - width; offset++) {
          assertEquals(HeapBits.decodeAt(bytes, offset, width), TemporalAggregatePacking.fieldAt(chunk, offset, width),
              width + " bits at " + offset + " of " + length + " bytes");
        }
        // A field that would pass the end, start before the chunk or far behind it is outside.
        final long beyond = (long) length * Byte.SIZE - width + 1;
        for (final long outside : new long[] {beyond, beyond + 7, beyond + 64, -1, -64, Long.MIN_VALUE,
            Long.MAX_VALUE}) {
          assertThrows(IndexOutOfBoundsException.class, () -> TemporalAggregatePacking.fieldAt(chunk, outside, bits),
              width + " bits at " + outside);
        }
      }
    }
  }

  /**
   * The count of fields at most a bound is the count in the array, for narrow and wide fields and at
   * the end.
   */
  @Test
  void theFieldsOfALentChunkAreCountedAsInItsBytes() {
    final SplittableRandom random = new SplittableRandom(604);
    for (final int width : new int[] {0, 1, 3, 8, 13, 31, 57, 58, 63, 64}) {
      for (final int count : new int[] {0, 1, 2, 5, 16, 33}) {
        for (final int before : new int[] {0, 3, 64, 67}) {
          for (final int behind : new int[] {0, 1, 7, 8, 9}) {
            final long[] values = new long[count];
            for (int i = 0; i < count; i++) {
              values[i] = width == 0
                  ? 0
                  : random.nextLong() >>> Long.SIZE - width;
            }
            Arrays.sort(values, 0, count);
            // Unsigned order for the full width.
            if (width == Long.SIZE) {
              final Long[] boxed = Arrays.stream(values).boxed().toArray(Long[]::new);
              Arrays.sort(boxed, Long::compareUnsigned);
              for (int i = 0; i < count; i++) {
                values[i] = boxed[i];
              }
            }
            final int length = Math.max(Long.BYTES, (before + count * width + 7 >>> 3) + behind);
            final byte[] bytes = new byte[length];
            random.nextBytes(bytes);
            final HeapBits.Appender appender = new HeapBits.Appender(bytes, before >>> 3);
            appender.append(random.nextLong(), before & 7);
            for (final long value : values) {
              appender.append(value, width);
            }
            appender.finish();
            final MemorySegment chunk = lent(bytes);
            final long[] bounds = new long[2 * count + 4];
            for (int i = 0; i < count; i++) {
              bounds[2 * i] = values[i];
              bounds[2 * i + 1] = values[i] - 1;
            }
            bounds[2 * count] = 0;
            bounds[2 * count + 1] = -1;
            bounds[2 * count + 2] = Long.MAX_VALUE;
            bounds[2 * count + 3] = Long.MIN_VALUE;
            for (final long bound : bounds) {
              assertEquals(HeapBits.countThrough(bytes, before, width, count, bound),
                  TemporalAggregatePacking.countThrough(chunk, before, width, count, bound),
                  count + " fields of " + width + " bits behind " + before + " and before " + behind + " bytes");
            }
            final int fields = count;
            assertThrows(IndexOutOfBoundsException.class, () -> TemporalAggregatePacking.countThrough(chunk,
                (long) length * Byte.SIZE - (long) fields * width + 1, width, fields, 0));
            assertThrows(IndexOutOfBoundsException.class,
                () -> TemporalAggregatePacking.countThrough(chunk, -1, width, fields, 0));
          }
        }
      }
    }
  }
}
