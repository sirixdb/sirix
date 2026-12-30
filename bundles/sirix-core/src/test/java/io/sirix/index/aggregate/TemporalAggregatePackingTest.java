package io.sirix.index.aggregate;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import io.sirix.index.aggregate.TemporalAggregatePacking.Output;
import it.unimi.dsi.fastutil.bytes.ByteArrayList;
import java.util.Arrays;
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
}
