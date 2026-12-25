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

/** Numbers of aggregate slots in their only valid form, the shortest LEB128 one (FMT-601). */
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
}
