package io.sirix.index.aggregate;

import io.sirix.exception.UnstorableTextException;
import io.sirix.index.changelog.ChangeLogGroupKey;
import io.sirix.index.changelog.ChangeLogSlab;
import io.sirix.index.changelog.ChangeLogSlab.Row;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.Test;

import java.math.BigInteger;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.List;
import java.util.Objects;
import java.util.SplittableRandom;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** The stored bytes and the order of part keys and group keys (FMT-603). */
final class TemporalAggregateKeyFormatConformanceTest {
  @Test
  @Verifies("FMT-603")
  void partKeyBytesArePinned() {
    assertEquals("03010100", hex(TemporalAggregateStorage.partKey(1, 0)));
    assertEquals("0301ff0101", hex(TemporalAggregateStorage.partKey(255, 1)));
    assertEquals("0302010001ff", hex(TemporalAggregateStorage.partKey(256, 255)));
    assertEquals("0303010000020100", hex(TemporalAggregateStorage.partKey(65_536, 256)));
    assertEquals("03087fffffffffffffff047fffffff",
        hex(TemporalAggregateStorage.partKey(Long.MAX_VALUE, Integer.MAX_VALUE)));
    assertThrows(IllegalArgumentException.class, () -> TemporalAggregateStorage.partKey(-1, 0));
    assertThrows(IllegalArgumentException.class, () -> TemporalAggregateStorage.partKey(1, -1));
  }

  @Test
  @Verifies("FMT-603")
  void partKeysSortByPartAndThenByChunk() {
    final SplittableRandom random = new SplittableRandom(603);
    for (int run = 0; run < 20_000; run++) {
      final long left = random.nextLong() >>> 1 + random.nextInt(63);
      final long right = run % 3 == 0
          ? left
          : random.nextLong() >>> 1 + random.nextInt(63);
      final int leftChunk = random.nextInt() >>> 1 + random.nextInt(31);
      final int rightChunk = random.nextInt() >>> 1 + random.nextInt(31);
      final int expected = left == right
          ? Integer.compare(leftChunk, rightChunk)
          : Long.compare(left, right);
      assertEquals(expected, Integer.signum(Arrays.compareUnsigned(TemporalAggregateStorage.partKey(left, leftChunk),
          TemporalAggregateStorage.partKey(right, rightChunk))));
    }
  }

  @Test
  @Verifies("FMT-603")
  void integerItemsArePinnedAtEveryLength() {
    assertEquals("0140", hex(integer(0)));
    assertEquals("014101", hex(integer(1)));
    assertEquals("0141ff", hex(integer(255)));
    assertEquals("01420100", hex(integer(256)));
    assertEquals("01487fffffffffffffff", hex(integer(Long.MAX_VALUE)));
    assertEquals("013fff", hex(integer(-1)));
    assertEquals("013f00", hex(integer(-256)));
    assertEquals("013efeff", hex(integer(-257)));
    assertEquals("01388000000000000000", hex(integer(Long.MIN_VALUE)));
    for (int length = 1; length <= 8; length++) {
      for (final long value : new long[] {largest(length), largest(length - 1) + 1, -largest(length) - 1,
          -largest(length - 1) - 2}) {
        final byte[] key = integer(value);
        assertEquals(value, ChangeLogGroupKey.longAt(key, 1));
        assertEquals(key.length, ChangeLogGroupKey.end(key, 1));
      }
    }
  }

  /** The largest value of a length in bytes, limited to the signed range. */
  private static long largest(final int length) {
    return length == 8
        ? Long.MAX_VALUE
        : (1L << 8 * length) - 1;
  }

  @Test
  @Verifies("FMT-603")
  void integerItemsSortByValue() {
    final SplittableRandom random = new SplittableRandom(6031);
    for (int run = 0; run < 50_000; run++) {
      final long left = random.nextLong() >> random.nextInt(64);
      final long right = run % 2 == 0
          ? left + random.nextInt(-2, 3)
          : random.nextLong() >> random.nextInt(64);
      assertEquals(Long.compare(left, right), Integer.signum(Arrays.compareUnsigned(integer(left), integer(right))),
          left + " and " + right);
      assertEquals(left, ChangeLogGroupKey.longAt(integer(left), 1));
    }
  }

  @Test
  @Verifies("FMT-603")
  void everyItemKindIsPinnedAndReadsBack() {
    final byte[] kinds = {ChangeLogSlab.LONG, ChangeLogSlab.STRING, ChangeLogSlab.BOOLEAN, ChangeLogSlab.BOOLEAN,
        ChangeLogSlab.LONG, ChangeLogSlab.STRING};
    final Row row = new Row(true, kinds.length);
    Arrays.fill(row.flags, ChangeLogSlab.PRESENT);
    row.flags[4] = 0;
    row.numbers[0] = 42;
    row.text[1] = "\u00e9";
    row.numbers[2] = 1;
    row.numbers[3] = 0;
    row.text[5] = "";
    final byte[] key = Objects.requireNonNull(ChangeLogGroupKey.encode(row, kinds, List.of(0, 1, 2, 3, 4, 5)));
    assertEquals("01" + "412a" + "8102c3a9" + "05" + "04" + "00" + "80", hex(key));
    assertEquals(ChangeLogGroupKey.INTEGER, ChangeLogGroupKey.kind(key, 1));
    assertEquals(ChangeLogGroupKey.STRING, ChangeLogGroupKey.kind(key, 3));
    assertEquals("\u00e9", ChangeLogGroupKey.stringAt(key, 3));
    assertEquals(ChangeLogGroupKey.BOOLEAN, ChangeLogGroupKey.kind(key, 7));
    assertTrue(ChangeLogGroupKey.booleanAt(key, 7));
    assertFalse(ChangeLogGroupKey.booleanAt(key, 8));
    assertEquals(ChangeLogGroupKey.MISSING, ChangeLogGroupKey.kind(key, 9));
    assertEquals("", ChangeLogGroupKey.stringAt(key, 10));
    assertEquals(11, ChangeLogGroupKey.end(key, 10));
  }

  @Test
  @Verifies("FMT-603")
  void stringItemsKeepTheirLengthOrderAndTheSizeLimit() {
    final byte[] kinds = {ChangeLogSlab.STRING};
    final Row row = new Row(true, 1);
    row.flags[0] = ChangeLogSlab.PRESENT;
    byte[] previous = {1, 0};
    for (final int length : new int[] {0, 1, 2, 255, 256, 257, 2044}) {
      row.text[0] = "b".repeat(length);
      final byte[] key = Objects.requireNonNull(ChangeLogGroupKey.encode(row, kinds, List.of(0)));
      assertEquals(2 + length + (length == 0
          ? 0
          : length < 256
              ? 1
              : 2),
          key.length);
      assertEquals(row.text[0], ChangeLogGroupKey.stringAt(key, 1));
      assertEquals(key.length, ChangeLogGroupKey.end(key, 1));
      assertTrue(Arrays.compareUnsigned(previous, key) < 0);
      previous = key;
    }
    assertEquals(2048, previous.length);
    row.text[0] = "b".repeat(2045);
    assertNull(ChangeLogGroupKey.encode(row, kinds, List.of(0)));
  }

  /**
   * Strings whose UTF-8 form is longer than their char count, followed by items of every other kind.
   */
  @Test
  @Verifies("FMT-603")
  void itemsAfterAStringOfAnyScriptReadBack() {
    final byte[] kinds = {ChangeLogSlab.STRING, ChangeLogSlab.LONG, ChangeLogSlab.BOOLEAN, ChangeLogSlab.STRING};
    for (final String text : List.of("a", "\u007f\u0080", "\u07ff\u0800", "\uffff\ue000\ud7ff", "\ud83d\ude00x",
        "\u6f22\u5b57".repeat(100))) {
      final Row row = new Row(true, kinds.length);
      Arrays.fill(row.flags, ChangeLogSlab.PRESENT);
      row.text[0] = text;
      row.numbers[1] = Long.MIN_VALUE;
      row.numbers[2] = 1;
      row.text[3] = text;
      final byte[] key = Objects.requireNonNull(ChangeLogGroupKey.encode(row, kinds, List.of(0, 1, 2, 3)));
      final byte[] utf8 = text.getBytes(StandardCharsets.UTF_8);
      final String item = (utf8.length < 256
          ? "81"
          : "82") + HexFormat.of()
                             .toHexDigits(utf8.length)
                             .substring(utf8.length < 256
                                 ? 6
                                 : 4)
          + hex(utf8);
      assertEquals("01" + item + "388000000000000000" + "05" + item, hex(key));
    }
    // Half a surrogate pair has no UTF-8 form (TXN-921), and a replaced one would join two groups.
    for (final String half : List.of("\ud83d", "\ude00\ud83d", "\ud83dx", "\ud83d\ud83d\ude00")) {
      final Row row = new Row(true, 1);
      row.flags[0] = ChangeLogSlab.PRESENT;
      row.text[0] = half;
      assertThrows(UnstorableTextException.class,
          () -> ChangeLogGroupKey.encode(row, new byte[] {ChangeLogSlab.STRING}, List.of(0)));
    }
    final Row full = new Row(true, 1);
    full.flags[0] = ChangeLogSlab.PRESENT;
    full.text[0] = "\u6f22".repeat(681);
    final byte[] string = {ChangeLogSlab.STRING};
    assertEquals(2047, Objects.requireNonNull(ChangeLogGroupKey.encode(full, string, List.of(0))).length);
    full.text[0] = "\u6f22".repeat(681) + "bb";
    assertNull(ChangeLogGroupKey.encode(full, string, List.of(0)));
  }

  /** Items share one array with their neighbours, at any distance from its end. */
  @Test
  @Verifies("FMT-603")
  void anItemChangesNoByteBesideIt() {
    for (int length = 1; length <= 8; length++) {
      final long value = 0x1122334455667788L >>> 64 - 8 * length;
      final String positive = "4" + length + "1122334455667788".substring(0, 2 * length);
      final String negative = "3" + Integer.toHexString(16 - length) + "eeddccbbaa998877".substring(0, 2 * length);
      for (int before = 0; before <= 9; before++) {
        for (int after = 0; after <= 9; after++) {
          final byte[] array = new byte[before + 1 + length + after];
          Arrays.fill(array, (byte) 0x55);
          assertEquals(array.length - after, ChangeLogGroupKey.putLong(array, before, value));
          assertEquals("55".repeat(before) + positive + "55".repeat(after), hex(array));
          assertEquals(array.length - after, ChangeLogGroupKey.putLong(array, before, ~value));
          assertEquals("55".repeat(before) + negative + "55".repeat(after), hex(array));
        }
      }
    }
  }

  /** An array with room for exactly the item takes it, and one byte less refuses it. */
  @Test
  @Verifies("FMT-603")
  void anItemThatDoesNotFitIsRefused() {
    assertEquals(3, ChangeLogGroupKey.putMissing(new byte[3], 2));
    assertEquals(-1, ChangeLogGroupKey.putMissing(new byte[2], 2));
    assertEquals(3, ChangeLogGroupKey.putBoolean(new byte[3], 2, true));
    assertEquals(-1, ChangeLogGroupKey.putBoolean(new byte[2], 2, true));
    assertEquals(11, ChangeLogGroupKey.putLong(new byte[11], 2, Long.MIN_VALUE));
    assertEquals(-1, ChangeLogGroupKey.putLong(new byte[10], 2, Long.MIN_VALUE));
    assertEquals(304, ChangeLogGroupKey.putString(new byte[304], 1, new byte[300]));
    assertEquals(-1, ChangeLogGroupKey.putString(new byte[303], 1, new byte[300]));
    assertEquals(-1, ChangeLogGroupKey.putString(new byte[4], 4, new byte[0]));
  }

  @Test
  @Verifies("FMT-603")
  void aRowWithAValueThatNoItemHoldsHasNoKey() {
    final Row row = new Row(true, 1);
    row.flags[0] = ChangeLogSlab.PRESENT;
    row.numbers[0] = 1;
    for (final byte kind : new byte[] {ChangeLogSlab.DOUBLE, ChangeLogSlab.TIMESTAMP, ChangeLogSlab.DATE}) {
      assertNull(ChangeLogGroupKey.encode(row, new byte[] {kind}, List.of(0)));
    }
    row.flags[0] = ChangeLogSlab.PRESENT | ChangeLogSlab.UNREPRESENTABLE;
    assertNull(ChangeLogGroupKey.encode(row, new byte[] {ChangeLogSlab.LONG}, List.of(0)));
  }

  @Test
  @Verifies("FMT-603")
  void aGroupKeyStartsWithItsPrefix() {
    assertEquals(1, ChangeLogGroupKey.first(integer(5)));
    assertThrows(IllegalStateException.class, () -> ChangeLogGroupKey.first(new byte[0]));
    assertThrows(IllegalStateException.class, () -> ChangeLogGroupKey.first(new byte[] {3, 0x40}));
  }

  @Test
  @Verifies("FMT-603")
  void columnsOutsideTheSchemaAreRefused() {
    final Row row = new Row(true, 1);
    final byte[] kinds = {ChangeLogSlab.LONG};
    assertArrayEquals(new byte[] {1, 0}, ChangeLogGroupKey.encode(row, kinds, List.of(0)));
    final var listValue = List.of(-1);
    assertThrows(IllegalArgumentException.class, () -> ChangeLogGroupKey.encode(row, kinds, listValue));
    final var listValueValue = List.of(1);
    assertThrows(IllegalArgumentException.class, () -> ChangeLogGroupKey.encode(row, kinds, listValueValue));
    final var listValueValue2 = List.of(0);
    assertThrows(IllegalArgumentException.class, () -> ChangeLogGroupKey.encode(row, new byte[2], listValueValue2));
  }

  @Test
  @Verifies("FMT-603")
  @Verifies("FMT-404")
  void damagedAndReplacedItemsAreRefused() {
    for (final String item : List.of("", "01000000000000002a", "020000000178", "0301", "06", "3700", "49", "7f", "88",
        "41", "4201", "4100", "420001", "3f", "3eff00", "3effff", "38ffffffffffffffff", "81", "810278", "8100", "82",
        "820001", "8500000000000000", "ff")) {
      final byte[] key = HexFormat.of().parseHex("01" + item);
      assertThrows(IllegalStateException.class, () -> ChangeLogGroupKey.end(key, 1), item);
    }
    // One encoding per value: what the reader accepts, the writer writes.
    final byte[] key = new byte[4];
    key[0] = 1;
    for (int bits = 0; bits < 1 << 24; bits += 7) {
      key[1] = (byte) (bits >>> 16);
      key[2] = (byte) (bits >>> 8);
      key[3] = (byte) bits;
      if ((key[1] & 0xFF) < 0x38 || (key[1] & 0xFF) > 0x48) {
        continue;
      }
      final int end;
      try {
        end = ChangeLogGroupKey.end(key, 1);
      } catch (final IllegalStateException _) {
        continue;
      }
      assertEquals(hex(Arrays.copyOf(key, end)), hex(integer(ChangeLogGroupKey.longAt(key, 1))));
    }
  }

  private static byte[] integer(final long value) {
    final Row row = new Row(true, 1);
    row.flags[0] = ChangeLogSlab.PRESENT;
    row.numbers[0] = value;
    final byte[] key =
        Objects.requireNonNull(ChangeLogGroupKey.encode(row, new byte[] {ChangeLogSlab.LONG}, List.of(0)));
    assertEquals(1, key[0]);
    // The code gives the length, and the bytes are those of the plain two's-complement number.
    final int length = Math.abs((key[1] & 0xFF) - 0x40);
    assertEquals(2 + length, key.length);
    if (length != 0) {
      final BigInteger low = new BigInteger(1, Arrays.copyOfRange(key, 2, key.length));
      assertEquals(BigInteger.valueOf(value), value < 0
          ? low.subtract(BigInteger.ONE.shiftLeft(8 * length))
          : low);
    }
    return key;
  }

  private static String hex(final byte[] bytes) {
    return HexFormat.of().formatHex(bytes);
  }
}
