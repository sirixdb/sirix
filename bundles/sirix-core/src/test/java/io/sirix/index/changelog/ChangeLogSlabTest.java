package io.sirix.index.changelog;

import com.sun.management.ThreadMXBean;
import io.sirix.index.changelog.ChangeLogSlab.Entry;
import io.sirix.index.changelog.ChangeLogSlab.Row;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.lang.management.ManagementFactory;
import java.math.BigInteger;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Random;
import java.util.Objects;
import java.util.HexFormat;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** FMT-237: frozen bytes, limits and damaged bytes of a slab. */
@Verifies("FMT-237")
final class ChangeLogSlabTest {
  @Test
  void goldenSlabPreservesBaseAndBothCells() {
    final Row before = new Row(true, 2);
    before.flags[0] = ChangeLogSlab.PRESENT;
    before.flags[1] = ChangeLogSlab.PRESENT;
    before.numbers[0] = -7;
    before.text[1] = "x";
    final Row after = before.copy();
    after.numbers[0] = 42;
    final ChangeLogSlab slab = new ChangeLogSlab(3, 9, 2, new byte[] {ChangeLogSlab.LONG, ChangeLogSlab.STRING},
        List.of(new Entry(11, new long[] {1}, before, after), new Entry(15, new long[] {3}, after, null)));
    // Written out by hand from the table in FMT-237.
    final byte[] golden = HexFormat.of()
                                   .parseHex("53434c47" + "0503090202" + "11" // format to columns, kinds 1 2
                                       + "020b04" // two entries, record 11, gap 4
                                       + "02" + "15" + "11111100" // two shapes: rows 1 1 | 1 0, flags
                                       + "0d" + "01" + "02" // changed, differing, shape of each entry
                                       + "01" + "0200" + "78" // one string of length 1
                                       + "0d013106" // -7 plus 49 times 0 1 1
                                       + "0000"); // string 0 twice
    assertArrayEquals(golden, slab.encode());
    final ChangeLogSlab decoded = ChangeLogSlab.decode(golden);
    assertEquals(2, decoded.baseRevision());
    assertEquals(9, decoded.revision());
    assertEquals(-7, Objects.requireNonNull(decoded.entries().getFirst().before()).numbers[0]);
    assertEquals("x", Objects.requireNonNull(decoded.entries().getFirst().after()).text[1]);
    assertNull(decoded.entries().getLast().after());
    assertArrayEquals(golden, decoded.encode());
  }

  @Test
  void recordDeltasRemainCompactAndReplayable() {
    final List<Entry> entries = new ArrayList<>(2000);
    for (int record = 0; record < 2000; record++) {
      final Row row = new Row(true, 2);
      Arrays.fill(row.flags, ChangeLogSlab.PRESENT);
      row.numbers[0] = record / 20;
      row.numbers[1] = record % 20;
      entries.add(new Entry(1_000_000L + record, new long[] {3}, null, row));
    }
    final ChangeLogSlab slab = new ChangeLogSlab(0, 1, 0, new byte[] {1, 1}, entries);
    final byte[] encoded = slab.encode();
    // Head 10, count 2, first key 3, gaps 1,999, one shape 6, no strings 1, then lanes of 7 and 5 bits
    // with one byte each for base, width and divisor.
    assertEquals(10 + 2 + 3 + 1999 + 6 + 1 + (3 + 1750) + (3 + 1250), encoded.length);
    final ChangeLogSlab decoded = ChangeLogSlab.decode(encoded);
    assertEquals(entries.size(), decoded.entries().size());
    for (int record = 0; record < entries.size(); record++) {
      final Entry entry = decoded.entries().get(record);
      assertEquals(1_000_000L + record, entry.record());
      assertArrayEquals(new long[] {3}, entry.changed());
      assertNull(entry.before());
      final Row row = Objects.requireNonNull(entry.after());
      assertArrayEquals(new long[] {record / 20, record % 20}, row.numbers);
      assertArrayEquals(new byte[] {ChangeLogSlab.PRESENT, ChangeLogSlab.PRESENT}, row.flags);
    }
    assertArrayEquals(encoded, decoded.encode());
  }

  @Test
  void typedGroupKeysRetainCanonicalBytesAndEnforceInlineSize() {
    final byte[] kinds = {ChangeLogSlab.LONG, ChangeLogSlab.STRING, ChangeLogSlab.BOOLEAN, ChangeLogSlab.LONG};
    final Row row = new Row(true, kinds.length);
    row.flags[0] = ChangeLogSlab.PRESENT;
    row.flags[1] = ChangeLogSlab.PRESENT;
    row.flags[2] = ChangeLogSlab.PRESENT;
    row.numbers[0] = 42;
    row.text[1] = "x";
    row.numbers[2] = 1;
    assertArrayEquals(HexFormat.of().parseHex("0101000000000000002a020000000178030100"),
        ChangeLogGroupKey.encode(row, kinds, List.of(0, 1, 2, 3)));
    row.text[1] = "x".repeat(2023);
    assertEquals(2041, Objects.requireNonNull(ChangeLogGroupKey.encode(row, kinds, List.of(0, 1, 2, 3))).length);
    row.text[1] = "x".repeat(2031);
    assertNull(ChangeLogGroupKey.encode(row, kinds, List.of(0, 1, 2, 3)));
    row.flags[0] |= ChangeLogSlab.UNREPRESENTABLE;
    assertNull(ChangeLogGroupKey.encode(row, kinds, List.of(0)));
    assertThrows(IllegalArgumentException.class, () -> ChangeLogGroupKey.encode(row, kinds, List.of(-1)));
  }

  @Test
  void typedGroupKeysPreserveSignedNumbersAndUtf8AtTheSizeBoundary() {
    final byte[] kinds = {ChangeLogSlab.LONG, ChangeLogSlab.STRING, ChangeLogSlab.BOOLEAN, ChangeLogSlab.LONG};
    final Row row = new Row(true, kinds.length);
    Arrays.fill(row.flags, ChangeLogSlab.PRESENT);
    row.numbers[0] = Long.MIN_VALUE;
    row.numbers[3] = Long.MAX_VALUE;
    row.text[1] = "\u00e9";
    assertArrayEquals(HexFormat.of().parseHex("010180000000000000000200000002c3a90300017fffffffffffffff"),
        ChangeLogGroupKey.encode(row, kinds, List.of(0, 1, 2, 3)));
    row.text[1] = "\u00e9".repeat(1011);
    assertEquals(2048, Objects.requireNonNull(ChangeLogGroupKey.encode(row, kinds, List.of(0, 1, 2, 3))).length);
    row.text[1] = "\u00e9".repeat(1012);
    assertNull(ChangeLogGroupKey.encode(row, kinds, List.of(0, 1, 2, 3)));
    row.flags[1] = 0;
    row.numbers[2] = -1;
    assertArrayEquals(HexFormat.of().parseHex("01018000000000000000000301017fffffffffffffff"),
        ChangeLogGroupKey.encode(row, kinds, List.of(0, 1, 2, 3)));
  }

  @Test
  void allCellKindsAndExtremeLongsRoundTrip() {
    final byte[] kinds = {1, 1, 2, 3, 4, 5, 6, 7};
    final Row row = new Row(false, kinds.length);
    Arrays.fill(row.flags, ChangeLogSlab.PRESENT);
    row.numbers[0] = Long.MIN_VALUE;
    row.numbers[1] = Long.MAX_VALUE;
    row.text[2] = "\u00e4\uD83D\uDE00";
    row.numbers[3] = 1;
    row.numbers[4] = Double.doubleToRawLongBits(0.25);
    row.text[5] = new String[] {"", "x", "x"};
    row.numbers[6] = -1000;
    row.flags[7] = ChangeLogSlab.PRESENT | ChangeLogSlab.UNREPRESENTABLE;
    final ChangeLogSlab slab =
        new ChangeLogSlab(0, 1, 0, kinds, List.of(new Entry(Long.MAX_VALUE, new long[] {-1}, null, row)));
    final ChangeLogSlab decoded = ChangeLogSlab.decode(slab.encode());
    final Row actual = Objects.requireNonNull(decoded.entries().getFirst().after());
    assertFalse(actual.object);
    assertArrayEquals(row.numbers, actual.numbers);
    assertArrayEquals(row.flags, actual.flags);
    assertEquals(row.text[2], actual.text[2]);
    assertArrayEquals((String[]) row.text[5], (String[]) actual.text[5]);
    assertArrayEquals(slab.encode(), decoded.encode());
  }

  @Test
  void lexicalTimestampFlagsPreserveEpochsAndProvenance() {
    final byte[] kinds = {ChangeLogSlab.TIMESTAMP, ChangeLogSlab.TIMESTAMP, ChangeLogSlab.STRING};
    final Row before = new Row(true, kinds.length);
    Arrays.fill(before.flags, (byte) (ChangeLogSlab.PRESENT | ChangeLogSlab.UNREPRESENTABLE));
    before.numbers[0] = 1_704_067_200L;
    before.numbers[1] = -62_167_219_200L;
    before.flags[1] |= ChangeLogSlab.NON_DOUBLE;
    final Row after = before.copy();
    after.numbers[0] += 86_400;
    after.flags[1] = 0;
    after.numbers[1] = 0;
    final ChangeLogSlab slab = new ChangeLogSlab(0, 2, 1, kinds, List.of(new Entry(1, new long[] {3}, before, after)));
    final ChangeLogSlab decoded = ChangeLogSlab.decode(slab.encode());
    final Row old = Objects.requireNonNull(decoded.entries().getFirst().before());
    final Row current = Objects.requireNonNull(decoded.entries().getFirst().after());
    assertArrayEquals(before.numbers, old.numbers);
    assertArrayEquals(before.flags, old.flags);
    assertArrayEquals(after.numbers, current.numbers);
    assertArrayEquals(after.flags, current.flags);
    assertNull(old.text[2]);
    assertArrayEquals(slab.encode(), decoded.encode());
  }

  @Test
  void zeroAndExtremeRecordKeysUseTheSameDeltaEncoding() {
    final Row row = new Row(true, 1);
    row.flags[0] = ChangeLogSlab.PRESENT;
    row.numbers[0] = 7;
    final ChangeLogSlab slab =
        new ChangeLogSlab(0, 1, 0, new byte[] {ChangeLogSlab.LONG}, List.of(new Entry(0, new long[] {1}, null, row),
            new Entry(1, new long[] {1}, row, null), new Entry(Long.MAX_VALUE, new long[] {1}, null, row)));
    final byte[] encoded = slab.encode();
    final ChangeLogSlab decoded = ChangeLogSlab.decode(encoded);
    assertEquals(List.of(0L, 1L, Long.MAX_VALUE), decoded.entries().stream().map(Entry::record).toList());
    assertEquals(7, Objects.requireNonNull(decoded.entries().getFirst().after()).numbers[0]);
    assertNull(decoded.entries().get(1).after());
    assertEquals(7, Objects.requireNonNull(decoded.entries().getLast().after()).numbers[0]);
    assertArrayEquals(encoded, decoded.encode());
  }

  @Test
  void everyKindIsFrozen() {
    final byte[] kinds = {1, 2, 3, 4, 5, 6, 7};
    final Row row = new Row(false, kinds.length);
    Arrays.fill(row.flags, ChangeLogSlab.PRESENT);
    row.numbers[0] = Long.MIN_VALUE;
    row.text[1] = "\u00e4";
    row.numbers[2] = 1;
    row.numbers[3] = 64;
    row.text[4] = new String[] {"", "\u00e4", ""};
    row.numbers[5] = -1;
    row.flags[5] |= ChangeLogSlab.UNREPRESENTABLE;
    row.flags[6] |= ChangeLogSlab.UNREPRESENTABLE;
    final Row next = row.copy();
    next.numbers[0] = Long.MAX_VALUE;
    next.text[4] = new String[0];
    final ChangeLogSlab slab = new ChangeLogSlab(0, 1, 0, kinds, List.of(new Entry(0, new long[] {0x7f}, row, next)));
    final String extreme = "ffffffffffffffffff01";
    final byte[] golden = HexFormat.of()
                                   .parseHex("53434c47" + "0500010007" + "d1581f" + "0100" // one entry, record 0
                                       + "01" + "0a" + "11113113111133" + "7f" + "11" // its shape
                                       + "02" + "00010201" + "c3a4" // two strings of 2 and 0 bytes
                                       + extreme + "01" + extreme + "02" // -2^63 plus 2^64 - 1 times 0 1
                                       + "0000" + "0200" + "800100" // string 0, true, 64
                                       + "00010301" + "00010105" // sets of 3 and 0, strings 1 0 1
                                       + "0100"); // the timestamp keeps its value, the date does not
    assertArrayEquals(golden, slab.encode());
    ChangeLogTestData.assertSameContent(slab, ChangeLogSlab.decode(golden));
  }

  /** Fixed seeds of the property, for runs that must repeat exactly. */
  @Test
  void fixedSlabsReadBack() {
    for (int seed = 0; seed < 120; seed++) {
      final Random random = new Random(seed);
      final int columns = seed % 10 == 0
          ? 63 + seed / 10
          : 1 + seed % 10;
      ChangeLogSlabPropertyTest.roundTrip(
          ChangeLogTestData.slab(random, seed, 1 + seed, ChangeLogTestData.kinds(random, columns), seed));
    }
  }

  @Test
  void limitsOfTheHeadAreAcceptedAndExceedingThemIsRefused() {
    final byte[] wide = new byte[65_535];
    Arrays.fill(wide, ChangeLogSlab.DATE);
    final ChangeLogSlab slab =
        new ChangeLogSlab(Integer.MAX_VALUE, Integer.MAX_VALUE, Integer.MAX_VALUE - 1, wide, List.of());
    ChangeLogTestData.assertSameContent(slab, ChangeLogSlab.decode(slab.encode()));
    assertEquals(4 + 1 + 5 + 5 + 5 + 3 + 24_576 + 1, slab.encode().length);
    assertThrows(IllegalArgumentException.class, () -> new ChangeLogSlab(0, 1, 0, new byte[65_536], List.of()));
    assertThrows(IllegalArgumentException.class, () -> new ChangeLogSlab(0, 1, 1, new byte[] {1}, List.of()));
    assertThrows(IllegalArgumentException.class, () -> new ChangeLogSlab(-1, 1, 0, new byte[] {1}, List.of()));
    assertThrows(IllegalArgumentException.class, () -> new ChangeLogSlab(0, 1, 0, new byte[] {8}, List.of()));
  }

  @Test
  void aCellFlagWithoutMeaningIsNotWritten() {
    final Row row = new Row(true, 1);
    row.flags[0] = 16;
    final ChangeLogSlab slab =
        new ChangeLogSlab(0, 1, 0, new byte[] {1}, List.of(new Entry(0, new long[] {1}, null, row)));
    assertThrows(IllegalArgumentException.class, slab::encode);
  }

  @Test
  void rejectsTruncatedUnsupportedAndTrailingFormats() {
    final byte[] bytes = new ChangeLogSlab(0, 1, 0, new byte[] {1}, List.of()).encode();
    assertArrayEquals(HexFormat.of().parseHex("53434c47" + "0500010001" + "01" + "00"), bytes);
    for (int end = 0; end < bytes.length; end++) {
      final byte[] truncated = Arrays.copyOf(bytes, end);
      assertThrows(IllegalStateException.class, () -> ChangeLogSlab.decode(truncated));
    }
    final byte[] extended = Arrays.copyOf(bytes, bytes.length + 1);
    assertThrows(IllegalStateException.class, () -> ChangeLogSlab.decode(extended));
    for (int format = 0; format < 128; format++) {
      if (format != ChangeLogSlab.FORMAT) {
        bytes[4] = (byte) format;
        assertThrows(IllegalStateException.class, () -> ChangeLogSlab.decode(bytes));
      }
    }
  }

  /** The removed form of FMT-404: an empty slab of format 4 as the last version wrote it. */
  /** The kinds of eight columns fill three bytes to the last bit; nothing behind them is read. */
  @Test
  void everyTruncationOfEightColumnsIsRefused() {
    final byte[] kinds = {1, 2, 1, 2, 1, 2, 1, 2};
    final byte[] bytes = new ChangeLogSlab(0, 1, 0, kinds, List.of()).encode();
    assertArrayEquals(kinds, ChangeLogSlab.decode(bytes).kinds());
    for (int end = 0; end < bytes.length; end++) {
      final byte[] truncated = Arrays.copyOf(bytes, end);
      assertThrows(IllegalStateException.class, () -> ChangeLogSlab.decode(truncated));
    }
  }

  @Test
  void rowSlabsOfFormatFourAreRefused() {
    assertRefused("53434c470000000400000000000000010000000000000000000101" + "00000000");
  }

  /** The golden slab of the first test with one field changed each. */
  @ParameterizedTest
  @ValueSource(strings = {"53434c46050309020211020b0402151111110" + "00d0102010200780d0131060000", // magic
      "53434c47050309090211020b0402151111110" + "00d0102010200780d0131060000", // base is the revision
      "53434c47050300000211020b0402151111110" + "00d0102010200780d0131060000", // revision 0
      "53434c47050309020001020b0402151111110" + "00d0102010200780d0131060000", // no columns
      "53434c47050309020210020b0402151111110" + "00d0102010200780d0131060000", // kind 0
      "53434c47050309020251020b0402151111110" + "00d0102010200780d0131060000", // unused bit of the kinds
      "53434c47050309020211020b0002151111110" + "00d0102010200780d0131060000", // gap 0
      "53434c47050309020211020b0400151111110" + "00d0102010200780d0131060000", // no shapes
      "53434c47050309020211020b0403151111110" + "00d0102010200780d0131060000", // more shapes than entries
      "53434c47050309020211020b0402171111110" + "00d0102010200780d0131060000", // row kind 3
      "53434c47050309020211020b0402151111111" + "00d0102010200780d0131060000", // flags of an absent row
      "53434c47050309020211020b0402151111110" + "01d0102010200780d0131060000", // unused bit of the changes
      "53434c47050309020211020b0402151111110" + "00d0402010200780d0131060000", // a row differs from none
      "53434c47050309020211020b0402151111110" + "00d0101010200780d0131060000", // shape 1 before shape 0
      "53434c47050309020211020b0402151111110" + "00d0100010200780d0131060000", // shape 1 unused
      "53434c47050309020211020b0402151111110" + "00d0106010200780d0131060000", // unused bit of the shapes
      "53434c47050309020211020b0402151111110" + "00d0102000d0131060000", // string 0 of none
      "53434c47050309020211020b0402151111110" + "00d010202020078" + "790d0131060000", // string 1 unused
      "53434c47050309020211020b0402151111110" + "00d0102010100780d0131060000", // string length -1
      "53434c47050309020211020b0402151111110" + "00d0102010200780d4131060000", // width 65
      "53434c47050309020211020b0402151111110" + "00d0102010200780d0100060000", // divisor 0
      "53434c47050309020211020b0402151111110" + "00d0102010200780d01310e0000", // unused bit of a column
      "53434c47050309020211020b0402151111110" + "00d0102010200780d0131060200"}) // string 1 of one
  void damagedFieldsAreRefused(final String image) {
    assertRefused(image);
  }

  @Test
  void numbersThatLeaveTheSignedRangeAreRefused() {
    // One row: record 0, shape 0 of 1, no string, then base, width 1, divisor and the quotients 0 1.
    final String head = "53434c47" + "0500010001" + "01" + "020001" + "01" + "04" + "10" + "01" + "00" + "00";
    final String largest = "feffffffffffffffff01"; // 2^63 - 1
    final String smallest = "ffffffffffffffffff01"; // -2^63
    final ChangeLogSlab legal = ChangeLogSlab.decode(HexFormat.of().parseHex(head + "00" + "01" + "01" + "02"));
    assertEquals(1, Objects.requireNonNull(legal.entries().getLast().after()).numbers[0]);
    final ChangeLogSlab full = ChangeLogSlab.decode(HexFormat.of().parseHex(head + smallest + "01" + smallest + "02"));
    assertEquals(Long.MAX_VALUE, Objects.requireNonNull(full.entries().getLast().after()).numbers[0]);
    assertRefused(head + largest + "01" + "01" + "02");
    assertRefused(head + "00" + "02" + smallest + "08"); // quotient 2 times 2^64 - 1
    assertRefused(head + "01" + "01" + smallest + "02"); // -1 plus 2^64 - 1
  }

  /** Entries that changed the same columns share one mask after decoding. */
  @Test
  void entriesOfOneShapeShareTheirMask() {
    final List<Entry> entries = new ArrayList<>();
    for (int i = 0; i < 6; i++) {
      final Row row = new Row(true, 1);
      row.flags[0] = (byte) (i & 1);
      entries.add(new Entry(i, new long[] {i & 1}, null, row));
    }
    final List<Entry> decoded =
        ChangeLogSlab.decode(new ChangeLogSlab(0, 1, 0, new byte[] {1}, entries).encode()).entries();
    for (int i = 2; i < 6; i++) {
      assertSame(decoded.get(i & 1).changed(), decoded.get(i).changed());
    }
    assertNotSame(decoded.get(0).changed(), decoded.get(1).changed());
  }

  /** More shapes than a small slab has, each used again in the opposite order. */
  @Test
  void repeatedShapesAreStoredOnce() {
    final int shapes = 40;
    final List<Entry> entries = new ArrayList<>();
    for (int i = 0; i < 2 * shapes; i++) {
      final int shape = i < shapes
          ? i
          : 2 * shapes - 1 - i;
      final Row row = new Row(true, 6);
      for (int bit = 0; bit < 6; bit++) {
        row.flags[bit] = (byte) (shape >>> bit & 1);
      }
      entries.add(new Entry(i, new long[] {0}, null, row));
    }
    final byte[] encoded = new ChangeLogSlab(0, 1, 0, new byte[] {1, 1, 1, 1, 1, 1}, entries).encode();
    // Head 12, count 1, first key 1, gaps 79; 1 + 20 + 240 + 30 + 30 bytes of 40 shapes, 80 numbers of
    // 6 bits, no strings, and six columns whose values are all 0.
    assertEquals(12 + 1 + 1 + 79 + (1 + 20 + 240 + 30 + 30) + 60 + 1 + 6 * 2, encoded.length);
    ChangeLogTestData.assertSameContent(new ChangeLogSlab(0, 1, 0, new byte[] {1, 1, 1, 1, 1, 1}, entries),
        ChangeLogSlab.decode(encoded));
  }

  @Test
  void aShapeNumberAboveTheLastShapeIsRefused() {
    // Four deletions or insertions of one absent cell: row kinds 1 0, 0 1 and 1 1, then the numbers.
    final String image = "53434c47" + "0500010001" + "01" + "0400010101" + "03" + "4105" + "000000" + "00" + "00";
    assertEquals(4, ChangeLogSlab.decode(HexFormat.of().parseHex(image + "24" + "00")).entries().size());
    assertRefused(image + "e4" + "00"); // 0 1 2 3
  }

  /** Counts that the bytes behind them cannot hold must not lead to an allocation of that size. */
  @Test
  void countsBeyondTheRemainingBytesAreRefused() {
    final String head = "53434c47" + "0500010001";
    assertRefused(head + "01" + "ffffffff07" + "00"); // 2^31 - 1 entries
    assertRefused(head + "01" + "010001" + "04" + "10" + "01" + "00" + "ffffffff07" + "0000"); // strings
    final String set = head + "05" + "010001" + "04" + "10" + "01" + "00";
    assertRefused(set + "010000" + "feffffff0f00" + "0000"); // one set of 2^31 - 1 times string 0, width 0
    assertRefused(set + "010000" + "feffffff0f00" + "000101" + "00"); // the same with one byte of lane
    assertRefused(set + "010000" + "0100" + "0000"); // size -1
    // The one byte of lane holds eight members, not nine.
    assertEquals(8, members(set + "010000" + "1000" + "000101" + "00"));
    assertRefused(set + "010000" + "1200" + "000101" + "00");
    // Two sets of 1 and 2^63 - 1 members: their sum is negative.
    assertRefused(head + "05" + "020001" + "01" + "04" + "10" + "01" + "00" + "010000" + "0201" + "feffffffffffffff7f"
        + "02" + "000101" + "00");
    assertEquals(0, members(set + "00" + "0000")); // no string, one empty set, nothing behind it
  }

  /**
   * FMT-237: a lane stores the smallest value, the greatest common divisor of the distances from it,
   * and the quotients. Divisors of every number of trailing zeros, odd ones above 2^63, and distances
   * that take all 64 bits, against division.
   */
  @Test
  void laneQuotientsAreThoseOfTheGreatestCommonDivisor() {
    final Random random = new Random(7);
    for (int round = 0; round < 20_000; round++) {
      final int width = random.nextInt(64);
      final long factor = random.nextInt(10) == 0
          ? 1
          : random.nextLong() >>> random.nextInt(64) << random.nextInt(64) | 1L << random.nextInt(64);
      final long base = random.nextInt(4) == 0
          ? Long.MIN_VALUE
          : random.nextLong();
      final long most = Long.divideUnsigned(Long.MAX_VALUE - base, factor);
      final long[] values = new long[1 + random.nextInt(6)];
      BigInteger divisor = BigInteger.ZERO;
      long least = Long.MAX_VALUE;
      for (int i = 0; i < values.length; i++) {
        final long quotient = random.nextLong() >>> width;
        values[i] = base + (Long.compareUnsigned(quotient, most) > 0
            ? most
            : quotient) * factor;
        least = Math.min(least, values[i]);
      }
      for (final long value : values) {
        divisor = divisor.gcd(BigInteger.valueOf(value).subtract(BigInteger.valueOf(least)));
      }
      final ChangeLogSlabEncoder.Output expected = new ChangeLogSlabEncoder.Output(16, 1000);
      expected.unsigned(least << 1 ^ least >> 63);
      final long[] quotients = new long[values.length];
      int bits = 0;
      for (int i = 0; i < values.length && divisor.signum() != 0; i++) {
        final BigInteger distance = BigInteger.valueOf(values[i]).subtract(BigInteger.valueOf(least));
        quotients[i] = distance.divideAndRemainder(divisor)[0].longValue();
        bits = Math.max(bits, 64 - Long.numberOfLeadingZeros(quotients[i]));
      }
      expected.bytes(new byte[] {(byte) bits}, 1);
      if (bits != 0) {
        expected.unsigned(divisor.longValue());
        expected.packed(quotients, quotients.length, bits);
      }
      final ChangeLogSlabEncoder.Output actual = new ChangeLogSlabEncoder.Output(16, 1000);
      actual.numbers(values, values.length, 0);
      assertArrayEquals(expected.written(), actual.written());
    }
  }

  /** An output that is large enough stays, and one that is not grows in steps that double it. */
  @Test
  void anOutputGrowsSeldom() {
    final ThreadMXBean threads = (ThreadMXBean) ManagementFactory.getThreadMXBean();
    long filling = Long.MAX_VALUE;
    long growing = Long.MAX_VALUE;
    for (int round = 0; round < 20; round++) { // the first rounds load classes
      final ChangeLogSlabEncoder.Output exact = new ChangeLogSlabEncoder.Output(10_000, 20_000);
      final long before = threads.getCurrentThreadAllocatedBytes();
      exact.zeros(10_000);
      final long filled = threads.getCurrentThreadAllocatedBytes();
      final ChangeLogSlabEncoder.Output small = new ChangeLogSlabEncoder.Output(16, 1 << 20);
      for (int i = 0; i < 100_000; i++) {
        small.zeros(1);
      }
      filling = Math.min(filling, filled - before);
      growing = Math.min(growing, threads.getCurrentThreadAllocatedBytes() - filled);
    }
    assertEquals(0, filling);
    assertTrue(growing < 400_000, growing + " bytes allocated for 100,000");
  }

  @Test
  void aSlabDoesNotGrowBeyondItsLimit() {
    final ChangeLogSlabEncoder.Output full = new ChangeLogSlabEncoder.Output(4, 100);
    assertEquals(0, full.zeros(100));
    assertThrows(IllegalStateException.class, () -> full.zeros(1));
    assertThrows(IllegalStateException.class, () -> new ChangeLogSlabEncoder.Output(4, 100).zeros(1L << 32));
  }

  private static int members(final String image) {
    final Entry entry = ChangeLogSlab.decode(HexFormat.of().parseHex(image)).entries().getFirst();
    return ((String[]) Objects.requireNonNull(Objects.requireNonNull(entry.after()).text[0])).length;
  }

  private static void assertRefused(final String image) {
    final byte[] bytes = HexFormat.of().parseHex(image);
    assertThrows(IllegalStateException.class, () -> ChangeLogSlab.decode(bytes));
  }
}
