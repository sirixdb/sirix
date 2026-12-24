package io.sirix.index.changelog;

import io.sirix.spec.Verifies;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.Arrays;
import java.util.HexFormat;

import static io.sirix.index.changelog.ChangeLogFlagBlockPropertyTest.load;
import static io.sirix.index.changelog.ChangeLogFlagBlockPropertyTest.lookup;
import static io.sirix.index.changelog.ChangeLogFlagBlockPropertyTest.parts;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** FMT-228: frozen bytes, limits and damaged bytes of a flag block. */
@Verifies("FMT-228")
final class ChangeLogFlagBlockTest {
  private static final byte OBJECT = 1;
  private static final byte OTHER = 2;
  /**
   * Written out from the table in FMT-228: 3 records, 2 rows, base 3, stride 7, width 0, rows 0 0 1.
   */
  private static final String GOLDEN = "03020607000401" + "70";

  @Test
  void bytesAreFrozen() {
    final ChangeLogFlagBlock block = new ChangeLogFlagBlock(2);
    final byte[] text = {OBJECT, ChangeLogSlab.UNREPRESENTABLE, 0};
    final byte[] number = {OTHER, 0, ChangeLogSlab.NON_INTEGRAL | ChangeLogSlab.NON_DOUBLE};
    block.set(3, text);
    block.set(17, number);
    block.set(10, text.clone());
    // Rows are numbered as they came: the first record's row is row 0.
    assertEquals(1, block.parts());
    assertArrayEquals(HexFormat.of().parseHex(GOLDEN), block.part(0));
    final byte[][] stored = {HexFormat.of().parseHex(GOLDEN)};
    assertArrayEquals(text, lookup(stored, 2, 3));
    assertArrayEquals(text, lookup(stored, 2, 10));
    assertArrayEquals(number, lookup(stored, 2, 17));
    for (final int absent : new int[] {0, 2, 4, 9, 11, 16, 18, 1023}) {
      assertNull(lookup(stored, 2, absent));
    }
    assertArrayEquals(stored[0], load(stored, 2).part(0));
  }

  @Test
  void residualsAndRowsAcrossPartsAreFrozen() {
    final ChangeLogFlagBlock block = new ChangeLogFlagBlock(6000);
    final byte[] row = new byte[6001];
    row[0] = OTHER;
    row[1] = ChangeLogSlab.UNREPRESENTABLE;
    row[6000] = ChangeLogSlab.NON_DOUBLE;
    block.set(0, row);
    block.set(1, row);
    block.set(1023, row);
    // stride 511, residuals 0 -510 1 over base -510: 510 0 511 in 9 bits, one row, no row numbers.
    assertArrayEquals(HexFormat.of().parseHex("0301fb07ff0309fe01fc07"), block.part(0));
    assertEquals(3, block.parts(), "18,001 bits take 2,251 bytes and two parts");
    final byte[] first = new byte[2048];
    first[0] = 1;
    assertArrayEquals(first, block.part(1));
    final byte[] second = new byte[203];
    second[201] = (byte) 0x80; // bit 17,999: the last of column 5,999
    second[202] = 1; // bit 18,000: not an object
    assertArrayEquals(second, block.part(2));
  }

  /** Fields 1 to 7 of the largest residuals and row numbers a record count allows. */
  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void everyLegalIndexFitsItsSlot(final boolean gapFirst) {
    final byte[][] rows = new byte[ChangeLogFlagBlock.RECORDS][];
    for (int i = 0; i < rows.length; i++) {
      rows[i] = new byte[101];
      rows[i][0] = OTHER;
      for (int bit = 0; bit < 10; bit++) {
        rows[i][1 + bit] = (byte) ((i >>> bit & 1) << 1);
      }
    }
    int largest = 0;
    for (int records = 1; records <= ChangeLogFlagBlock.RECORDS; records++) {
      final ChangeLogFlagBlock block = new ChangeLogFlagBlock(100);
      for (int i = 0; i < records; i++) {
        final boolean lone = i == 0 && gapFirst || i == records - 1 && !gapFirst;
        final int offset = gapFirst
            ? lone
                ? 0
                : ChangeLogFlagBlock.RECORDS - records + i
            : lone
                ? ChangeLogFlagBlock.RECORDS - 1
                : i;
        block.set(offset, rows[i]);
      }
      final byte[] index = block.part(0);
      largest = Math.max(largest, index.length);
      assertTrue(index.length <= ChangeLogStorage.CHUNK_BYTES, records + " records: " + index.length);
      assertEquals(records, load(parts(block), 100).records());
    }
    assertTrue(largest > 2000, "the search must reach the boundary it is about: " + largest);
  }

  @ParameterizedTest
  @CsvSource({"1,1,1", "2,1,1", "5461,2048,1", "5462,2049,2", "65535,24576,12"})
  void rowSizesFollowTheColumns(final int columns, final int bytes, final int parts) {
    assertEquals(bytes, ChangeLogFlagBlock.rowBytes(columns));
    assertEquals(parts, ChangeLogFlagBlock.rowParts(columns));
  }

  @Test
  void rowsStayInsideUntilTheSlotIsFull() {
    // One record: 5 bytes of fields 1 to 5, then its row. 5,448 columns make 2,044 bytes.
    for (int columns = 5440; columns < 5456; columns++) {
      final ChangeLogFlagBlock block = new ChangeLogFlagBlock(columns);
      final byte[] row = new byte[columns + 1];
      row[0] = OTHER;
      block.set(5, row);
      final int whole = 5 + ChangeLogFlagBlock.rowBytes(columns);
      assertEquals(whole <= 2048
          ? 1
          : 2, block.parts(), columns + " columns");
      assertEquals(whole <= 2048
          ? whole
          : 5, block.part(0).length);
      assertArrayEquals(row, lookup(parts(block), columns, 5));
    }
  }

  @Test
  void unexceptionalRowsAndForeignOffsetsAreRefusedByTheWriter() {
    final ChangeLogFlagBlock block = new ChangeLogFlagBlock(2);
    assertThrows(IllegalArgumentException.class, () -> block.set(0, new byte[] {OBJECT, 0, 0}));
    assertThrows(IllegalArgumentException.class, () -> block.set(0, new byte[] {OTHER, 0}));
    assertThrows(IllegalArgumentException.class, () -> block.set(0, new byte[] {3, 2, 0}));
    assertThrows(IllegalArgumentException.class, () -> block.set(0, new byte[] {OBJECT, 1, 0}));
    assertThrows(IllegalArgumentException.class, () -> block.set(0, new byte[] {OBJECT, 16, 0}));
    assertThrows(IllegalArgumentException.class, () -> block.set(-1, null));
    assertThrows(IllegalArgumentException.class, () -> block.set(1024, null));
    assertEquals(0, block.records());
    assertEquals(0, block.parts());
  }

  /** Damage a lookup of record 17 refuses. Each image is the golden block with one field changed. */
  @ParameterizedTest
  @ValueSource(strings = {"", "00020607000401" + "70", // no records
      "81080206070004" + "0170", // 1,025 records
      "03000607000401" + "70", // no rows
      "03040607000401" + "70", // more rows than records
      "0302068008000401" + "70", // stride 1,024
      "030206070b0401" + "70", // width 11
      "8300020607000401" + "70", // non-canonical count
      "03020607000401", // a byte short
      "0302060700040170" + "00", // a byte long
      "0301060700" + "04" + "01", // one row needs no row numbers
      "03030607" + "00" + "3f" + "017002"}) // row number 3 of 3
  void lookupsRefuseDamagedIndexes(final String image) {
    final byte[] bytes = HexFormat.of().parseHex(image);
    assertThrows(IllegalStateException.class, () -> lookup(new byte[][] {bytes}, 2, 17));
    assertThrows(IllegalStateException.class, () -> load(new byte[][] {bytes}, 2));
  }

  /** Offsets outside the block: base -1 for the first record, base 1,010 for the last. */
  @ParameterizedTest
  @CsvSource({"03020107000401" + "70,0", "0302e40f07000401" + "70,1023"})
  void lookupsRefuseOffsetsOutsideTheBlock(final String image, final int offset) {
    final byte[] bytes = HexFormat.of().parseHex(image);
    assertThrows(IllegalStateException.class, () -> lookup(new byte[][] {bytes}, 2, offset));
    assertThrows(IllegalStateException.class, () -> load(new byte[][] {bytes}, 2));
  }

  /** Damage only a reader of the whole block can see. */
  @ParameterizedTest
  @ValueSource(strings = {"03020600000401" + "70", // stride 0: three records at one offset
      "03020607000001" + "70", // row 1 unused
      "03020607000c01" + "70", // unused bit 3 of the row numbers
      "03020607000401" + "f0", // unused bit 7 of row 1
      "03020607000400" + "70", // row 0 has no flag
      "03020607000401" + "01"}) // both rows equal
  void writersRefuseDamagedBlocks(final String image) {
    final byte[] bytes = HexFormat.of().parseHex(image);
    assertThrows(IllegalStateException.class, () -> load(new byte[][] {bytes}, 2));
  }

  @Test
  void missingAndShortenedRowPartsAreRefused() {
    final ChangeLogFlagBlock block = new ChangeLogFlagBlock(6000);
    final byte[] row = new byte[6001];
    row[0] = OTHER;
    block.set(1, row);
    final byte[][] stored = parts(block);
    assertEquals(3, stored.length);
    for (int part = 1; part < 3; part++) {
      final byte[][] missing = stored.clone();
      missing[part] = null;
      assertThrows(IllegalStateException.class, () -> load(missing, 6000));
      final byte[][] shortened = stored.clone();
      shortened[part] = Arrays.copyOf(stored[part], stored[part].length - 1);
      assertThrows(IllegalStateException.class, () -> load(shortened, 6000));
      final byte[][] extended = stored.clone();
      extended[part] = Arrays.copyOf(stored[part], stored[part].length + 1);
      assertThrows(IllegalStateException.class, () -> load(extended, 6000));
    }
  }
}
