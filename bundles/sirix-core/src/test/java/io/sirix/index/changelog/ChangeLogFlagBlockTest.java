package io.sirix.index.changelog;

import io.sirix.spec.Verifies;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.Arrays;
import java.util.HexFormat;
import java.util.Random;

import static io.sirix.index.changelog.ChangeLogFlagBlockPropertyTest.changes;
import static io.sirix.index.changelog.ChangeLogFlagBlockPropertyTest.load;
import static io.sirix.index.changelog.ChangeLogFlagBlockPropertyTest.lookup;
import static io.sirix.index.changelog.ChangeLogFlagBlockPropertyTest.parts;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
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
  private static final String GOLDEN = "030206070004" + "0100" + "7000";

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
    assertEquals(3, block.parts(), "18,003 bits take 2,251 bytes and two parts");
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
        final boolean lone = (i == 0 && gapFirst) || (i == records - 1 && !gapFirst);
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
  @CsvSource({"1,1,1", "2,2,1", "5460,2048,1", "5461,2049,2", "65535,24576,12"})
  void rowSizesFollowTheColumns(final int columns, final int bytes, final int parts) {
    assertEquals(bytes, ChangeLogFlagBlock.rowBytes(columns));
    assertEquals(parts, ChangeLogFlagBlock.rowParts(columns));
  }

  @Test
  void rowsStayInsideUntilTheSlotIsFull() {
    // One record: 5 bytes of fields 1 to 5, then its row. The boundary lies at 5,447 columns.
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

  /** Fixed seeds of the property, for runs that must repeat exactly. */
  @ParameterizedTest
  @CsvSource({"1,1,3,40", "2,8,12,300", "3,8,60,1024", "4,33,2,700", "5,17,60,512", "6,2500,6,12", "7,9000,4,12",
      "8,5460,3,20", "9,65535,2,3"})
  void fixedSequencesOfChangesReadBack(final int seed, final int columns, final int distinct, final int size) {
    changes(new Random(seed), columns, distinct, size);
  }

  @Test
  void unexceptionalRowsAndForeignOffsetsAreRefusedByTheWriter() {
    final ChangeLogFlagBlock block = new ChangeLogFlagBlock(2);
    assertThrows(IllegalArgumentException.class, () -> block.set(0, new byte[] {OBJECT, 0, 0}));
    assertThrows(IllegalArgumentException.class, () -> block.set(0, new byte[] {OTHER, 0}));
    assertThrows(IllegalArgumentException.class, () -> block.set(0, new byte[] {3, 2, 0}));
    assertThrows(IllegalArgumentException.class, () -> block.set(0, new byte[] {OBJECT, 1, 0}));
    assertThrows(IllegalArgumentException.class, () -> block.set(0, new byte[] {OBJECT, 16, 0}));
    assertThrows(IllegalArgumentException.class, () -> block.set(0, new byte[] {OBJECT, 2, 1}));
    assertThrows(IllegalArgumentException.class, () -> block.set(-1, null));
    assertThrows(IllegalArgumentException.class, () -> block.set(1024, null));
    assertEquals(0, block.records());
    assertEquals(0, block.parts());
  }

  /** Damage a lookup of record 17 refuses. Each image is the golden block with one field changed. */
  @ParameterizedTest
  @ValueSource(strings = {"", "000206070004" + "01007000", // no records
      "8108020607000400" + "01007000", // 1,025 records
      "030006070004" + "01007000", // no rows
      "030406070004" + "01007000", // more rows than records
      "03020680080004" + "01007000", // stride 1,024
      "0101" + "06" + "8008" + "00" + "7000", // stride 1,024 with one record
      "0301" + "ff0f" + "ff07" + "0a" + "00300010" + "7000", // base -1,024
      "030206070b04" + "01007000", // width 11
      "83000206070004" + "01007000", // non-canonical count
      "030206070004" + "010070", // a byte short
      "030206070004" + "0100700000", // a byte long
      "0302060700", // ends behind the header
      "03020607", // ends inside the header
      "030106070004" + "0100", // one row needs no row numbers
      "03030607003f" + "010070000200"}) // row number 3 of 3
  void lookupsRefuseDamagedIndexes(final String image) {
    final byte[] bytes = HexFormat.of().parseHex(image);
    assertThrows(IllegalStateException.class, () -> lookup(new byte[][] {bytes}, 2, 17));
    assertThrows(IllegalStateException.class, () -> load(new byte[][] {bytes}, 2));
  }

  /** Offsets outside the block: base -1 for the first record, base 1,010 for the last. */
  @ParameterizedTest
  @CsvSource({"030201070004" + "01007000,0", "0302e40f070004" + "01007000,1023"})
  void lookupsRefuseOffsetsOutsideTheBlock(final String image, final int offset) {
    final byte[] bytes = HexFormat.of().parseHex(image);
    assertThrows(IllegalStateException.class, () -> lookup(new byte[][] {bytes}, 2, offset));
    assertThrows(IllegalStateException.class, () -> load(new byte[][] {bytes}, 2));
  }

  /** A reader takes any stride; the writer always stores the same one. */
  @Test
  void residualsOfAnotherStrideReadBack() {
    final byte[][] stored = {HexFormat.of().parseHex("0302060602" + "2404" + "01007000")};
    for (final int offset : new int[] {3, 10, 17}) {
      assertArrayEquals(lookup(new byte[][] {HexFormat.of().parseHex(GOLDEN)}, 2, offset), lookup(stored, 2, offset));
    }
    assertEquals(3, load(stored, 2).records());
  }

  /** Damage only a reader of the whole block can see. */
  @ParameterizedTest
  @ValueSource(strings = {"0302060602" + "6404" + "01007000", // unused bit 6 of the residuals
      "030206000004" + "01007000", // stride 0: three records at one offset
      "030206070000" + "01007000", // row 1 unused
      "03020607000c" + "01007000", // unused bit 3 of the row numbers
      "030206070004" + "01007002", // unused bit 9 of row 1
      "030206070004" + "0100b000", // kind 2 of row 1
      "030206070004" + "00007000", // row 0 has no flag
      "030206070004" + "01000100"}) // both rows equal
  void writersRefuseDamagedBlocks(final String image) {
    final byte[] bytes = HexFormat.of().parseHex(image);
    assertThrows(IllegalStateException.class, () -> load(new byte[][] {bytes}, 2));
  }

  /** One block object serves one stored block after the other, whatever they held. */
  @Test
  void aReusedBlockForgetsTheBlockBefore() {
    final int columns = 6000;
    final byte[][] rows = new byte[4][columns + 1];
    for (int i = 0; i < rows.length; i++) {
      rows[i][0] = OTHER;
      rows[i][1 + i] = ChangeLogSlab.NON_DOUBLE;
    }
    final ChangeLogFlagBlock one = new ChangeLogFlagBlock(columns);
    one.set(0, rows[0]);
    one.set(1, rows[1]);
    one.set(2, rows[2]);
    final ChangeLogFlagBlock two = new ChangeLogFlagBlock(columns);
    two.set(7, rows[3]);
    final ChangeLogFlagBlock block = new ChangeLogFlagBlock(columns);
    load(block, parts(one));
    load(block, parts(two));
    assertEquals(1, block.records());
    assertEquals(1 + 2, block.storedParts());
    assertArrayEquals(rows[3], block.row(7));
    block.set(7, rows[0]);
    assertTrue(block.changed(1), "row 0 differs from the one this block had");
    block.set(7, rows[3]);
    for (int part = 0; part < 3; part++) {
      assertFalse(block.changed(part), "part " + part);
    }
  }

  /** Rows that move out of part 0 are written, whether or not they changed. */
  @Test
  void rowsThatLeaveTheFirstPartAreChangedParts() {
    final int columns = 2500; // 938 bytes a row: two fit, three do not
    final byte[][] rows = new byte[3][columns + 1];
    final ChangeLogFlagBlock block = new ChangeLogFlagBlock(columns);
    for (int i = 0; i < rows.length; i++) {
      rows[i][0] = OBJECT;
      rows[i][columns - i] = ChangeLogSlab.NON_INTEGRAL;
    }
    block.set(0, rows[0]);
    block.set(1, rows[1]);
    assertEquals(1, block.parts());
    final ChangeLogFlagBlock grown = load(parts(block), columns);
    grown.set(2, rows[2]);
    assertEquals(4, grown.parts());
    for (int part = 0; part < 4; part++) {
      assertTrue(grown.changed(part), "part " + part);
    }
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
