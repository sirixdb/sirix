package io.sirix.index.changelog;

import com.sun.management.ThreadMXBean;
import io.sirix.page.pax.HeapBits;
import io.sirix.page.pax.VarInt;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.lang.foreign.MemorySegment;
import java.lang.management.ManagementFactory;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.Random;

import static io.sirix.index.changelog.ChangeLogFlagBlockPropertyTest.changes;
import static io.sirix.index.changelog.ChangeLogFlagBlockPropertyTest.load;
import static io.sirix.index.changelog.ChangeLogFlagBlockPropertyTest.lookup;
import static io.sirix.index.changelog.ChangeLogFlagBlockPropertyTest.packed;
import static io.sirix.index.changelog.ChangeLogFlagBlockPropertyTest.part;
import static io.sirix.index.changelog.ChangeLogFlagBlockPropertyTest.parts;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** FMT-238: frozen bytes, limits and damaged bytes of a flag block. */
@Verifies("FMT-238")
final class ChangeLogFlagBlockTest {
  private static final byte OBJECT = 1;
  private static final byte OTHER = 2;
  /**
   * Written out from the table in FMT-238: 3 records, 2 rows, base 3, stride 7, width 0, rows 0 0 1.
   */
  private static final String GOLDEN = "030206070004" + "0100" + "7000";

  @Test
  void bytesAreFrozen() {
    final ChangeLogFlagBlock block = new ChangeLogFlagBlock(2);
    final byte[] text = {OBJECT, ChangeLogSlab.UNREPRESENTABLE, 0};
    final byte[] number = {OTHER, 0, ChangeLogSlab.NON_INTEGRAL | ChangeLogSlab.NON_DOUBLE};
    block.set(3, packed(text));
    block.set(17, packed(number));
    block.set(10, packed(text.clone()));
    // Rows are numbered as they came: the first record's row is row 0.
    assertEquals(1, block.parts());
    assertArrayEquals(HexFormat.of().parseHex(GOLDEN), part(block, 0));
    final byte[][] stored = {HexFormat.of().parseHex(GOLDEN)};
    assertArrayEquals(text, lookup(stored, 2, 3));
    assertArrayEquals(text, lookup(stored, 2, 10));
    assertArrayEquals(number, lookup(stored, 2, 17));
    for (final int absent : new int[] {0, 2, 4, 9, 11, 16, 18, 1023}) {
      assertNull(lookup(stored, 2, absent));
    }
    assertArrayEquals(stored[0], part(load(stored, 2), 0));
  }

  @Test
  void residualsAndRowsAcrossPartsAreFrozen() {
    final ChangeLogFlagBlock block = new ChangeLogFlagBlock(6000);
    final byte[] row = new byte[6001];
    row[0] = OTHER;
    row[1] = ChangeLogSlab.UNREPRESENTABLE;
    row[6000] = ChangeLogSlab.NON_DOUBLE;
    block.set(0, packed(row));
    block.set(1, packed(row));
    block.set(1023, packed(row));
    // stride 511, residuals 0 -510 1 over base -510: 510 0 511 in 9 bits, one row, no row numbers.
    assertArrayEquals(HexFormat.of().parseHex("0301fb07ff0309fe01fc07"), part(block, 0));
    assertEquals(3, block.parts(), "18,003 bits take 2,251 bytes and two parts");
    final byte[] first = new byte[2048];
    first[0] = 1;
    assertArrayEquals(first, part(block, 1));
    final byte[] second = new byte[203];
    second[201] = (byte) 0x80; // bit 17,999: the last of column 5,999
    second[202] = 1; // bit 18,000: not an object
    assertArrayEquals(second, part(block, 2));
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
        block.set(offset, packed(rows[i]));
      }
      final byte[] index = part(block, 0);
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
      block.set(5, packed(row));
      final int whole = 5 + ChangeLogFlagBlock.rowBytes(columns);
      assertEquals(whole <= 2048
          ? 1
          : 2, block.parts(), columns + " columns");
      assertEquals(whole <= 2048
          ? whole
          : 5, part(block, 0).length);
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
    final var packedValue = packed(new byte[] {OBJECT, 0, 0});
    assertThrows(IllegalArgumentException.class, () -> block.set(0, packedValue));
    assertThrows(IllegalArgumentException.class, () -> block.set(0, new byte[] {1}));
    assertThrows(IllegalArgumentException.class, () -> block.set(0, new byte[] {1, 0, 0}));
    assertThrows(IllegalArgumentException.class, () -> block.set(0, new byte[] {(byte) 0x80, 0}), "kind 2");
    assertThrows(IllegalArgumentException.class, () -> block.set(0, new byte[] {1, 1}), "kind 4");
    assertThrows(IllegalArgumentException.class, () -> block.set(0, new byte[] {1, 2}), "an unused bit");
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
  @ValueSource(strings = {"030201070004" + "01007000", "0302e40f070004" + "01007000"})
  void writersRefuseOffsetsOutsideTheBlock(final String image) {
    final byte[] bytes = HexFormat.of().parseHex(image);
    assertThrows(IllegalStateException.class, () -> load(new byte[][] {bytes}, 2));
  }

  /** The same with residuals of two bits, so that a lookup has to look at the record. */
  @ParameterizedTest
  @CsvSource({"0302010602" + "2404" + "01007000,0", "0302e40f0602" + "2404" + "01007000,1023"})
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
      "030206070004" + "00007000"}) // row 0 has no flag
  void writersRefuseDamagedBlocks(final String image) {
    final byte[] bytes = HexFormat.of().parseHex(image);
    assertThrows(IllegalStateException.class, () -> load(new byte[][] {bytes}, 2));
  }

  /** Rows of eight bytes, 32 to a part: 300 rows leave part 0 and take ten parts. */
  @Test
  void rowsShareParts() {
    final int columns = 20;
    assertEquals(32, ChangeLogFlagBlock.rowsPerPart(columns));
    final ChangeLogFlagBlock block = new ChangeLogFlagBlock(columns);
    final byte[][] rows = new byte[301][];
    for (int i = 0; i < rows.length; i++) {
      rows[i] = numbered(columns, i + 1);
    }
    for (int i = 0; i < 300; i++) {
      block.set(i, packed(rows[i]));
    }
    final byte[][] stored = parts(block);
    assertEquals(11, stored.length);
    assertEquals(256, stored[9].length);
    assertEquals(96, stored[10].length);
    assertArrayEquals(packed(rows[32]), Arrays.copyOf(stored[2], 8));
    // Replacing a row that one record uses rewrites the part it lies in, and nothing else.
    final int[] reads = new int[1];
    final ChangeLogFlagBlock changed = counting(stored, columns, reads);
    changed.set(70, packed(rows[300]));
    assertChangedParts(changed, 11, 3);
    assertEquals(1, reads[0], "only the part of the row is read");
    assertArrayEquals(rows[300], lookup(parts(changed), columns, 70));
    // Removing a record moves the last row into its place.
    reads[0] = 0;
    final ChangeLogFlagBlock removed = counting(stored, columns, reads);
    removed.set(70, null);
    assertChangedParts(removed, 11, 0, 3, 10);
    assertEquals(2, reads[0]);
    assertArrayEquals(rows[299], lookup(parts(removed), columns, 299));
    // A flag set nobody has read is stored again; one that was read is used.
    final ChangeLogFlagBlock equal = counting(stored, columns, reads);
    equal.set(500, packed(rows[0]));
    equal.set(501, packed(rows[0]));
    assertChangedParts(equal, 11, 0, 10);
    assertArrayEquals(rows[0], lookup(parts(equal), columns, 500));
    assertArrayEquals(rows[0], lookup(parts(equal), columns, 501));
    assertEquals(104, part(equal, 10).length, "one more row for two records");
  }

  /**
   * FMT-238: changing the flags of one record allocates what the parts of its row hold and nothing in
   * proportion to the block. 1,024 records with 1,024 rows of 25 bytes are the worst block of this
   * width.
   */
  @Test
  void oneChangedRecordAllocatesNoMoreThanItsPart() {
    final int columns = 64;
    final ChangeLogFlagBlock full = new ChangeLogFlagBlock(columns);
    for (int i = 0; i < ChangeLogFlagBlock.RECORDS; i++) {
      full.set(i, packed(numbered(columns, i + 1)));
    }
    final byte[][] stored = parts(full);
    final MemorySegment index = ChangeLogTestData.nativeCopy(stored[0]);
    final ChangeLogFlagBlock block = new ChangeLogFlagBlock(columns);
    final byte[] slot = new byte[ChangeLogStorage.CHUNK_BYTES];
    final byte[] row = packed(numbered(columns, 5000));
    final ThreadMXBean threads = (ThreadMXBean) ManagementFactory.getThreadMXBean();
    long allocated = Long.MAX_VALUE;
    int written = 0;
    for (int round = 0; round < 200; round++) { // the first rounds load classes
      final long before = threads.getCurrentThreadAllocatedBytes();
      block.loadIndex(index);
      block.loadRows((part, _) -> stored[part].clone());
      block.set(700, row);
      written = 0;
      for (int part = 0, parts = block.parts(); part < parts; part++) {
        if (block.changed(part)) {
          block.part(part, slot);
          written++;
        }
      }
      allocated = Math.min(allocated, threads.getCurrentThreadAllocatedBytes() - before);
    }
    assertEquals(1, written);
    assertTrue(allocated <= 1024, allocated + " bytes for one changed row of 25 bytes");
  }

  /** The same flags again change nothing, whether the row lies in part 0 or outside. */
  @Test
  void equalFlagsKeepEveryByte() {
    for (final int count : new int[] {3, 300}) {
      final ChangeLogFlagBlock block = new ChangeLogFlagBlock(20);
      for (int i = 0; i < count; i++) {
        block.set(i, packed(numbered(20, i + 1)));
      }
      final byte[][] stored = parts(block);
      final ChangeLogFlagBlock again = load(stored, 20);
      again.set(2, packed(numbered(20, 3)));
      assertChangedParts(again, stored.length);
      again.set(2, packed(numbered(20, 999)));
      again.set(2, packed(numbered(20, 3)));
      assertChangedParts(again, stored.length);
    }
  }

  /** Flags that several records have stay one row when one of the records gets them again. */
  @Test
  void equalFlagsStayShared() {
    for (final int count : new int[] {3, 300}) {
      final ChangeLogFlagBlock block = new ChangeLogFlagBlock(20);
      for (int i = 0; i < count; i++) {
        block.set(i, packed(numbered(20, i + 1)));
      }
      block.set(count, packed(numbered(20, 3)));
      final byte[][] stored = parts(block);
      final ChangeLogFlagBlock again = load(stored, 20);
      again.set(count, packed(numbered(20, 3)));
      assertChangedParts(again, stored.length);
    }
  }

  /** A record that gets the flags of another one gives its own row up, whichever row it shares. */
  @Test
  void aRecordJoinsTheFirstRow() {
    final ChangeLogFlagBlock block = new ChangeLogFlagBlock(20);
    for (int i = 0; i < 3; i++) {
      block.set(i, packed(numbered(20, i + 1)));
    }
    final ChangeLogFlagBlock joined = load(parts(block), 20);
    joined.set(1, packed(numbered(20, 1)));
    final byte[][] stored = parts(joined);
    assertEquals(2, stored[0][1], "rows");
    for (int i = 0; i < 3; i++) {
      assertArrayEquals(numbered(20, i == 1
          ? 1
          : i + 1), lookup(stored, 20, i));
    }
  }

  /** All 1,024 records of a block are exceptional; one of them changes, then one is removed. */
  @Test
  void aFullBlockChangesAndLosesRecords() {
    final ChangeLogFlagBlock block = new ChangeLogFlagBlock(20);
    for (int i = 0; i < ChangeLogFlagBlock.RECORDS; i++) {
      block.set(i, packed(numbered(20, i == 0
          ? 9
          : 1 + i % 2)));
    }
    final ChangeLogFlagBlock full = load(parts(block), 20);
    full.set(0, packed(numbered(20, 1)));
    full.set(5, null);
    assertEquals(ChangeLogFlagBlock.RECORDS - 1, full.records());
    final byte[][] stored = parts(full);
    for (int i = 0; i < ChangeLogFlagBlock.RECORDS; i++) {
      assertArrayEquals(i == 5
          ? null
          : numbered(20, 1 + i % 2), lookup(stored, 20, i), "record " + i);
    }
  }

  /** A row of three parts: a flag changes the part it lies in and no other. */
  @ParameterizedTest
  @CsvSource({"1,1", "7000,2", "11000,3"})
  void aFlagOfAWideRowChangesOnePart(final int column, final int part) {
    final int columns = 11_000;
    assertEquals(3, ChangeLogFlagBlock.rowParts(columns));
    final byte[] row = new byte[columns + 1];
    row[0] = OBJECT;
    row[1] = ChangeLogSlab.NON_DOUBLE;
    final ChangeLogFlagBlock block = new ChangeLogFlagBlock(columns);
    block.set(1, packed(row));
    final ChangeLogFlagBlock changed = load(parts(block), columns);
    row[column] |= ChangeLogSlab.UNREPRESENTABLE;
    changed.set(1, packed(row));
    assertChangedParts(changed, 4, part);
    assertArrayEquals(row, lookup(parts(changed), columns, 1));
  }

  /** A row that fills one part is handed on as it was read. */
  @Test
  void aRowOfOnePartIsNotCopied() {
    final int columns = 5_460;
    assertEquals(ChangeLogStorage.CHUNK_BYTES, ChangeLogFlagBlock.rowBytes(columns));
    final byte[] row = new byte[ChangeLogStorage.CHUNK_BYTES];
    assertSame(row, ChangeLogFlagBlock.readGroup((_, _) -> row, 0, 2, columns));
  }

  /**
   * A lookup looks at the records whose offset can match, not at others, which may even be damaged.
   */
  @Test
  void aLookupLooksOnlyWhereTheRecordCanBe() {
    final ChangeLogFlagBlock block = new ChangeLogFlagBlock(2);
    for (int i = 0; i < 100; i++) {
      block.set(i * 9 + (i & 1), packed(new byte[] {OBJECT, ChangeLogSlab.NON_DOUBLE, 0}));
    }
    final byte[] stored = part(block, 0);
    final int residuals = 5;
    assertEquals(1, stored[residuals - 1], "one bit a residual");
    // Another stride moves every record but the first ones, and most of them out of the block.
    final int stride = residuals - 2;
    assertEquals(9, stored[stride]);
    stored[stride] = 100;
    final ChangeLogFlagBlock.Index index = new ChangeLogFlagBlock.Index();
    index.reset(2);
    final MemorySegment part0 = ChangeLogTestData.nativeCopy(stored);
    assertEquals(0, index.locate(part0, 0, stored.length, 200));
    assertEquals(ChangeLogFlagBlock.ABSENT, index.locate(part0, 0, stored.length, 202));
    // The same with a base that puts the first record before the block: the second is at 51.
    final int base = residuals - 3;
    assertEquals(0, stored[base]);
    final byte[] moved = stored.clone();
    moved[base] = (byte) VarInt.zigZagEncode(-50);
    assertEquals(ChangeLogFlagBlock.ABSENT, index.locate(ChangeLogTestData.nativeCopy(moved), 0, moved.length, 50));
    assertThrows(IllegalStateException.class, () -> load(new byte[][] {stored}, 2));
  }

  /** Three rows take two bits a number, which leaves room for a fourth that does not exist. */
  @Test
  void aNumberBehindTheLastRowIsRefused() {
    final ChangeLogFlagBlock block = new ChangeLogFlagBlock(2);
    for (int i = 0; i < 3; i++) {
      block.set(i, packed(numbered(2, i + 1)));
    }
    final byte[][] stored = parts(block);
    final int numbers = stored[0].length - 3 * ChangeLogFlagBlock.rowBytes(2) - 1;
    assertEquals(0b10_01_00, stored[0][numbers]);
    stored[0][numbers] = 0b11_01_00;
    final ChangeLogFlagBlock.Index index = new ChangeLogFlagBlock.Index();
    index.reset(2);
    final MemorySegment part0 = ChangeLogTestData.nativeCopy(stored[0]);
    assertEquals(1, index.locate(part0, 0, stored[0].length, 1));
    assertThrows(IllegalStateException.class, () -> index.locate(part0, 0, stored[0].length, 2));
    assertThrows(IllegalStateException.class, () -> load(stored, 2));
  }

  /** Every row is used, so that only the number itself tells that the block is damaged. */
  @Test
  void aNumberBehindTheLastRowIsRefusedIfAllRowsAreUsed() {
    final ChangeLogFlagBlock block = new ChangeLogFlagBlock(2);
    for (int i = 0; i < 4; i++) {
      block.set(i, packed(numbered(2, Math.min(i, 2) + 1)));
    }
    final byte[][] stored = parts(block);
    final int numbers = stored[0].length - 3 * ChangeLogFlagBlock.rowBytes(2) - 1;
    assertEquals(0b10_10_01_00, stored[0][numbers] & 0xff);
    stored[0][numbers] = (byte) 0b11_10_01_00;
    assertThrows(IllegalStateException.class, () -> load(stored, 2));
  }

  /** The first part takes a slot to the last byte before its rows get parts of their own. */
  @Test
  void aFirstPartMayFillItsSlot() {
    final int columns = 5_447;
    final byte[] row = packed(numbered(columns, 1));
    final ChangeLogFlagBlock block = new ChangeLogFlagBlock(columns);
    block.set(0, row);
    final byte[][] stored = parts(block);
    assertEquals(1, stored.length);
    assertEquals(ChangeLogStorage.CHUNK_BYTES, stored[0].length);
    final ChangeLogFlagBlock loaded = load(stored, columns);
    loaded.set(0, row.clone());
    assertFalse(loaded.changed(0));
    assertArrayEquals(stored[0], part(loaded, 0));
  }

  /** Lanes wider than any block needs can take the index past a slot. No writer stores that. */
  @Test
  void anIndexLongerThanASlotIsRefused() {
    final int records = ChangeLogFlagBlock.RECORDS;
    final byte[] part = new byte[2 * ChangeLogStorage.CHUNK_BYTES];
    int at = VarInt.writeUnsigned(part, 0, records);
    at = VarInt.writeUnsigned(part, at, records);
    at = VarInt.writeSigned(part, at, 0);
    at = VarInt.writeUnsigned(part, at, 0);
    part[at++] = ChangeLogFlagBlock.SHIFT;
    final long[] numbers = new long[records];
    Arrays.setAll(numbers, i -> i);
    final int lane = records / Byte.SIZE * ChangeLogFlagBlock.SHIFT;
    HeapBits.pack(part, at, numbers, 0, records, 0L, ChangeLogFlagBlock.SHIFT);
    HeapBits.pack(part, at + lane, numbers, 0, records, 0L, ChangeLogFlagBlock.SHIFT);
    final byte[][] stored = {Arrays.copyOf(part, at + 2 * lane)};
    assertTrue(stored[0].length > ChangeLogStorage.CHUNK_BYTES);
    assertThrows(IllegalStateException.class, () -> load(stored, 64));
  }

  /** Rows go back into part 0 as soon as they fit, also equal ones. */
  @Test
  void rowsReturnToTheFirstPart() {
    final ChangeLogFlagBlock block = new ChangeLogFlagBlock(20);
    for (int i = 0; i < 300; i++) {
      block.set(i, packed(numbered(20, i + 1)));
    }
    final ChangeLogFlagBlock shrunk = load(parts(block), 20);
    shrunk.set(400, packed(numbered(20, 1)));
    for (int i = 200; i < 300; i++) {
      shrunk.set(i, null);
    }
    final byte[][] stored = parts(shrunk);
    assertEquals(1, stored.length);
    assertEquals(11, shrunk.storedParts());
    assertFalse(shrunk.storedRowsInside());
    final ChangeLogFlagBlock last = load(stored, 20);
    assertTrue(last.storedRowsInside());
    assertEquals(201, last.records());
    for (int i = 0; i < 200; i++) {
      assertArrayEquals(numbered(20, i + 1), lookup(stored, 20, i));
    }
    assertArrayEquals(numbered(20, 1), lookup(stored, 20, 400));
  }

  /** The flags of an object whose number in base 4 is spread over the columns. */
  private static byte[] numbered(final int columns, final int number) {
    final byte[] row = new byte[columns + 1];
    row[0] = OBJECT;
    for (int column = 1, rest = number; rest != 0; column++, rest >>>= 2) {
      row[column] = (byte) ((rest & 3) << 1);
    }
    return row;
  }

  private static ChangeLogFlagBlock counting(final byte[][] stored, final int columns, final int[] reads) {
    final ChangeLogFlagBlock block = new ChangeLogFlagBlock(columns);
    block.loadIndex(ChangeLogTestData.nativeCopy(stored[0]));
    block.loadRows((part, _) -> {
      reads[0]++;
      return stored[part];
    });
    return block;
  }

  private static void assertChangedParts(final ChangeLogFlagBlock block, final int parts, final int... changed) {
    assertEquals(parts, block.parts());
    for (int part = 0; part < parts; part++) {
      assertEquals(Arrays.binarySearch(changed, part) >= 0, block.changed(part), "part " + part);
    }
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
    one.set(0, packed(rows[0]));
    one.set(1, packed(rows[1]));
    one.set(2, packed(rows[2]));
    final ChangeLogFlagBlock two = new ChangeLogFlagBlock(columns);
    two.set(7, packed(rows[3]));
    final ChangeLogFlagBlock block = new ChangeLogFlagBlock(columns);
    load(block, parts(one));
    load(block, parts(two));
    assertEquals(1, block.records());
    assertEquals(1 + 2, block.storedParts());
    assertArrayEquals(rows[3], lookup(parts(block), columns, 7));
    block.set(7, packed(rows[0]));
    assertTrue(block.changed(1), "row 0 differs from the one this block had");
    block.set(7, packed(rows[3]));
    for (int part = 0; part < 3; part++) {
      assertFalse(block.changed(part), "part " + part);
    }
    block.set(8, packed(rows[2]));
    load(block, parts(one));
    assertChangedParts(block, 7);
    for (int recordIndex = 0; recordIndex < 3; recordIndex++) {
      assertArrayEquals(rows[recordIndex], lookup(parts(block), columns, recordIndex));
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
    block.set(0, packed(rows[0]));
    block.set(1, packed(rows[1]));
    assertEquals(1, block.parts());
    final ChangeLogFlagBlock grown = load(parts(block), columns);
    grown.set(2, packed(rows[2]));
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
    block.set(1, packed(row));
    final byte[][] stored = parts(block);
    assertEquals(3, stored.length);
    for (int part = 1; part < 3; part++) {
      final byte[][] missing = stored.clone();
      missing[part] = null;
      refusesToRead(missing, packed(row));
      final byte[][] shortened = stored.clone();
      shortened[part] = Arrays.copyOf(stored[part], stored[part].length - 1);
      refusesToRead(shortened, packed(row));
      final byte[][] extended = stored.clone();
      extended[part] = Arrays.copyOf(stored[part], stored[part].length + 1);
      refusesToRead(extended, packed(row));
    }
  }

  private static void refusesToRead(final byte[][] stored, final byte[] row) {
    assertThrows(IllegalStateException.class, () -> lookup(stored, 6000, 1));
    final ChangeLogFlagBlock block = load(stored, 6000);
    assertThrows(IllegalStateException.class, () -> block.set(1, row));
  }

  /** What a writer refuses in a row outside part 0 it reads. */
  @ParameterizedTest
  @CsvSource({"0,0", "2250,2", "2250,8"}) // no flag at all, kind 2, an unused bit
  void damagedRowsOutsideTheFirstPartAreRefused(final int at, final int value) {
    final ChangeLogFlagBlock block = new ChangeLogFlagBlock(6000);
    final byte[] row = new byte[6001];
    row[0] = OBJECT;
    row[1] = ChangeLogSlab.NON_DOUBLE;
    block.set(1, packed(row));
    final byte[][] stored = parts(block);
    stored[at / 2048 + 1][at % 2048] = (byte) value;
    final ChangeLogFlagBlock damaged = load(stored, 6000);
    final var packedValue = packed(row);
    assertThrows(IllegalStateException.class, () -> damaged.set(1, packedValue));
  }
}
