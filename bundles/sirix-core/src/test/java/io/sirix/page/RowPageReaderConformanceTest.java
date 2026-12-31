/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page;

import io.sirix.access.trx.node.json.objectvalue.PrimitiveNumberValue;
import io.sirix.exception.SirixIOException;
import io.sirix.index.IndexType;
import io.sirix.node.Bytes;
import io.sirix.node.NodeKind;
import io.sirix.node.interfaces.FlyweightNode;
import io.sirix.page.row.RowFormDiagnostics;
import io.sirix.page.row.RowFrames;
import io.sirix.page.row.RowPage;
import io.sirix.page.row.RowPageDecoder;
import io.sirix.page.row.RowPageEncoder;
import io.sirix.page.row.RowPageOpener;
import io.sirix.page.row.RowRecord;
import io.sirix.page.row.RowRecordFixture;
import io.sirix.page.row.ShapeAppender;
import io.sirix.page.row.ShapeTable;
import io.sirix.spec.Verifies;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.lang.foreign.MemorySegment;
import java.lang.foreign.ValueLayout;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Random;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** FMT-272, rules 2 to 5: the states of a slot, opening, shapes that are not known, and the lookup. */
@Verifies("FMT-272")
final class RowPageReaderConformanceTest {

  /** A page that nobody has opened has no rows to give, and says so to who asks for them. */
  @Test
  void thePageHasItsRowsFromTheOpeningOn() {
    final ShapeAppender shapes = new ShapeAppender(ShapeTable.EMPTY);
    final KeyValueLeafPage page = RowPageReaderPropertyTest.read(image(0, objects(2, 2), shapes));
    try {
      final String message = String.valueOf(assertThrows(IllegalStateException.class, page::rows).getMessage());
      assertTrue(message.contains("cannot be used"), message);
      page.openRows(shapes.table());
      assertNotNull(page.rows());
    } finally {
      page.close();
    }
    final int front = 5; // the page kind and what a page of rows has in front of its body
    final byte[] body = image(0, objects(2, 2), shapes);
    final MemorySegment frame = RowFrames.allocate(RowPageOpener.frameBytes(body.length));
    MemorySegment.copy(body, front, frame, ValueLayout.JAVA_BYTE, 0, body.length - front);
    final RowLeaf leaf = new RowLeaf(frame, body.length - front);
    assertNull(leaf.openRows());
    leaf.open(0, shapes.table(), Map.of(), false);
    assertSame(leaf.rows(0), leaf.openRows());
    leaf.close();
  }

  static byte[] image(final long pageKey, final List<RowRecordFixture> records, final ShapeAppender shapes) {
    final KeyValueLeafPage page = RowPageFixture.page(pageKey, 9, records);
    try {
      return RowPageRoundTrip.encode(RowPageFixture.CONFIG, page, shapes);
    } finally {
      page.close();
    }
  }

  /** Rows of an object and {@code fields} numbers, from slot 0 on. */
  static List<RowRecordFixture> objects(final int rows, final int fields) {
    final List<RowRecordFixture> records = new ArrayList<>();
    for (int row = 0; row < rows; row++) {
      final int root = row * (fields + 1);
      records.add(new RowRecordFixture(root, 24, new long[] {5_000_000, root + fields + 1, root - 1, fields == 0
          ? -1
          : root + 1, fields == 0
              ? -1
              : root + fields}, fields, fields, -1, -1, -1, 1, null));
      for (int field = 1; field <= fields; field++) {
        records.add(new RowRecordFixture(root + field, 49, new long[] {root, field == fields
            ? -1
            : root + field + 1, field == 1
                ? -1
                : root + field - 1, -1, -1}, 0, 0, field, field, -1, 1, RowRecordFixture.number(2,
                (long) row * field)));
      }
    }
    return records;
  }

  private static String refusal(final KeyValueLeafPage page, final ShapeTable table) {
    return String.valueOf(assertThrows(SirixIOException.class, () -> page.openRows(table)).getMessage());
  }

  /** Whoever asks for the slotted form gets a page like any other: its header has the records and the end of its heap. */
  @Test
  void aPageThatIsPutIntoSlotsSaysHowManyRecordsItHas() {
    for (int seed = 0; seed < 20; seed++) {
      final List<RowRecordFixture> records = RowPageFixture.random(new Random(seed), 3);
      final ShapeAppender shapes = new ShapeAppender(ShapeTable.EMPTY);
      try (final KeyValueLeafPage slotted = RowPageFixture.page(3, 1, records);
          final KeyValueLeafPage page = RowPageReaderPropertyTest.open(
              RowPageRoundTrip.encode(RowPageFixture.CONFIG, slotted, shapes), shapes.table())) {
        final MemorySegment frame = page.getSlottedPage();
        assertEquals(records.size(), PageLayout.getPopulatedCount(frame));
        assertEquals(records.size(), page.getCachedPopulatedCount());
        assertEquals(PageLayout.getHeapEnd(slotted.getSlottedPage()), PageLayout.getHeapEnd(frame));
        assertEquals(PageLayout.getHeapUsed(slotted.getSlottedPage()), PageLayout.getHeapUsed(frame));
      }
    }
  }

  @Test
  void aSlotIsARowAMarkerAnOverflowPageOrNothing() {
    final long[] links = {4, -1, -1, -1, -1};
    final List<RowRecordFixture> records = List.of(RowRecordFixture.removed(1),
        new RowRecordFixture(4, 24, new long[] {90, -1, -1, 5, 6}, 2, 2, -1, -1, -1, 1, null),
        new RowRecordFixture(5, 50, links, 0, 0, 1, 1, -1, 1, new byte[] {2, 0}),
        new RowRecordFixture(6, 49, links, 0, 0, 1, 1, -1, 1, new byte[] {0x7F}));
    final KeyValueLeafPage slotted = RowPageFixture.page(0, 9, records);
    slotted.setPageReference(9, new PageReference().setKey(8_192)); // a whole record
    final ShapeAppender shapes = new ShapeAppender(ShapeTable.EMPTY);
    final byte[] image = RowPageRoundTrip.encode(RowPageFixture.CONFIG, slotted, shapes);
    final KeyValueLeafPage page = RowPageReaderPropertyTest.open(image, shapes.table());
    final RowPage rows = page.rows();
    final RowRecord reader = new RowRecord();
    assertEquals(24, reader.moveTo(rows, 4));
    assertEquals(RowRecord.REMOVED, reader.moveTo(rows, 1));
    assertEquals(NodeKind.DELETE.getId(), rows.kind(1));
    assertEquals(4, reader.nodeKey());
    for (final int slot : new int[] {5, 6}) {
      assertEquals(RowRecord.OVERFLOW, reader.moveTo(rows, slot));
      assertEquals(4, reader.nodeKey());
      assertTrue(rows.hasOverflowValue(slot));
      assertEquals(8L * slot + 512, page.getPageReference(slot).getKey());
    }
    // Slot 9 is in no row, and neither is 2, but one has an overflow page. The reader stays.
    for (final int slot : new int[] {0, 2, 3, 7, 9, 1_023}) {
      assertFalse(rows.covers(slot));
      assertEquals(RowRecord.NO_ROW, reader.moveTo(rows, slot));
      assertEquals(4, reader.nodeKey());
      assertEquals(1, reader.lastModifiedRevision());
      assertEquals(0, rows.kind(slot));
      assertFalse(rows.hasOverflowValue(slot));
    }
    assertEquals(8_192, page.getPageReference(9).getKey());
    assertNull(page.getPageReference(2));
    assertEquals(5, page.size());
    assertEquals(slotted.size(), page.size());
    page.close();
    slotted.close();
  }

  @Test
  void nobodyReadsAPageThatIsNotOpen() {
    final ShapeAppender shapes = new ShapeAppender(ShapeTable.EMPTY);
    final KeyValueLeafPage page = RowPageReaderPropertyTest.read(image(3, objects(2, 2), shapes));
    assertTrue(page.holdsRows() && page.needsShapes());
    for (final Runnable use : List.<Runnable>of(page::rows, page::getSlottedPage, page::size, page::populatedSlots,
        () -> page.getSlot(1), () -> page.hasSlot(1), page::ensureSlottedPage)) {
      assertEquals("Row page 3 was read without the shape table of its revision and cannot be used",
          assertThrows(IllegalStateException.class, use::run).getMessage());
    }
    page.openRows(shapes.table());
    assertFalse(page.needsShapes());
    assertEquals(6, page.size());
    page.close();
  }

  @Test
  void aShapeThatTheTableDoesNotHaveIsNamed() {
    final ShapeAppender shapes = new ShapeAppender(ShapeTable.EMPTY);
    final byte[] first = image(3, objects(2, 2), shapes);
    final ShapeTable old = shapes.table();
    final byte[] second = image(4, objects(2, 3), shapes);
    final KeyValueLeafPage page = RowPageReaderPropertyTest.read(second);
    final String message = refusal(page, old);
    assertTrue(message.startsWith("Damaged row page 4: it names shape 2, the shape table has 2"), message);
    assertTrue(page.isClosed());
    RowPageReaderPropertyTest.open(first, old).close();
    RowPageReaderPropertyTest.open(second, shapes.table()).close();
  }

  /** The table is for rows, shapes and values, and all of it is page memory. */
  @Test
  void theTableDoesNotGrowWithTheRecords() {
    final int[] tables = new int[2];
    for (final int constant : new int[] {0, 1}) {
      final List<RowRecordFixture> records = new ArrayList<>();
      for (int row = 0; row < 4; row++) {
        // Three values, and 0 or 200 records without one.
        final List<RowRecordFixture> object = objects(1, 3);
        for (final RowRecordFixture fixture : object) {
          records.add(moved(fixture, row * 250));
        }
        for (int i = 4; i < 4 + constant * 200; i++) {
          records.add(new RowRecordFixture(row * 250 + i, 51, new long[] {row * 250L, -1, -1, -1, -1}, 0, 0, i, i, -1, 1,
              null));
        }
      }
      final ShapeAppender shapes = new ShapeAppender(ShapeTable.EMPTY);
      final byte[] image = image(0, records, shapes);
      final KeyValueLeafPage page = RowPageReaderPropertyTest.read(image);
      final long before = page.getActualMemorySize();
      assertTrue(before >= image.length - 20, "the body is not counted");
      page.openRows(shapes.table());
      tables[constant] = page.rows().tableBytes();
      assertTrue(page.rows().usedBytes() <= page.rows().frameBytes());
      assertTrue(page.getActualMemorySize() >= page.rows().frameBytes());
      page.close();
      assertTrue(page.getActualMemorySize() < image.length, "memory of a closed page");
    }
    assertEquals(tables[0], tables[1]);
  }

  static RowRecordFixture moved(final RowRecordFixture fixture, final int slots) {
    final long[] links = fixture.links().clone();
    for (int i = 0; i < links.length; i++) {
      links[i] = links[i] < 0 || links[i] == 5_000_000
          ? links[i]
          : links[i] + slots;
    }
    return new RowRecordFixture(fixture.slot() + slots, fixture.kind(), links, fixture.children(),
        fixture.descendants(),
        fixture.name(), fixture.path(), fixture.previous(), fixture.last(), fixture.value());
  }

  /** Both sizes of a block, blocks with five rows and with six, and a row for each slot. */
  @ParameterizedTest
  @ValueSource(ints = {1, 5, 6, 64, 65, 80, 96, 97, 170, 171, 512, 1_024})
  void everySlotIsFoundWithAnyNumberOfRows(final int rows) {
    final int fields = Math.min(20, PageLayout.SLOT_COUNT / rows - 1);
    final List<RowRecordFixture> records = objects(rows, fields);
    final ShapeAppender shapes = new ShapeAppender(ShapeTable.EMPTY);
    final KeyValueLeafPage page = RowPageReaderPropertyTest.open(image(0, records, shapes), shapes.table());
    final RowRecord reader = new RowRecord();
    final Random random = new Random(rows);
    for (int i = 0; i < 5_000; i++) {
      final int slot = random.nextInt(PageLayout.SLOT_COUNT);
      if (slot < records.size()) {
        assertTrue(reader.moveTo(page.rows(), slot) > 0);
        RowPageReaderPropertyTest.requireRecord(page.rows(), reader, records.get(slot), 0);
      } else {
        assertEquals(RowRecord.NO_ROW, reader.moveTo(page.rows(), slot));
      }
    }
    page.close();
  }

  /**
   * FMT-272, rule 1: what a reader finds does not depend on where it came from. The page has more rows of one shape side
   * by side than a run can say, then such rows whose values are elsewhere, a gap, removed records, and a row of
   * another revision.
   */
  @Test
  void aRecordIsTheSameWhereverTheReaderCameFrom() {
    final int length = 4;
    final RowRecordFixture[] bySlot = new RowRecordFixture[PageLayout.SLOT_COUNT];
    for (final RowRecordFixture fixture : objects(20, length - 1)) {
      final int row = fixture.slot() / length;
      final boolean second = fixture.slot() % length == 2;
      bySlot[fixture.slot()] = row == 14
          ? null
          : row == 15
              ? RowRecordFixture.removed(fixture.slot())
              : new RowRecordFixture(fixture.slot(), fixture.kind(), fixture.links(), fixture.children(),
                  fixture.descendants(), fixture.name(), fixture.path(), fixture.previous(), row == 17
                      ? 2
                      : 1, second && (row == 11 || row == 12)
                          ? new byte[] {0x7F}
                          : fixture.value());
    }
    final List<RowRecordFixture> records = Arrays.stream(bySlot).filter(Objects::nonNull).toList();
    final ShapeAppender shapes = new ShapeAppender(ShapeTable.EMPTY);
    final KeyValueLeafPage page = RowPageReaderPropertyTest.open(image(0, records, shapes), shapes.table());
    final RowPage rows = page.rows();
    assertNotNull(rows);
    final RowRecord reader = new RowRecord();
    final int slots = 20 * length + 3;
    for (int from = 0; from < slots; from++) {
      for (int to = 0; to < slots; to++) {
        reader.moveTo(rows, from);
        final RowRecordFixture expected = bySlot[to];
        if (expected == null) {
          assertEquals(RowRecord.NO_ROW, reader.moveTo(rows, to));
        } else {
          RowPageReaderPropertyTest.requireRecord(rows, reader, expected, 0);
        }
      }
      reader.moveTo(rows, from);
      assertEquals(RowRecord.OTHER_PAGE, reader.moveToKey(rows, PageLayout.SLOT_COUNT));
      assertEquals(RowRecord.OTHER_PAGE, reader.moveToKey(rows, -1));
    }
    page.close();
  }

  /** The reader leaves a page before another one with other rows in the same slots. */
  @Test
  void aReaderGoesFromPageToPage() {
    final ShapeAppender shapes = new ShapeAppender(ShapeTable.EMPTY);
    final List<RowRecordFixture> wide = objects(3, 9);
    final List<RowRecordFixture> narrow = objects(9, 2);
    final byte[] first = image(0, wide, shapes);
    final byte[] second = image(0, narrow, shapes);
    final KeyValueLeafPage one = RowPageReaderPropertyTest.open(first, shapes.table());
    final KeyValueLeafPage two = RowPageReaderPropertyTest.open(second, shapes.table());
    final RowRecord reader = new RowRecord();
    for (int slot = 0; slot < 27; slot++) {
      assertTrue(reader.moveTo(one.rows(), slot) > 0);
      RowPageReaderPropertyTest.requireRecord(one.rows(), reader, wide.get(slot), 0);
      assertTrue(reader.moveTo(two.rows(), slot) > 0);
      RowPageReaderPropertyTest.requireRecord(two.rows(), reader, narrow.get(slot), 0);
    }
    one.close();
    two.close();
  }

  /**
   * A page with one changed bit is refused when it is opened, or when somebody reads the value that is
   * wrong, and never read in another way than the decoder reads it. No other error is possible.
   */
  @ParameterizedTest
  @ValueSource(longs = {1, 2, 3, 4, 5, 6, 7, 8})
  void aDamagedPageIsRefusedOrReadAsItStands(final long seed) {
    final Random random = new Random(seed);
    final List<RowRecordFixture> records = RowPageFixture.random(random, 1);
    final ShapeAppender shapes = new ShapeAppender(ShapeTable.EMPTY);
    final byte[] image = image(1, records, shapes);
    int refused = 0;
    for (int i = 0; i < 3_000; i++) {
      final byte[] damaged = image.clone();
      damaged[3 + random.nextInt(Math.min(image.length - 3, random.nextBoolean()
          ? 60
          : image.length))] ^= (byte) (1 << random.nextInt(8));
      if (isRefusedWhenOpened(damaged, shapes.table())) {
        refused++;
      }
    }
    assertTrue(refused > 100, "only " + refused + " refused");
  }

  /** Read a damaged page in both ways. */
  private static boolean isRefusedWhenOpened(final byte[] damaged, final ShapeTable table) {
    final String expected = decoderRefusal(damaged, table);
    final KeyValueLeafPage page;
    try {
      page = RowPageReaderPropertyTest.open(damaged, table);
    } catch (final SirixIOException e) {
      assertEquals(withoutSlot(expected), withoutSlot(e.getMessage()));
      return true;
    }
    try {
      final String reading = readingRefusal(page);
      if (expected == null) {
        assertNull(reading);
        requireSlotsOfDecoder(page, damaged, table);
      } else {
        assertNotNull(reading, "nobody notices: " + expected);
        assertEquals(expected, assertThrows(SirixIOException.class, page::getSlottedPage).getMessage());
      }
    } finally {
      page.close();
    }
    return false;
  }

  /** A view reads the rest of its record late. By then the reader may be on a page that does not have it. */
  @Test
  void aViewWhoseRecordIsNotOnThePageOfTheReaderSaysSo() {
    final ShapeAppender shapes = new ShapeAppender(ShapeTable.EMPTY);
    final List<RowRecordFixture> records = objects(4, 1);
    final KeyValueLeafPage whole = RowPageReaderPropertyTest.open(image(0, records, shapes), shapes.table());
    final List<RowRecordFixture> less = new ArrayList<>(records.subList(0, 4));
    less.add(RowRecordFixture.removed(records.get(5).slot()));
    final KeyValueLeafPage part = RowPageReaderPropertyTest.open(image(0, less, shapes), shapes.table());
    final RowRecord reader = new RowRecord();
    for (final int gone : new int[] {4, 5}) {
      final int slot = records.get(gone).slot();
      assertEquals(records.get(gone).kind(), reader.moveTo(whole.rows(), slot));
      final long key = reader.nodeKey();
      assertTrue(reader.moveTo(whole.rows(), records.getFirst().slot()) > 0);
      assertEquals(key, reader.at(key).nodeKey());
      assertTrue(reader.moveTo(part.rows(), records.getFirst().slot()) > 0);
      assertThrows(IllegalStateException.class, () -> reader.at(key));
    }
    whole.close();
    part.close();
  }

  /** Every single bit of small pages that have each way to store a value. */
  @Test
  void eachBitOfASmallPageIsRefusedOrReadAsItStands() {
    // The largest number of a column that keeps its numbers divided by a million.
    final long million = 1_000_000;
    final long large = Long.MAX_VALUE / million * million;
    final Object[][] columns = {{"one", "two", "three", "one", "two", "one"}, {"", "own", "", "texts", "own2", ""},
        {0L, million, large, 2 * million, 3 * million, 4 * million}, {1, 200, 3, 4, 5, 6},
        {"2024-01-05", "2024-02-05", "1999-01-05", "2024-01-06", "2024-01-05", "2024-01-05"}, {new byte[] {1, 2, 3, 4, 5}, new byte[] {4, 3, 9, 9, 9}, new byte[] {5, 1, 2,
                4}, new byte[] {1, 2, 3, 4, 6}, new byte[] {4, 2, 9, 9}, new byte[] {5, 2, 7, 7, 1}}};
    for (final Object[] column : columns) {
      final List<RowRecordFixture> records = new ArrayList<>();
      for (int row = 0; row < column.length; row++) {
        final byte[] value = switch (column[row]) {
          case final String text -> RowRecordFixture.text(text);
          case final Integer number -> RowRecordFixture.number(2, number);
          case final Long number -> RowRecordFixture.number(3, number);
          default -> (byte[]) column[row];
        };
        final RowRecordFixture field = objects(row + 1, 1).get(2 * row + 1);
        records.add(objects(row + 1, 1).get(2 * row));
        records.add(new RowRecordFixture(field.slot(), column[row] instanceof String
            ? 50
            : 49, field.links(), 0, 0, 1, 1, -1, 1, value));
      }
      final ShapeAppender shapes = new ShapeAppender(ShapeTable.EMPTY);
      final byte[] image = image(0, records, shapes);
      requireSlotsOfImage(image, shapes.table(), records);
      for (int bit = 3 * Byte.SIZE; bit < image.length * Byte.SIZE; bit++) {
        final byte[] damaged = image.clone();
        damaged[bit >>> 3] ^= (byte) (1 << (bit & 7));
        isRefusedWhenOpened(damaged, shapes.table());
      }
    }
  }

  private static void requireSlotsOfImage(final byte[] image, final ShapeTable table,
      final List<RowRecordFixture> records) {
    final KeyValueLeafPage page = RowPageReaderPropertyTest.open(image, table);
    final RowRecord reader = new RowRecord();
    for (final RowRecordFixture fixture : records) {
      RowPageReaderPropertyTest.requireRecord(page.rows(), reader, fixture, 0);
    }
    page.close();
  }

  /** If several slots disagree with the references, a reader may find another one first. */
  private static String withoutSlot(final String message) {
    return String.valueOf(message).replaceAll("slot \\d+ and", "slot and");
  }

  /** Ask for everything that the page has. */
  private static @Nullable String readingRefusal(final KeyValueLeafPage page) {
    String refusal = null;
    final RowPage rows = page.rows();
    final RowRecord reader = new RowRecord();
    for (int slot = 0; slot < PageLayout.SLOT_COUNT; slot++) {
      try {
        if (reader.moveTo(rows, slot) <= 0 || rows.kind(slot) == RowRecord.REMOVED) {
          continue;
        }
        for (final long link : new long[] {reader.parentKey(), reader.rightSiblingKey(), reader.leftSiblingKey(),
            reader.firstChildKey(), reader.lastChildKey()}) {
          assertTrue(link >= -1, () -> "a page is open with a link to " + link);
        }
        reader.childCount();
        reader.descendantCount();
        final long reference = reader.valueReference();
        switch (reader.kind()) {
          case 27, 48 -> reader.booleanValue();
          case 28, 49 -> {
            if (!rows.hasOverflowValue(slot)) {
              final byte type = rows.readPrimitive(reference, new long[1], 0);
              final Number number = rows.numberValue(reference);
              assertEquals(number instanceof Integer
                  ? PrimitiveNumberValue.INT
                  : number instanceof Long
                      ? PrimitiveNumberValue.LONG
                      : PrimitiveNumberValue.NONE, type);
            }
          }
          case 30, 50 -> {
            if (!rows.hasOverflowValue(slot)) {
              rows.text(reference);
            }
          }
          default -> { // nothing to do for the others
          }
        }
      } catch (final SirixIOException e) {
        assertTrue(String.valueOf(e.getMessage()).startsWith("Damaged row page " + page.getPageKey() + ": "), e.getMessage());
        refusal = e.getMessage();
        requireCopyRefused(rows, slot);
      }
    }
    return refusal;
  }

  /** Rule 8: a copy of a damaged record says that it is damaged, and not that its page is gone, which it is not. */
  private static void requireCopyRefused(final RowPage rows, final int slot) {
    final RowRecord rowRecord = new RowRecord();
    assertTrue(rowRecord.moveTo(rows, slot) > 0);
    final FlyweightNode copy = FlyweightNodeFactory.createForRow(rowRecord, null);
    for (int i = 0; i < 2; i++) { // the first failure leaves nothing behind that a second question could take for the record
      final String message = String.valueOf(assertThrows(SirixIOException.class, copy::unbind).getMessage());
      assertTrue(message.startsWith("Damaged row page "), message);
      assertTrue(copy.isBound());
    }
  }

  private static RowPageDecoder decode(final byte[] image, final ShapeTable table) {
    return RowPageImage.read(Bytes.wrapForRead(Arrays.copyOfRange(image, 1, image.length))).decode(table);
  }

  private static @Nullable String decoderRefusal(final byte[] image, final ShapeTable table) {
    try {
      decode(image, table);
      return null;
    } catch (final SirixIOException e) {
      return e.getMessage();
    }
  }

  private static void requireSlotsOfDecoder(final KeyValueLeafPage page, final byte[] image, final ShapeTable table) {
    final int[] slots = page.populatedSlots();
    final List<byte[]> stored = new ArrayList<>();
    for (final int slot : slots) {
      stored.add(page.getSlotAsByteArray(slot));
    }
    final RowPageDecoder decoder = decode(image, table);
    assertEquals(slots.length, decoder.records());
    for (int recordIndex = 0; recordIndex < slots.length; recordIndex++) {
      final byte[] back = new byte[decoder.maxBytes(recordIndex)];
      final int length = decoder.writeRecord(recordIndex, back);
      assertEquals(slots[recordIndex], decoder.slot(recordIndex));
      assertArrayEquals(Arrays.copyOf(back, length), stored.get(recordIndex));
    }
  }

  @Test
  void aBodyLargerThanTheLimitIsRefusedAndNotWritten() {
    // More than a page can have today: 1,024 texts of 255 bytes.
    final RowPageEncoder encoder = RowPageEncoder.current();
    assertEquals("the row form is larger than a page may be", encoder.encode(slottedTexts(1_024 * 255), 0));
    // A byte of text is a byte of the body.
    final int fewer = 1_024 * 250;
    assertNull(encoder.encode(slottedTexts(fewer), 0));
    final int largest = fewer + 262_080 - encoder.bodyBytes();
    assertNull(encoder.encode(slottedTexts(largest), 0));
    assertEquals(262_080, encoder.bodyBytes());
    assertEquals("the row form is larger than a page may be", encoder.encode(slottedTexts(largest + 1), 0));
    final byte[] image = new byte[5 + 262_081];
    image[0] = 22;
    final String message = String.valueOf(
        assertThrows(SirixIOException.class, () -> RowPageReaderPropertyTest.read(image)).getMessage());
    assertEquals("Damaged row page 0: its body has 262081 bytes, the limit is 262080", message);
    RowPageReaderPropertyTest.read(Arrays.copyOf(image, image.length - 1)).close();
  }

  /** The slotted form of 1,024 texts of about the same length, each different. */
  private static MemorySegment slottedTexts(final int bytesOfTexts) {
    final Random random = new Random(1);
    final MemorySegment frame = MemorySegment.ofArray(new long[80_000]);
    PageLayout.initializePage(frame, 0, 1, IndexType.DOCUMENT.getID(), false);
    int heapEnd = 0;
    for (int slot = 0; slot < 1_024; slot++) {
      final byte[] text = new byte[(bytesOfTexts + slot) / 1_024];
      random.nextBytes(text);
      final byte[] recordBytes = new RowRecordFixture(slot, 30, new long[] {9_000, -1, -1, -1, -1}, 0, 0, 0, 0, -1, 1,
          RowRecordFixture.text(text)).image(0);
      MemorySegment.copy(recordBytes, 0, frame, ValueLayout.JAVA_BYTE, (long) PageLayout.HEAP_START + heapEnd,
          recordBytes.length);
      PageLayout.setDirEntry(frame, slot, heapEnd, recordBytes.length, 30);
      PageLayout.markSlotPopulated(frame, slot);
      heapEnd += recordBytes.length;
    }
    PageLayout.setPopulatedCount(frame, 1_024);
    PageLayout.setHeapEnd(frame, heapEnd);
    return frame;
  }

  /** A text goes into an array that has room for it, also one without a byte to spare, and into no other. */
  @Test
  void aTextIsWrittenOnlyWhereItHasRoom() {
    final ShapeAppender shapes = new ShapeAppender(ShapeTable.EMPTY);
    final List<RowRecordFixture> records = new ArrayList<>();
    final String[] texts = {"own text", "2024-01-05", ""};
    for (int slot = 0; slot < texts.length; slot++) {
      records.add(new RowRecordFixture(slot, 30, new long[] {9_000, -1, -1, -1, -1}, 0, 0, 0, 0, -1, 1,
          RowRecordFixture.text(texts[slot])));
    }
    final KeyValueLeafPage page = RowPageReaderPropertyTest.open(image(0, records, shapes), shapes.table());
    final RowRecord reader = new RowRecord();
    for (int slot = 0; slot < texts.length; slot++) {
      assertTrue(reader.moveTo(page.rows(), slot) > 0);
      final long reference = reader.valueReference();
      final byte[] text = texts[slot].getBytes(StandardCharsets.UTF_8);
      for (int room = Math.max(0, text.length - 2); room < text.length + 3; room++) {
        final byte[] target = new byte[room];
        Arrays.fill(target, (byte) 7);
        final byte[] expected = target.clone();
        if (room >= text.length) {
          System.arraycopy(text, 0, expected, 0, text.length);
        }
        assertEquals(room < text.length
            ? -1 - text.length
            : text.length, page.rows().copyText(reference, target));
        assertArrayEquals(expected, target);
      }
    }
    page.close();
  }

  /** A page whose references and values disagree is refused, and the message has the slot. */
  @Test
  void aValueWithoutItsOverflowPageIsNamed() {
    final ShapeAppender shapes = new ShapeAppender(ShapeTable.EMPTY);
    final List<RowRecordFixture> records = new ArrayList<>();
    for (final int slot : new int[] {3, 700, 901}) {
      records.add(new RowRecordFixture(slot, 50, new long[] {9_000, -1, -1, -1, -1}, 0, 0, 1, 1, -1, 1,
          new byte[] {2, 0}));
    }
    records.add(1, new RowRecordFixture(20, 51, new long[] {9_000, -1, -1, -1, -1}, 0, 0, 1, 1, -1, 1, null));
    final byte[] image = image(2, records, shapes);
    for (final int without : new int[] {3, 700, 901}) {
      final KeyValueLeafPage page = RowPageReaderPropertyTest.read(image);
      page.getReferencesMap().remove(2 * 1_024L + without);
      assertTrue(refusal(page, shapes.table()).contains("slot " + without + " "), "slot " + without);
      page.close();
    }
    final KeyValueLeafPage page = RowPageReaderPropertyTest.read(image);
    page.setPageReference(2 * 1_024L + 20, new PageReference().setKey(8));
    assertTrue(refusal(page, shapes.table()).contains("slot 20 "));
    page.close();
  }

  /** So it is when one scan opens the page, which has nothing then to find a slot by unless a value needs it. */
  @Test
  void aValueWithoutItsOverflowPageIsNamedToAScan() {
    for (int slot = 0; slot < PageLayout.SLOT_COUNT; slot += 31) { // a page in the same memory as the one before
      final ShapeAppender shapes = new ShapeAppender(ShapeTable.EMPTY);
      final byte[] image = image(2, List.of(new RowRecordFixture(slot, 50, new long[] {9_000, -1, -1, -1, -1}, 0, 0, 1, 1, -1, 1,
          new byte[] {2, 0})), shapes);
      final KeyValueLeafPage page = RowPageReaderPropertyTest.read(image);
      page.getReferencesMap().clear();
      final SirixIOException refused =
          assertThrows(SirixIOException.class, () -> page.openRowsForScan(shapes.table()));
      assertTrue(refused.getMessage().contains("slot " + slot + " "), refused.getMessage());
      page.close();
    }
  }

  /**
   * A fragment names the overflow page of a slot that it has no row for. A scan opens the page like any other reader then, whatever page was in
   * the same memory before.
   */
  @Test
  void aReferenceOfASlotWithoutARowIsNoDamageForAScan() {
    for (int slot = 0; slot < PageLayout.SLOT_COUNT - 1; slot += 31) {
      final ShapeAppender shapes = new ShapeAppender(ShapeTable.EMPTY);
      try (KeyValueLeafPage before = RowPageReaderPropertyTest.open(image(2, objects(100, 4), shapes), shapes.table())) {
        assertNotNull(before.rows());
      }
      final byte[] image = image(2, List.of(new RowRecordFixture(slot, 50, new long[] {9_000, -1, -1, -1, -1}, 0, 0, 1, 1, -1, 1,
          RowRecordFixture.text("short"))), shapes);
      try (KeyValueLeafPage page = RowPageReaderPropertyTest.read(image)) {
        page.setPageReference(2 * 1_024L + slot + 1, new PageReference().setKey(8));
        page.openRowsForScan(shapes.table());
        final long[] covered = new long[PageLayout.SLOT_COUNT >>> 6];
        page.addRowSlotsTo(covered);
        final long[] expected = new long[PageLayout.SLOT_COUNT >>> 6];
        expected[slot >>> 6] = 1L << slot;
        assertArrayEquals(expected, covered, "slot " + slot);
      }
    }
  }

  /**
   * A page that one scan reads gets no index of its slots, which is half of the work on a page of few rows. Which slots it has is known from
   * the opening, without a word of the page, and after another page was opened it is found out again.
   */
  @Test
  void aPageForOneScanGetsNoIndexOfItsSlots() {
    final ShapeAppender shapes = new ShapeAppender(ShapeTable.EMPTY);
    final byte[] image = image(2, objects(3, 2), shapes);
    final long[] expected = {(1L << 9) - 1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0};
    try (KeyValueLeafPage ofScan = RowPageReaderPropertyTest.read(image);
        KeyValueLeafPage ofCursor = RowPageReaderPropertyTest.open(image, shapes.table())) {
      assertTrue(longsForSlots(ofCursor, expected) > 0, "the control: a page for a cursor has the index");
      ofScan.openRowsForScan(shapes.table());
      assertEquals(0, longsForSlots(ofScan, expected));
      try (KeyValueLeafPage another = RowPageReaderPropertyTest.open(image(2, objects(1, 1), shapes), shapes.table())) {
        assertNotNull(another.rows());
        longsForSlots(ofScan, expected);
      }
    }
  }

  private static long longsForSlots(final KeyValueLeafPage page, final long[] expected) {
    final long[] covered = new long[PageLayout.SLOT_COUNT >>> 6];
    final long before = RowFormDiagnostics.pageLongs();
    page.addRowSlotsTo(covered);
    final long loaded = RowFormDiagnostics.pageLongs() - before;
    assertArrayEquals(expected, covered);
    return loaded;
  }

  /**
   * Values that lead far stand behind the list of their two-byte keys. Here the first value begins with the bytes of its
   * own key, whatever numbers the links have: a reader that has read the last entry must not take the value for a key.
   */
  @Test
  void aListedValueThatLooksLikeItsKeyIsNotTakenForOne() {
    for (int link = 0; link < 64; link++) {
      final long far = (80L << 16) + link;
      final List<RowRecordFixture> records = new ArrayList<>();
      for (int slot = 0; slot < 3; slot++) {
        records.add(new RowRecordFixture(slot, 25, new long[] {-1, -1, -1, slot + far, slot + 2 * far}, 2, 9, 0, 1, -1,
            1, null));
      }
      final ShapeAppender shapes = new ShapeAppender(ShapeTable.EMPTY);
      final byte[] image = image(0, records, shapes);
      final KeyValueLeafPage page = RowPageReaderPropertyTest.open(image, shapes.table());
      final RowRecord reader = new RowRecord();
      reader.moveTo(page.rows(), 2);
      assertEquals(9, reader.descendantCount()); // the last entry: a container lists its links first and then its counts
      reader.moveTo(page.rows(), 0);
      assertEquals(far, reader.firstChildKey(), "with a value that ends with " + link);
      page.close();
    }
  }

  @Test
  void aPageKnowsTheNodeKeysOfItsSlots() {
    final ShapeAppender shapes = new ShapeAppender(ShapeTable.EMPTY);
    final byte[] image = image(2, List.of(new RowRecordFixture(5, 25, new long[] {-1, -1, -1, -1, -1}, 0, 0, 0, 1, -1,
        1, null)), shapes);
    final KeyValueLeafPage page = RowPageReaderPropertyTest.open(image, shapes.table());
    final RowPage rows = page.rows();
    assertTrue(rows.isPageOf(2 * 1_024L) && rows.isPageOf(2 * 1_024L + 5) && rows.isPageOf(3 * 1_024L - 1));
    for (final long other : new long[] {-1, 0, 5, 2 * 1_024L - 1, 3 * 1_024L, 1L << 40}) {
      assertFalse(rows.isPageOf(other), "node " + other);
    }
    page.close();
  }
}
