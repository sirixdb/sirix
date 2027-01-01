/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page;

import com.sun.management.ThreadMXBean;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.Database;
import io.sirix.api.StorageEngineReader;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.budget.ZeroAllocationBudget;
import io.sirix.budget.ZeroAllocationBudget.Lane;
import io.sirix.budget.ZeroAllocationBudget.Windows;
import io.sirix.page.row.RowPage;
import io.sirix.page.row.RowRecord;
import io.sirix.page.row.RowRecordFixture;
import io.sirix.page.row.ShapeAppender;
import io.sirix.page.row.ShapeTable;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.index.IndexType;
import io.sirix.node.NodeKind;
import io.sirix.node.interfaces.FlyweightNode;
import io.sirix.node.json.StringNode;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Isolated;

import java.lang.management.ManagementFactory;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Locale;
import java.util.function.IntFunction;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * FMT-272, <em>Work</em>: a lookup on a row page and a read of its fields, numbers and texts into a
 * buffer allocate 0 bytes, a cursor that stays on the page as well, and what is allocated when a page is
 * opened does not grow with its records.
 */
@Isolated
@Verifies("FMT-263")
@Verifies("FMT-272")
final class RowReadAllocationBudgetTest {

  private static final int OPERATIONS = 200;
  private static final int SECOND_FRAME = 200;
  private static final int COPIES = 1_000;
  private static final byte[] TIME = RowRecordFixture.text("2024-02-29T10:11:12Z");

  private static final DateTimeFormatter SECONDS = DateTimeFormatter.ofPattern("yyyy-MM-dd'T'HH:mm:ss", Locale.ROOT);
  private static final DateTimeFormatter MILLIS = DateTimeFormatter.ofPattern("yyyy-MM-dd'T'HH:mm:ss.SSS'Z'", Locale.ROOT);

  @TempDir
  private Path directory;

  /** {@code records} records in rows of four: an object with a number, a text or time, and another text. */
  private static KeyValueLeafPage page(final int records) {
    final List<RowRecordFixture> rows = new ArrayList<>();
    for (int slot = 0; slot < records; slot += 4) {
      final long[] links = {slot, -1, -1, -1, -1};
      rows.add(new RowRecordFixture(slot, 24, new long[] {5_000, slot + 4, slot == 0
          ? -1
          : slot - 4, slot + 1, slot + 3}, 3, 3, 0, 0, -1, slot / 100, null));
      rows.add(new RowRecordFixture(slot + 1, 49, links, 0, 0, 1, 1, -1, slot / 100,
          RowRecordFixture.number(3, slot * 1_000L)));
      rows.add(new RowRecordFixture(slot + 2, 50, links, 0, 0, 2, 2, -1, slot / 100, slot % 8 == 0
          ? TIME
          : RowRecordFixture.text("word " + slot % 3)));
      rows.add(new RowRecordFixture(slot + 3, 50, links, 0, 0, 3, 3, -1, slot / 100,
          RowRecordFixture.text("own text " + slot)));
    }
    return RowPageFixture.page(0, 9, rows);
  }

  private static long read(final RowPage rows, final RowRecord rowRecord, final int slot, final byte[] text,
      final long[] number) {
    if (rowRecord.moveTo(rows, slot) <= 0) {
      return Long.MIN_VALUE;
    }
    long sum = rowRecord.nodeKey() + rowRecord.parentKey() + rowRecord.rightSiblingKey() + rowRecord.leftSiblingKey()
        + rowRecord.previousRevision() + rowRecord.lastModifiedRevision();
    switch (rowRecord.kind()) {
      case 24 -> sum += rowRecord.firstChildKey() + rowRecord.lastChildKey() + rowRecord.childCount()
          + rowRecord.descendantCount();
      case 49 -> {
        rows.readPrimitive(rowRecord.valueReference(), number, 0);
        sum += number[0] + rowRecord.nameKey() + rowRecord.pathNodeKey();
      }
      default -> {
        sum += (long) rows.copyText(rowRecord.valueReference(), text) + rowRecord.nameKey() + rowRecord.pathNodeKey();
        if (rows.isText(rowRecord.valueReference(), text)) {
          sum++;
        }
      }
    }
    return sum;
  }

  @Test
  void readingEveryRecordOfAPageAllocatesNothing() throws Exception {
    final KeyValueLeafPage slotted = page(PageLayout.SLOT_COUNT);
    final ShapeAppender shapes = new ShapeAppender(ShapeTable.EMPTY);
    final KeyValueLeafPage page =
        RowPageReaderPropertyTest.open(RowPageRoundTrip.encode(RowPageFixture.CONFIG, slotted, shapes), shapes.table());
    final RowPage rows = page.rows();
    assertNotNull(rows);
    final RowRecord rowRecord = new RowRecord();
    final byte[] text = new byte[64];
    final long[] number = new long[1];
    long once = 0;
    for (int slot = 0; slot < PageLayout.SLOT_COUNT; slot++) {
      once += read(rows, rowRecord, slot, text, number);
    }
    final Windows windows = ZeroAllocationBudget.assertAllocatesNothing(Lane.NO_TOP_TIER, "reading a row page",
        OPERATIONS, 3, (operations, plantedObjects) -> {
          long sum = 0;
          for (int i = 0; i < operations; i++) {
            // 389 is odd, so every slot comes once and hardly two of one row behind each other.
            for (int slot = 0, n = 0; n < PageLayout.SLOT_COUNT; n++, slot = slot + 389 & PageLayout.SLOT_COUNT - 1) {
              sum += read(rows, rowRecord, slot, text, number);
            }
            if (i < plantedObjects) {
              ZeroAllocationBudget.plant();
            }
          }
          return sum;
        });
    assertEquals(once * OPERATIONS, windows.results()[0]);
    page.close();
    slotted.close();
  }

  /** The string itself, 24 bytes at most, is all that an empty text costs: the buffer of the cursor stays as it is. */
  @Test
  void anEmptyTextBetweenLongOnesTakesNoBuffer() {
    final long[] links = {0, -1, -1, -1, -1};
    final String longText = "long ".repeat(20);
    final KeyValueLeafPage slotted = RowPageFixture.page(0, 9,
        List.of(new RowRecordFixture(0, 24, new long[] {5_000, -1, -1, 1, 2}, 2, 2, 0, 0, -1, 0, null),
            new RowRecordFixture(1, 50, links, 0, 0, 2, 2, -1, 0, RowRecordFixture.text("")),
            new RowRecordFixture(2, 50, links, 0, 0, 3, 3, -1, 0, RowRecordFixture.text(longText))));
    final ShapeAppender shapes = new ShapeAppender(ShapeTable.EMPTY);
    final KeyValueLeafPage page =
        RowPageReaderPropertyTest.open(RowPageRoundTrip.encode(RowPageFixture.CONFIG, slotted, shapes), shapes.table());
    final RowPage rows = page.rows();
    assertNotNull(rows);
    final RowRecord rowRecord = new RowRecord();
    assertTrue(rowRecord.moveTo(rows, 2) > 0);
    assertEquals(longText, rowRecord.textAsString());
    assertTrue(rowRecord.moveTo(rows, 1) > 0);
    assertEquals("", rowRecord.textAsString());
    final ThreadMXBean counter = ZeroAllocationBudget.counter();
    texts(rows, rowRecord, counter, true); // what the first round allocates once is not the text's
    final long longOnes = texts(rows, rowRecord, counter, false);
    final long withEmptyOnes = texts(rows, rowRecord, counter, true);
    assertTrue(withEmptyOnes - longOnes <= 24L * COPIES,
        () -> COPIES + " empty texts took " + (withEmptyOnes - longOnes) + " bytes");
    page.close();
    slotted.close();
  }

  /** The bytes that reading the long text takes, {@link #COPIES} times, each behind an empty one or not. */
  private static long texts(final RowPage rows, final RowRecord rowRecord, final ThreadMXBean counter,
      final boolean empty) {
    final long before = counter.getCurrentThreadAllocatedBytes();
    int length = 0;
    for (int i = 0; i < COPIES; i++) {
      if (empty && rowRecord.moveTo(rows, 1) > 0) {
        length += rowRecord.textAsString().length();
      }
      if (rowRecord.moveTo(rows, 2) > 0) {
        length += rowRecord.textAsString().length();
      }
    }
    final long bytes = counter.getCurrentThreadAllocatedBytes() - before;
    assertEquals(100 * COPIES, length);
    return bytes;
  }

  private static long walk(final JsonNodeReadOnlyTrx cursor, final long from) {
    long sum = 0;
    cursor.moveTo(from);
    do {
      final long object = cursor.getNodeKey();
      sum += object + cursor.getChildCount() + cursor.getDescendantCount();
      cursor.moveToFirstChild();
      do {
        sum += cursor.getNodeKey() + cursor.getNameKey() + cursor.getPathNodeKey() + cursor.getParentKey()
            + cursor.getLeftSiblingKey() + cursor.getKind().getId();
      } while (cursor.moveToRightSibling());
      cursor.moveToParent();
    } while (cursor.moveToRightSibling() && cursor.getNodeKey() < from + 850);
    return sum;
  }

  private Path storeOfRows(final String document) {
    final Path file = directory.resolve("db");
    Databases.createJsonDatabase(new DatabaseConfiguration(file));
    try (final ForcedForms _ = ForcedForms.rows();
        final Database<JsonResourceSession> database = Databases.openJsonDatabase(file)) {
      database.createResource(ResourceConfiguration.newBuilder("r").build());
      try (final JsonResourceSession session = database.beginResourceSession("r");
          final JsonNodeTrx writer = session.beginNodeTrx()) {
        writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader(document));
      }
    }
    Databases.clearGlobalCaches();
    return file;
  }

  private static int equalTexts(final JsonNodeReadOnlyTrx cursor, final long from, final byte[][] texts) {
    int equal = 0;
    cursor.moveTo(from);
    for (final byte[] text : texts) {
      if (cursor.valueEquals(text)) {
        equal++;
      }
      cursor.moveToRightSibling();
    }
    return equal;
  }

  /** The texts of an array are compared where they are. */
  @Test
  void aCursorThatComparesTextsOnAPageOfRowsAllocatesNothing() throws Exception {
    comparesWithoutAllocation(RowReadAllocationBudgetTest::text);
  }

  /** And so are times, which are stored as numbers: no array is made for the characters. */
  @Test
  void aCursorThatComparesTimesOnAPageOfRowsAllocatesNothing() throws Exception {
    comparesWithoutAllocation(RowReadAllocationBudgetTest::time);
  }

  private void comparesWithoutAllocation(final IntFunction<String> text) throws Exception {
    final StringBuilder document = new StringBuilder("[");
    for (int i = 0; i < 2_000; i++) {
      document.append('"').append(text.apply(i)).append("\",");
    }
    final Path file = storeOfRows(document.append("\"last\"]").toString());
    try (final Database<JsonResourceSession> database = Databases.openJsonDatabase(file);
        final JsonResourceSession session = database.beginResourceSession("r");
        final JsonNodeReadOnlyTrx cursor = session.beginNodeReadOnlyTrx()) {
      cursor.moveToDocumentRoot();
      cursor.moveToFirstChild();
      cursor.moveToFirstChild();
      final long first = PageLayout.SLOT_COUNT + 5;
      final int skipped = (int) (first - cursor.getNodeKey());
      final byte[][] texts = new byte[800][];
      for (int i = 0; i < texts.length; i++) {
        // Every fourth is another text of the same length.
        texts[i] = text.apply(skipped + i + (i % 4 == 0
            ? 1
            : 0)).getBytes(StandardCharsets.UTF_8);
      }
      final long expanded = RowLeaf.expandedPages();
      assertEquals(600, equalTexts(cursor, first, texts));
      final Windows windows = ZeroAllocationBudget.assertAllocatesNothing(Lane.NO_TOP_TIER, "texts of a row page",
          OPERATIONS, 3, (operations, plantedObjects) -> {
            long equal = 0;
            for (int i = 0; i < operations; i++) {
              equal += equalTexts(cursor, first, texts);
              if (i < plantedObjects) {
                ZeroAllocationBudget.plant();
              }
            }
            return equal;
          });
      assertEquals(600L * OPERATIONS, windows.results()[0]);
      assertEquals(expanded, RowLeaf.expandedPages(), "the page made its slotted form");
    }
  }

  private static String text(final int number) {
    return "text " + (10_000 + number * 7);
  }

  /** All five forms on one page. Neighbours have the same form, so that another one of the same length is near. */
  private static String time(final int number) {
    final LocalDateTime time = LocalDateTime.of(2024, 2, 28, 22, 50, 59, 998_000_000).plusSeconds(61L * number)
                                            .plusNanos(number % 1_000 * 1_000_000L);
    return switch (number / 160 % 5) {
      case 0 -> time.toLocalDate().plusDays(number).toString();
      case 1 -> SECONDS.format(time);
      case 2 -> SECONDS.format(time).replace('T', ' ');
      case 3 -> SECONDS.format(time) + 'Z';
      default -> MILLIS.format(time);
    };
  }

  @Test
  void aCursorThatStaysOnAPageOfRowsAllocatesNothing() throws Exception {
    final StringBuilder document = new StringBuilder("[{\"n\":0,\"t\":\"zero\",\"b\":true,\"z\":null}");
    for (int i = 1; i < 400; i++) {
      document.append(",{\"n\":").append(i).append(",\"t\":\"text ").append(i).append("\",\"b\":true,\"z\":null}");
    }
    final Path file = storeOfRows(document.append(']').toString());
    try (final Database<JsonResourceSession> database = Databases.openJsonDatabase(file);
        final JsonResourceSession session = database.beginResourceSession("r");
        final JsonNodeReadOnlyTrx cursor = session.beginNodeReadOnlyTrx()) {
      cursor.moveToDocumentRoot();
      cursor.moveToFirstChild();
      cursor.moveToFirstChild();
      // Not the first page of the store: its key is 0, and much that is wrong is right for 0.
      while (cursor.getNodeKey() < PageLayout.SLOT_COUNT) {
        assertTrue(cursor.moveToRightSibling());
      }
      final long first = cursor.getNodeKey();
      assertTrue(first + 850 + 5 < 2 * PageLayout.SLOT_COUNT, "the walk leaves the page");
      final long expanded = RowLeaf.expandedPages();
      final long once = walk(cursor, first);
      final Windows windows = ZeroAllocationBudget.assertAllocatesNothing(Lane.NO_TOP_TIER, "a cursor on a row page",
          OPERATIONS, 3, (operations, plantedObjects) -> {
            long sum = 0;
            for (int i = 0; i < operations; i++) {
              sum += walk(cursor, first);
              if (i < plantedObjects) {
                ZeroAllocationBudget.plant();
              }
            }
            return sum;
          });
      assertEquals(once * OPERATIONS, windows.results()[0]);
      assertEquals(expanded, RowLeaf.expandedPages(), "the page made its slotted form");
    }
  }

  private static void writeObjects(final Path file) {
    Databases.createJsonDatabase(new DatabaseConfiguration(file));
    try (final Database<JsonResourceSession> database = Databases.openJsonDatabase(file)) {
      database.createResource(ResourceConfiguration.newBuilder("r").build());
      try (final JsonResourceSession session = database.beginResourceSession("r");
          final JsonNodeTrx writer = session.beginNodeTrx()) {
        final StringBuilder document = new StringBuilder("[0");
        for (int i = 1; i < 800; i++) {
          document.append(",{\"n\":").append(1_000_000 + i).append(",\"t\":\"text ").append(i).append("\",\"b\":true,\"z\":null}");
        }
        writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader(document.append(']').toString()));
      }
    }
    Databases.clearGlobalCaches();
  }

  /**
   * The bytes of a thousand copies of records of one kind.
   *
   * @param kept whether each is unbound, so that it has everything
   * @param pages how many pages they come from in turn
   */
  private static long bytesOfCopies(final Path file, final NodeKind kind, final boolean kept, final int pages) {
    final ThreadMXBean threads = (ThreadMXBean) ManagementFactory.getThreadMXBean();
    try (final Database<JsonResourceSession> database = Databases.openJsonDatabase(file);
        final JsonResourceSession session = database.beginResourceSession("r");
        final JsonNodeReadOnlyTrx cursor = session.beginNodeReadOnlyTrx()) {
      final long[] keys = new long[COPIES];
      for (int i = 0; i < COPIES; i++) {
        keys[i] = (1 + i % pages) * (long) PageLayout.SLOT_COUNT + i % 100 * 7;
        while (!cursor.moveTo(keys[i]) || cursor.getKind() != kind) {
          keys[i]++;
        }
      }
      final StorageEngineReader reader = cursor.getStorageEngineReader();
      long least = Long.MAX_VALUE;
      for (int round = 0; round < 10; round++) {
        long sum = 0;
        final long before = threads.getCurrentThreadAllocatedBytes();
        for (final long key : keys) {
          final FlyweightNode copy = (FlyweightNode) reader.getRecord(key, IndexType.DOCUMENT, -1);
          if (kept) {
            copy.unbind();
          }
          sum += copy.getNodeKey();
        }
        least = Math.min(least, threads.getCurrentThreadAllocatedBytes() - before);
        assertEquals(Arrays.stream(keys).sum(), sum);
      }
      return least;
    }
  }

  /** A copy of a row does not cost a byte more than one of a slot, on the page that is held and on another, kept or not. */
  @Test
  void aCopyAllocatesNoMoreThanOneOfASlot() {
    final Path slotted = directory.resolve("slotted");
    final Path rows = directory.resolve("rows");
    try (final ForcedForms _ = ForcedForms.slotted()) {
      writeObjects(slotted);
    }
    try (final ForcedForms _ = ForcedForms.rows()) {
      writeObjects(rows);
    }
    for (final NodeKind kind : List.of(NodeKind.OBJECT, NodeKind.OBJECT_NAMED_NUMBER, NodeKind.OBJECT_NAMED_STRING,
        NodeKind.OBJECT_NAMED_BOOLEAN, NodeKind.OBJECT_NAMED_NULL)) {
      for (final int pages : new int[] {1, 2}) {
        for (final boolean kept : new boolean[] {false, true}) {
          final long today = bytesOfCopies(slotted, kind, kept, pages);
          final long bytes = bytesOfCopies(rows, kind, kept, pages);
          assertTrue(bytes <= today, COPIES + " copies of " + kind + " from " + pages + " pages, kept " + kept + ": " + bytes
              + " bytes, of slots " + today);
          assertTrue(bytes <= 231L * COPIES, COPIES + " copies of " + kind + " take " + bytes + " bytes");
        }
      }
    }
  }

  /** Whether a text is the one that is looked for can be said without taking it out of the page. */
  @Test
  void aCopyComparesItsTextWhereItStands() {
    final Path file = directory.resolve("compared");
    final byte[] text = "t".repeat(200).getBytes(StandardCharsets.UTF_8);
    Databases.createJsonDatabase(new DatabaseConfiguration(file));
    try (final ForcedForms _ = ForcedForms.rows();
        final Database<JsonResourceSession> database = Databases.openJsonDatabase(file)) {
      database.createResource(ResourceConfiguration.newBuilder("r").build());
      try (final JsonResourceSession session = database.beginResourceSession("r");
          final JsonNodeTrx writer = session.beginNodeTrx()) {
        final String element = ",\"" + new String(text, StandardCharsets.UTF_8) + '"';
        writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader("[0" + element.repeat(800) + ']'));
      }
    }
    Databases.clearGlobalCaches();
    final ThreadMXBean threads = (ThreadMXBean) ManagementFactory.getThreadMXBean();
    try (final Database<JsonResourceSession> database = Databases.openJsonDatabase(file);
        final JsonResourceSession session = database.beginResourceSession("r");
        final JsonNodeReadOnlyTrx cursor = session.beginNodeReadOnlyTrx()) {
      final StorageEngineReader reader = cursor.getStorageEngineReader();
      final long[] least = {Long.MAX_VALUE, Long.MAX_VALUE};
      for (int round = 0; round < 20; round++) {
        int same = 0;
        final long before = threads.getCurrentThreadAllocatedBytes();
        for (int i = 0; i < 700; i++) {
          final StringNode copy = (StringNode) reader.getRecord(3L + i, IndexType.DOCUMENT, -1);
          if (round % 2 == 0 || copy.rawValueEquals(text)) {
            same++;
          }
        }
        least[round % 2] = Math.min(least[round % 2], threads.getCurrentThreadAllocatedBytes() - before);
        assertEquals(700, same);
      }
      assertEquals(least[0], least[1], "bytes of 700 copies, and of 700 whose text was compared");
    }
  }

  /** A record of another page that is in memory costs one small object more than one of the same page: the hold on the page. */
  @Test
  void aCopyFromAnotherPageAllocatesNothingButTheHold() {
    final Path file = directory.resolve("pages");
    Databases.createJsonDatabase(new DatabaseConfiguration(file));
    try (final ForcedForms _ = ForcedForms.rows();
        final Database<JsonResourceSession> database = Databases.openJsonDatabase(file)) {
      database.createResource(ResourceConfiguration.newBuilder("r").build());
      try (final JsonResourceSession session = database.beginResourceSession("r");
          final JsonNodeTrx writer = session.beginNodeTrx()) {
        writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader("[0" + ",\"text\"".repeat(3_000) + ']'));
      }
    }
    Databases.clearGlobalCaches();
    final ThreadMXBean threads = (ThreadMXBean) ManagementFactory.getThreadMXBean();
    try (final Database<JsonResourceSession> database = Databases.openJsonDatabase(file);
        final JsonResourceSession session = database.beginResourceSession("r");
        final JsonNodeReadOnlyTrx cursor = session.beginNodeReadOnlyTrx()) {
      final StorageEngineReader reader = cursor.getStorageEngineReader();
      final long[] keys = {5, 1_500};
      final long[] least = {Long.MAX_VALUE, Long.MAX_VALUE};
      for (int round = 0; round < 20; round++) {
        final long before = threads.getCurrentThreadAllocatedBytes();
        for (int i = 0; i < COPIES; i++) {
          assertTrue(reader.getRecord(keys[i & round & 1], IndexType.DOCUMENT, -1) instanceof StringNode);
        }
        least[round & 1] = Math.min(least[round & 1], threads.getCurrentThreadAllocatedBytes() - before);
      }
      assertTrue(least[1] - least[0] <= COPIES * 32,
          "for a page: " + (least[1] - least[0]) / (double) COPIES + " bytes");
    }
  }

  /** A cursor keeps the bytes of a text on their way into the string. Texts that get longer do not each want a new array. */
  @Test
  void aCursorDoesNotMakeAnArrayForEachLongerText() {
    final int texts = 60;
    final int shortest = 65;
    final Path file = directory.resolve("texts");
    Databases.createJsonDatabase(new DatabaseConfiguration(file));
    try (final ForcedForms _ = ForcedForms.rows();
        final Database<JsonResourceSession> database = Databases.openJsonDatabase(file)) {
      database.createResource(ResourceConfiguration.newBuilder("r").build());
      try (final JsonResourceSession session = database.beginResourceSession("r");
          final JsonNodeTrx writer = session.beginNodeTrx()) {
        final StringBuilder document = new StringBuilder("[\"\"");
        for (int i = 0; i < texts; i++) {
          document.append(",\"").append("x".repeat(shortest + i)).append('"');
        }
        writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader(document.append(']').toString()));
      }
    }
    Databases.clearGlobalCaches();
    final ThreadMXBean threads = (ThreadMXBean) ManagementFactory.getThreadMXBean();
    long strings = 0;
    for (int i = 0; i < texts; i++) {
      strings += 24L + 16 + (shortest + i + 7 & -8);
    }
    try (final Database<JsonResourceSession> database = Databases.openJsonDatabase(file);
        final JsonResourceSession session = database.beginResourceSession("r")) {
      long bytes = Long.MAX_VALUE;
      for (int round = 0; round < 5; round++) {
        try (final JsonNodeReadOnlyTrx cursor = session.beginNodeReadOnlyTrx()) {
          assertTrue(cursor.moveTo(2));
          assertEquals("", cursor.getValue());
          final long before = threads.getCurrentThreadAllocatedBytes();
          long length = 0;
          while (cursor.moveToRightSibling()) {
            length += cursor.getValue().length();
          }
          bytes = Math.min(bytes, threads.getCurrentThreadAllocatedBytes() - before);
          assertEquals(texts * shortest + texts * (texts - 1) / 2, length);
        }
      }
      final long once = 16 + 2 * 64; // the array grows from 64 bytes to 128, which is enough for all of them
      assertTrue(bytes <= strings + once, bytes + " bytes for strings of " + strings);
    }
  }

  private static long bytesToOpen(final byte[] image, final ShapeTable shapes) {
    final ThreadMXBean threads = (ThreadMXBean) ManagementFactory.getThreadMXBean();
    long least = Long.MAX_VALUE;
    // The least of many: what else a thread allocates now and then does not belong to the page.
    for (int i = 0; i < 200; i++) {
      final long before = threads.getCurrentThreadAllocatedBytes();
      final KeyValueLeafPage page = RowPageReaderPropertyTest.open(image, shapes);
      least = Math.min(least, threads.getCurrentThreadAllocatedBytes() - before);
      page.close();
    }
    return least;
  }

  @Test
  void openingAPageAllocatesNothingForItsRecords() {
    long expected = -1;
    for (final int records : new int[] {4, 64, 512, PageLayout.SLOT_COUNT}) {
      final KeyValueLeafPage slotted = page(records);
      final ShapeAppender shapes = new ShapeAppender(ShapeTable.EMPTY);
      final byte[] image = RowPageRoundTrip.encode(RowPageFixture.CONFIG, slotted, shapes);
      final long bytes = bytesToOpen(image, shapes.table());
      if (expected < 0) {
        expected = bytes;
      }
      // A table that does not fit behind the body takes a second frame, whose view is an object or two. One
      // object for each of the 256 rows of the last page would be 4 kB.
      assertTrue(bytes <= expected + SECOND_FRAME, "a page of " + records + " records allocates " + bytes
          + " bytes, one of 4 records " + expected);
      slotted.close();
    }
  }
}
