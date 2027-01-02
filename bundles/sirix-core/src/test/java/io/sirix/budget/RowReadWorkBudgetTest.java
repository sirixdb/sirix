/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.budget;

import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.Database;
import io.sirix.api.StorageEngineReader;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.format.ParentPageStores;
import io.sirix.format.ParentPageStores.StoredPage;
import io.sirix.index.IndexType;
import io.sirix.node.NodeKind;
import io.sirix.node.interfaces.DataRecord;
import io.sirix.node.json.ObjectNamedNumberNode;
import io.sirix.page.PageKind;
import io.sirix.page.ForcedForms;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.settings.Constants;
import io.sirix.settings.VersioningType;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Isolated;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.ToLongFunction;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * FMT-272, <em>Work</em>: with empty caches a reader of row pages reads the pages that a reader of the
 * slotted form reads, and once for each opened resource the segments of the shape table. A page that is in memory is
 * read by both without another page, and nobody makes the slotted form of a row page.
 *
 * <p>
 * A page read is counted as a read buffer that the file-channel reader borrows, one for each page.
 */
@Verifies("FMT-272")
@Isolated
final class RowReadWorkBudgetTest {

  private static final int RECORDS = 700;
  /** In the middle of the eighth page. */
  private static final long KEY = 7 * (1L << Constants.NDP_NODE_COUNT_EXPONENT) + 500;

  @TempDir
  Path directory;

  @AfterEach
  void closeStores() {
    Databases.clearGlobalCaches();
  }

  private static long pointRead(final JsonNodeReadOnlyTrx cursor) {
    assertTrue(cursor.moveTo(KEY));
    return cursor.getParentKey();
  }

  private static long walkOfAnObject(final JsonNodeReadOnlyTrx cursor) {
    assertTrue(cursor.moveTo(KEY));
    while (!cursor.isObject()) {
      assertTrue(cursor.moveToParent());
    }
    long sum = 0;
    assertTrue(cursor.moveToFirstChild());
    do {
      sum += cursor.getNodeKey() + cursor.getNameKey() + cursor.getPreviousRevisionNumber();
    } while (cursor.moveToRightSibling());
    return sum;
  }

  private static long scanOfAPath(final JsonNodeReadOnlyTrx cursor) {
    assertTrue(cursor.moveToFirstChild());
    assertTrue(cursor.moveToFirstChild());
    long sum = 0;
    do {
      assertTrue(cursor.moveToFirstChild());
      sum += cursor.getNumberValue().longValue();
      assertTrue(cursor.moveToParent());
    } while (cursor.moveToRightSibling());
    return sum;
  }

  /**
   * The pages that are read from the file: to open a cursor with empty caches, for the first run of the
   * operation, and for the second. The last number is the answer.
   */
  private static long[] pageReads(final Path store, final ToLongFunction<JsonNodeReadOnlyTrx> operation) {
    Databases.clearGlobalCaches();
    try (final Database<JsonResourceSession> database = Databases.openJsonDatabase(store);
        final JsonResourceSession session = database.beginResourceSession("resource")) {
      final long start = EngineWorkCounters.SCRATCH_READ_BORROWS.read();
      try (final JsonNodeReadOnlyTrx cursor = session.beginNodeReadOnlyTrx()) {
        final long opened = EngineWorkCounters.SCRATCH_READ_BORROWS.read();
        final long answer = operation.applyAsLong(cursor);
        final long first = EngineWorkCounters.SCRATCH_READ_BORROWS.read();
        assertTrue(cursor.moveToDocumentRoot());
        assertEquals(answer, operation.applyAsLong(cursor));
        return new long[] {opened - start, first - opened, EngineWorkCounters.SCRATCH_READ_BORROWS.read() - first,
            answer};
      }
    }
  }

  /** The newest page of the table and the older segments that it names: FMT-266, the field after the head. */
  private static int segmentsOfTheShapeTable(final Path store) throws IOException {
    StoredPage newest = null;
    for (final StoredPage page : ParentPageStores.pages(store)) {
      if (page.kind() == PageKind.SHAPE_TABLE_PAGE && (newest == null || page.revision() > newest.revision())) {
        newest = page;
      }
    }
    if (newest == null) {
      throw new AssertionError("no shape table");
    }
    final byte olderSegments = newest.image()[3];
    assertTrue(olderSegments >= 0, "a varint of one byte");
    return olderSegments + 1;
  }

  @ParameterizedTest
  @EnumSource(VersioningType.class)
  void aReaderOfRowPagesReadsNoOtherPages(final VersioningType versioning) throws IOException {
    final Path slotted = directory.resolve("slotted");
    final Path rows = directory.resolve("rows");
    try (final ForcedForms _ = ForcedForms.slotted()) {
      RowReadCounts.write(slotted, versioning, RECORDS);
    }
    final long stored = ForcedForms.rowPages();
    try (final ForcedForms _ = ForcedForms.rows()) {
      RowReadCounts.write(rows, versioning, RECORDS);
    }
    assertTrue(ForcedForms.rowPages() - stored >= 8, "too few row pages: " + ForcedForms.declined());
    final int segments = segmentsOfTheShapeTable(rows);
    final long expanded = ForcedForms.expandedPages();
    final Map<String, ToLongFunction<JsonNodeReadOnlyTrx>> operations = new LinkedHashMap<>();
    operations.put("point read", RowReadWorkBudgetTest::pointRead);
    operations.put("walk of an object", RowReadWorkBudgetTest::walkOfAnObject);
    operations.put("scan of a path", RowReadWorkBudgetTest::scanOfAPath);
    operations.forEach((name, operation) -> {
      final long[] expected = pageReads(slotted, operation);
      final long[] counted = pageReads(rows, operation);
      assertEquals(expected[3], counted[3], name);
      assertTrue(expected[1] > 0, "the control reads no page");
      assertEquals(expected[0] + segments, counted[0], name + ": opening reads page 0 and with it the shape table");
      assertEquals(expected[1], counted[1], name);
      assertEquals(0, expected[2], name + " again");
      assertEquals(0, counted[2], name + " again");
    });
    assertEquals(expanded, ForcedForms.expandedPages(), "row pages that somebody expanded");
  }

  private Path rows(final VersioningType versioning) {
    final Path rows = directory.resolve("rows");
    try (final ForcedForms _ = ForcedForms.rows()) {
      RowReadCounts.write(rows, versioning, RECORDS);
    }
    return rows;
  }

  /** The record of a page that the reader holds needs no way to the page, and those of a row one search at most. */
  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void recordsOfAHeldPageNeedOneLookupOfThePage(final boolean asRows) throws Exception {
    final Path store = directory.resolve("slotted");
    if (!asRows) {
      try (final ForcedForms _ = ForcedForms.slotted()) {
        RowReadCounts.write(store, VersioningType.FULL, RECORDS);
      }
    }
    try (final Database<JsonResourceSession> database = Databases.openJsonDatabase(asRows
        ? rows(VersioningType.FULL)
        : store);
        final JsonResourceSession session = database.beginResourceSession("resource");
        final JsonNodeReadOnlyTrx cursor = session.beginNodeReadOnlyTrx()) {
      final StorageEngineReader reader = cursor.getStorageEngineReader();
      final long other = KEY - (1L << Constants.NDP_NODE_COUNT_EXPONENT);
      WorkCapture.of(EngineWorkCounters.ROW_READS).call(() -> reader.getRecord(other, IndexType.DOCUMENT, -1)).work()
                 .assertExactly(EngineWorkCounters.ROW_LONG_WAYS_TO_PAGES, 1, "a page that nobody has read yet");
      WorkCapture.of(EngineWorkCounters.ROW_READS).call(() -> {
        long sum = 0;
        for (int i = 0; i < 100; i++) {
          final DataRecord dataRecord = reader.getRecord(KEY + i, IndexType.DOCUMENT, -1);
          assertNotNull(dataRecord);
          sum += dataRecord.getNodeKey();
        }
        return sum;
      }).work().assertExactly(EngineWorkCounters.ROW_PAGE_LOOKUPS, 1, "records of one page")
          // The records of the fixture have 14 nodes, so a hundred nodes lie in nine rows at most.
          .assertBetween(EngineWorkCounters.ROW_LOOKUPS, asRows
              ? 1
              : 0, asRows
                  ? 9
                  : 0, "records of one page")
          .assertZero(EngineWorkCounters.ROW_LONG_WAYS, "a row has each of them");
      WorkCapture.of(EngineWorkCounters.ROW_READS).call(() -> {
        long sum = 0;
        for (int i = 0; i < 100; i++) {
          final DataRecord dataRecord = reader.getRecord(i % 2 == 0
              ? other
              : KEY, IndexType.DOCUMENT, -1);
          assertNotNull(dataRecord);
          sum += dataRecord.getNodeKey();
        }
        return sum;
      }).work().assertExactly(EngineWorkCounters.ROW_PAGE_LOOKUPS, 100, "records of two pages in turn")
          .assertZero(EngineWorkCounters.ROW_LONG_WAYS_TO_PAGES, "both are in memory")
          .assertExactly(EngineWorkCounters.ROW_LOOKUPS, asRows
              ? 100
              : 0, "records of two pages in turn")
          .assertZero(EngineWorkCounters.ROW_LONG_WAYS, "a row has each of them");
      // A page that was found in memory is held like one that was found the long way.
      WorkCapture.of(EngineWorkCounters.ROW_READS).call(() -> {
        long sum = 0;
        for (int i = 0; i < 100; i++) {
          sum += reader.getRecord(other + i, IndexType.DOCUMENT, -1).getNodeKey();
        }
        return sum;
      }).work().assertExactly(EngineWorkCounters.ROW_PAGE_LOOKUPS, 1, "records of a page that was in memory")
          .assertZero(EngineWorkCounters.ROW_LONG_WAYS_TO_PAGES, "records of a page that was in memory");
      // The first record of the document takes the same way as the others.
      WorkCapture.of(EngineWorkCounters.ROW_READS).call(() -> reader.getRecord(0, IndexType.DOCUMENT, -1)).work()
                 .assertExactly(EngineWorkCounters.ROW_PAGE_LOOKUPS, 1, "the document root")
                 .assertZero(EngineWorkCounters.ROW_LONG_WAYS, "the document root");
    }
  }

  /** A new cursor holds the page of the document root. A move on that page looks no page up, a move to another looks one up. */
  @ParameterizedTest
  @EnumSource(VersioningType.class)
  void aNewCursorHoldsThePageItStandsOn(final VersioningType versioning) throws Exception {
    try (final Database<JsonResourceSession> database = Databases.openJsonDatabase(rows(versioning));
        final JsonResourceSession session = database.beginResourceSession("resource");
        final JsonNodeReadOnlyTrx cursor = session.beginNodeReadOnlyTrx()) {
      work(() -> {
        for (int level = 0; level < 3; level++) {
          assertTrue(cursor.moveToFirstChild());
        }
        return cursor;
      }).assertZero(EngineWorkCounters.ROW_PAGE_LOOKUPS, "moves on the first page")
        .assertZero(EngineWorkCounters.ROW_LONG_WAYS, "a row has each of them");
      work(() -> cursor.moveTo(KEY)).assertExactly(EngineWorkCounters.ROW_PAGE_LOOKUPS, 1, "a move to another page");
    }
  }

  /** The same in a document whose pages need two levels above them, with pages of either half and with one that is not there. */
  @Test
  void aPageInMemoryIsFoundAtOnceUnderTwoLevels() throws Exception {
    final Path store = directory.resolve("large");
    final int numbers = (Constants.INP_REFERENCE_COUNT + 3) * Constants.NDP_NODE_COUNT;
    Databases.createJsonDatabase(new DatabaseConfiguration(store));
    try (final Database<JsonResourceSession> database = Databases.openJsonDatabase(store)) {
      database.createResource(ResourceConfiguration.newBuilder("resource").build());
      try (final JsonResourceSession session = database.beginResourceSession("resource")) {
        try (final JsonNodeTrx writer = session.beginNodeTrx(1 << 17)) {
          writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader("[7" + ",7".repeat(numbers) + ']'));
        }
        try (final JsonNodeReadOnlyTrx cursor = session.beginNodeReadOnlyTrx()) {
          final StorageEngineReader reader = cursor.getStorageEngineReader();
          final long large = (long) Constants.INP_REFERENCE_COUNT * Constants.NDP_NODE_COUNT;
          final long[] keys = {5, large + 5, 3L * Constants.NDP_NODE_COUNT + 9, large + 2L * Constants.NDP_NODE_COUNT + 9};
          for (final long key : keys) {
            assertNotNull(reader.getRecord(key, IndexType.DOCUMENT, -1));
          }
          WorkCapture.of(EngineWorkCounters.ROW_READS).call(() -> {
            for (final long key : keys) {
              assertEquals(key, reader.getRecord(key, IndexType.DOCUMENT, -1).getNodeKey());
            }
            return keys;
          }).work().assertExactly(EngineWorkCounters.ROW_PAGE_LOOKUPS, keys.length, "each is on another page")
              .assertZero(EngineWorkCounters.ROW_LONG_WAYS_TO_PAGES, "all are in memory");
          assertNull(reader.getRecord(large * Constants.INP_REFERENCE_COUNT, IndexType.DOCUMENT, -1));
        }
      }
    }
  }

  private static <T> WorkReport work(final WorkCapture.ThrowingSupplier<T> read) throws Exception {
    return WorkCapture.of(EngineWorkCounters.ROW_READS).call(read).work();
  }

  /** A copy reads nothing of its record before it is asked, and then only what it is asked for. */
  @Test
  void aCopyReadsWhatItIsAskedFor() throws Exception {
    try (final Database<JsonResourceSession> database = Databases.openJsonDatabase(rows(VersioningType.FULL));
        final JsonResourceSession session = database.beginResourceSession("resource");
        final JsonNodeReadOnlyTrx cursor = session.beginNodeReadOnlyTrx()) {
      final StorageEngineReader reader = cursor.getStorageEngineReader();
      long key = KEY;
      while (!cursor.moveTo(key) || cursor.getKind() != NodeKind.OBJECT_NAMED_NUMBER) {
        key++;
      }
      final long number = key;
      reader.getRecord(KEY - (1L << Constants.NDP_NODE_COUNT_EXPONENT), IndexType.DOCUMENT, -1);
      final WorkCapture.Captured<DataRecord> made =
          WorkCapture.of(EngineWorkCounters.ROW_READS).call(() -> reader.getRecord(number, IndexType.DOCUMENT, -1));
      final ObjectNamedNumberNode copy = (ObjectNamedNumberNode) made.result();
      made.work().assertExactly(EngineWorkCounters.ROW_LOOKUPS, 1, "the row of the record")
          // The page says where the row and its shape are, and the shape which kind the record has.
          .assertExactly(EngineWorkCounters.ROW_SHAPE_LONGS, 1, "nothing but the kind")
          .assertExactly(EngineWorkCounters.ROW_PAGE_LONGS, 4, "nothing of the record");
      for (final WorkReport link : List.of(work(copy::getParentKey), work(copy::getLeftSiblingKey),
          work(copy::getRightSiblingKey), work(copy::getNameKey), work(copy::getPathNodeKey))) {
        link.assertExactly(EngineWorkCounters.ROW_SHAPE_LONGS, 1, "one field of the shape")
            .assertExactly(EngineWorkCounters.ROW_PAGE_LONGS, 1, "where the shape is");
      }
      for (final WorkReport revision : List.of(work(copy::getPreviousRevisionNumber),
          work(copy::getLastModifiedRevisionNumber))) {
        revision.assertExactly(EngineWorkCounters.ROW_SHAPE_LONGS, 0, "a revision is no matter of the shape")
                .assertExactly(EngineWorkCounters.ROW_PAGE_LONGS, 5, "one revision");
      }
      work(copy::getValue).assertExactly(EngineWorkCounters.ROW_SHAPE_LONGS, 1, "which value it is")
                          .assertExactly(EngineWorkCounters.ROW_PAGE_LONGS, 5, "the value");
      work(copy::getValue).assertZero(EngineWorkCounters.ROW_PAGE_LONGS, "the copy keeps the value");
      work(() -> {
        copy.unbind();
        return copy;
      }).assertExactly(EngineWorkCounters.ROW_SHAPE_LONGS, 3, "each long of the shape once")
        .assertExactly(EngineWorkCounters.ROW_PAGE_LONGS, 10, "where the shape is, and both revisions");
      for (final WorkReport after : List.of(work(copy::getParentKey), work(copy::getPreviousRevisionNumber),
          work(copy::getNameKey))) {
        after.assertZero(EngineWorkCounters.ROW_SHAPE_LONGS, "the copy has everything")
             .assertZero(EngineWorkCounters.ROW_PAGE_LONGS, "the copy has everything");
      }
    }
  }

  /** The first question for a value goes to the row, the second makes the view, and the view keeps the value. */
  @Test
  void aValueIsReadTwiceAtMost() throws Exception {
    try (final Database<JsonResourceSession> database = Databases.openJsonDatabase(rows(VersioningType.FULL));
        final JsonResourceSession session = database.beginResourceSession("resource");
        final JsonNodeReadOnlyTrx cursor = session.beginNodeReadOnlyTrx()) {
      long key = KEY;
      while (!cursor.moveTo(key) || !cursor.isNumberValue()) {
        key++;
      }
      final Number number = cursor.getNumberValue();
      assertTrue(cursor.moveToParent());
      assertTrue(cursor.moveTo(key));
      final WorkReport first = WorkCapture.of(EngineWorkCounters.ROW_READS).call(cursor::getNumberValue).work();
      first.assertExactly(EngineWorkCounters.ROW_SHAPE_LONGS, 0, "no link is read for a value");
      final WorkReport second = WorkCapture.of(EngineWorkCounters.ROW_READS).call(cursor::getNumberValue).work();
      assertTrue(second.of(EngineWorkCounters.ROW_PAGE_LONGS) <= first.of(EngineWorkCounters.ROW_PAGE_LONGS));
      final WorkCapture.Captured<Number> third = WorkCapture.of(EngineWorkCounters.ROW_READS).call(cursor::getNumberValue);
      assertEquals(number, third.result());
      third.work().assertZero(EngineWorkCounters.ROW_PAGE_LONGS, "the view keeps the value")
           .assertZero(EngineWorkCounters.ROW_SHAPE_LONGS, "the view keeps the value");
    }
  }

  /** Whoever compares a text gets the answer from the row, without a view and its links, and so does the first question for it. */
  @ParameterizedTest
  @EnumSource(value = NodeKind.class, names = {"OBJECT_NAMED_STRING", "STRING_VALUE"})
  void aTextIsComparedWithoutAView(final NodeKind kind) throws Exception {
    try (final Database<JsonResourceSession> database = Databases.openJsonDatabase(rows(VersioningType.FULL));
        final JsonResourceSession session = database.beginResourceSession("resource");
        final JsonNodeReadOnlyTrx cursor = session.beginNodeReadOnlyTrx()) {
      long key = KEY;
      while (!cursor.moveTo(key) || cursor.getKind() != kind) {
        key++;
      }
      final byte[] text = cursor.getValue().getBytes(StandardCharsets.UTF_8);
      for (final WorkCapture.ThrowingSupplier<Boolean> question : List.<WorkCapture.ThrowingSupplier<Boolean>>of(
          () -> cursor.valueEquals(text), () -> Arrays.equals(text, cursor.getValueBytes()),
          () -> Arrays.equals(text, cursor.getValue().getBytes(StandardCharsets.UTF_8)))) {
        assertTrue(cursor.moveToParent());
        assertTrue(cursor.moveTo(key));
        final WorkCapture.Captured<Boolean> answer = WorkCapture.of(EngineWorkCounters.ROW_READS).call(question);
        assertTrue(answer.result());
        answer.work().assertZero(EngineWorkCounters.ROW_SHAPE_LONGS, "no link is read for a text");
      }
    }
  }

  /**
   * A page says itself that it has no record in a slot, with the marker of a removed one in a row or in a slotted
   * fragment beside the rows. A move there is one visit, as on a page in the slotted form, and not a second search.
   */
  @ParameterizedTest
  @ValueSource(ints = {-1, 0, 1})
  void aMoveToARecordThatIsNotThereIsOneVisit(final int slottedRevisions) throws Exception {
    final Path store = directory.resolve("removed");
    Databases.createJsonDatabase(new DatabaseConfiguration(store));
    try (final ForcedForms _ = ForcedForms.on((_, revision) -> revision % 2 != slottedRevisions);
        final Database<JsonResourceSession> database = Databases.openJsonDatabase(store)) {
      database.createResource(
          ResourceConfiguration.newBuilder("resource").versioningApproach(VersioningType.INCREMENTAL).build());
      try (final JsonResourceSession session = database.beginResourceSession("resource");
          final JsonNodeTrx writer = session.beginNodeTrx()) {
        final StringBuilder text = new StringBuilder("[{\"n\":0}");
        for (int i = 1; i < 60; i++) {
          text.append(",{\"n\":").append(i).append('}');
        }
        writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader(text.append(']').toString()));
        assertTrue(writer.moveTo(20));
        writer.remove();
        writer.commit();
      }
    }
    Databases.clearGlobalCaches();
    try (final Database<JsonResourceSession> database = Databases.openJsonDatabase(store);
        final JsonResourceSession session = database.beginResourceSession("resource");
        final JsonNodeReadOnlyTrx cursor = session.beginNodeReadOnlyTrx()) {
      assertEquals(2, session.getMostRecentRevisionNumber());
      for (final long inFront : new long[] {0, 30}) {
        for (final long gone : new long[] {20, 21, 900}) {
          assertTrue(cursor.moveTo(inFront));
          final WorkCapture.Captured<Boolean> move =
              WorkCapture.of(EngineWorkCounters.LIFECYCLE_DOCUMENT_VISITS, EngineWorkCounters.ROW_LONG_WAYS)
                         .call(() -> cursor.moveTo(gone));
          assertEquals(false, move.result());
          move.work().assertExactly(EngineWorkCounters.LIFECYCLE_DOCUMENT_VISITS, 1, "the move to " + gone)
              .assertZero(EngineWorkCounters.ROW_LONG_WAYS, "the page itself says that it has no record " + gone);
          assertEquals(inFront, cursor.getNodeKey());
        }
      }
    }
  }

  /** The control for the budgets of zero above: a text in an overflow page is looked for on the long way. */
  @Test
  void aRecordOfAnOverflowPageTakesTheLongWay() throws Exception {
    final Path store = directory.resolve("overflow");
    Databases.createJsonDatabase(new DatabaseConfiguration(store));
    try (final ForcedForms _ = ForcedForms.rows();
        final Database<JsonResourceSession> database = Databases.openJsonDatabase(store)) {
      database.createResource(ResourceConfiguration.newBuilder("resource").build());
      try (final JsonResourceSession session = database.beginResourceSession("resource");
          final JsonNodeTrx writer = session.beginNodeTrx()) {
        writer.insertSubtreeAsFirstChild(
            JsonShredder.createStringReader("[\"short\",\"" + "long ".repeat(4_000) + "\"]"));
      }
    }
    Databases.clearGlobalCaches();
    try (final Database<JsonResourceSession> database = Databases.openJsonDatabase(store);
        final JsonResourceSession session = database.beginResourceSession("resource");
        final JsonNodeReadOnlyTrx cursor = session.beginNodeReadOnlyTrx()) {
      final StorageEngineReader reader = cursor.getStorageEngineReader();
      WorkCapture.of(EngineWorkCounters.ROW_READS).call(() -> reader.getRecord(2, IndexType.DOCUMENT, -1)).work()
                 .assertZero(EngineWorkCounters.ROW_LONG_WAYS, "a row has the short text");
      final WorkCapture.Captured<DataRecord> far =
          WorkCapture.of(EngineWorkCounters.ROW_READS).call(() -> reader.getRecord(3, IndexType.DOCUMENT, -1));
      assertEquals(3, far.result().getNodeKey());
      far.work().assertExactly(EngineWorkCounters.ROW_LONG_WAYS, 1, "no row has the long text");
    }
  }
}
