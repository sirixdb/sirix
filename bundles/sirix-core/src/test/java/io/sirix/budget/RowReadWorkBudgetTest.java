/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.budget;

import io.sirix.access.Databases;
import io.sirix.access.trx.page.RowPagesSwitch;
import io.sirix.api.Database;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.format.ParentPageStores;
import io.sirix.format.ParentPageStores.StoredPage;
import io.sirix.page.PageKind;
import io.sirix.page.RowPagesInStores;
import io.sirix.settings.Constants;
import io.sirix.settings.VersioningType;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Isolated;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.io.IOException;
import java.nio.file.Path;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.function.ToLongFunction;

import static org.junit.jupiter.api.Assertions.assertEquals;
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
    RowReadCounts.write(slotted, versioning, RECORDS);
    final long stored = RowPagesInStores.rowPages();
    try (final RowPagesSwitch _ = RowPagesSwitch.on()) {
      RowReadCounts.write(rows, versioning, RECORDS);
    }
    assertTrue(RowPagesInStores.rowPages() - stored >= 8, "too few row pages: " + RowPagesInStores.declined());
    final int segments = segmentsOfTheShapeTable(rows);
    final long expanded = RowPagesInStores.expandedPages();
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
    assertEquals(expanded, RowPagesInStores.expandedPages(), "row pages that somebody expanded");
  }
}
