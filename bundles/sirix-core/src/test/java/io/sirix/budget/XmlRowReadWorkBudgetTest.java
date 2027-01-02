/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.budget;

import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.HashType;
import io.sirix.api.Database;
import io.sirix.api.StorageEngineReader;
import io.sirix.api.xml.XmlNodeReadOnlyTrx;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.api.xml.XmlResourceSession;
import io.sirix.index.IndexType;
import io.sirix.io.StorageType;
import io.sirix.node.NodeKind;
import io.sirix.node.xml.ElementNode;
import io.sirix.page.ForcedForms;
import io.sirix.service.xml.shredder.XmlShredder;
import io.sirix.settings.Constants;
import io.sirix.settings.VersioningType;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Isolated;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.nio.file.Path;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.ToLongFunction;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * FMT-272, <em>Work</em>, for a document of XML with labels and hashes: a reader of row pages reads the pages that a reader of the slotted
 * form reads, and once for each opened resource the segments of the shape table. Nobody makes the slotted form of a row page, and a copy
 * of a node reads what it is asked for.
 */
@Verifies("FMT-272")
@Isolated
final class XmlRowReadWorkBudgetTest {

  private static final int PAGE = 1 << Constants.NDP_NODE_COUNT_EXPONENT;
  /** In the middle of the fifth page. */
  private static final long KEY = 4L * PAGE + 500;

  @TempDir
  Path directory;

  @AfterEach
  void closeStores() {
    Databases.clearGlobalCaches();
  }

  /** A document with a second revision that has a change on every other page. */
  private static void write(final Path store, final VersioningType versioning) {
    final StringBuilder document = new StringBuilder("<all xmlns:q='urn:q'>");
    for (int i = 0; i < 900; i++) {
      document.append("<record key='k").append(i).append("' q:kind='a'><title>Text ").append(i).append("</title><!--note ").append(i)
              .append("--><year>").append(1990 + i % 30).append("</year></record>");
    }
    Databases.createXmlDatabase(new DatabaseConfiguration(store));
    try (Database<XmlResourceSession> database = Databases.openXmlDatabase(store)) {
      database.createResource(ResourceConfiguration.newBuilder("resource").versioningApproach(versioning)
                                                   .maxNumberOfRevisionsToRestore(3).storageType(StorageType.FILE_CHANNEL)
                                                   .useDeweyIDs(true).hashType(HashType.ROLLING).build());
      try (XmlResourceSession session = database.beginResourceSession("resource"); XmlNodeTrx writer = session.beginNodeTrx()) {
        writer.insertSubtreeAsFirstChild(XmlShredder.createStringReader(document.append("</all>").toString()));
        for (long key = 400; key < writer.getMaxNodeKey(); key += 2L * PAGE) {
          long text = key;
          while (!writer.moveTo(text) || writer.getKind() != NodeKind.TEXT) {
            text++;
          }
          writer.setValue("changed " + key);
        }
        writer.commit();
      }
    }
    Databases.clearGlobalCaches();
  }

  private static long pointRead(final XmlNodeReadOnlyTrx cursor) {
    assertTrue(cursor.moveTo(KEY));
    return cursor.getParentKey() + cursor.getDeweyID().hashCode();
  }

  private static void toRecord(final XmlNodeReadOnlyTrx cursor) {
    assertTrue(cursor.moveTo(KEY));
    while (cursor.getKind() != NodeKind.ELEMENT || cursor.getAttributeCount() == 0) {
      assertTrue(cursor.moveToParent());
    }
  }

  private static long walkOfARecord(final XmlNodeReadOnlyTrx cursor) {
    toRecord(cursor);
    long sum = cursor.getHash();
    for (int i = 0; i < cursor.getAttributeCount(); i++) {
      cursor.moveToAttribute(i);
      sum += cursor.getValue().hashCode() + cursor.getURIKey();
      cursor.moveToParent();
    }
    assertTrue(cursor.moveToFirstChild());
    do {
      sum += cursor.getNodeKey() + cursor.getPreviousRevisionNumber();
    } while (cursor.moveToRightSibling());
    return sum;
  }

  private static long scanOfAPath(final XmlNodeReadOnlyTrx cursor) {
    assertTrue(cursor.moveToFirstChild() && cursor.moveToFirstChild());
    long sum = 0;
    do {
      final long record = cursor.getNodeKey();
      assertTrue(cursor.moveToFirstChild() && cursor.moveToFirstChild());
      sum += cursor.getValue().length();
      assertTrue(cursor.moveTo(record));
    } while (cursor.moveToRightSibling());
    return sum;
  }

  /** As in {@link RowReadWorkBudgetTest}: what opening a cursor with empty caches reads, the first run, and the second; then the answer. */
  private static long[] pageReads(final Path store, final ToLongFunction<XmlNodeReadOnlyTrx> operation) {
    Databases.clearGlobalCaches();
    try (Database<XmlResourceSession> database = Databases.openXmlDatabase(store);
        XmlResourceSession session = database.beginResourceSession("resource")) {
      final long start = EngineWorkCounters.SCRATCH_READ_BORROWS.read();
      try (XmlNodeReadOnlyTrx cursor = session.beginNodeReadOnlyTrx()) {
        final long opened = EngineWorkCounters.SCRATCH_READ_BORROWS.read();
        final long answer = operation.applyAsLong(cursor);
        final long first = EngineWorkCounters.SCRATCH_READ_BORROWS.read();
        assertTrue(cursor.moveToDocumentRoot());
        assertEquals(answer, operation.applyAsLong(cursor));
        return new long[] {opened - start, first - opened, EngineWorkCounters.SCRATCH_READ_BORROWS.read() - first, answer};
      }
    }
  }

  @ParameterizedTest
  @EnumSource(VersioningType.class)
  void aReaderOfRowPagesReadsNoOtherPages(final VersioningType versioning) throws Exception {
    final Path slotted = directory.resolve("slotted");
    final Path rows = directory.resolve("rows");
    try (ForcedForms _ = ForcedForms.slotted()) {
      write(slotted, versioning);
    }
    final long stored = ForcedForms.rowPages();
    try (ForcedForms _ = ForcedForms.rows()) {
      write(rows, versioning);
    }
    assertTrue(ForcedForms.rowPages() - stored >= 8, "too few row pages: " + ForcedForms.declined());
    final int segments = RowReadWorkBudgetTest.segmentsOfTheShapeTable(rows);
    final long expanded = ForcedForms.expandedPages();
    final Map<String, ToLongFunction<XmlNodeReadOnlyTrx>> operations = new LinkedHashMap<>();
    operations.put("point read", XmlRowReadWorkBudgetTest::pointRead);
    operations.put("walk of a record", XmlRowReadWorkBudgetTest::walkOfARecord);
    operations.put("scan of a path", XmlRowReadWorkBudgetTest::scanOfAPath);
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

  private static <T> WorkReport work(final WorkCapture.ThrowingSupplier<T> read) throws Exception {
    return WorkCapture.of(EngineWorkCounters.ROW_READS).call(read).work();
  }

  /** A copy of an element reads one field of its shape for a link or a part of its name, and none of the page for the record itself. */
  @Test
  void aCopyReadsWhatItIsAskedFor() throws Exception {
    final Path store = directory.resolve("rows");
    try (ForcedForms _ = ForcedForms.rows()) {
      write(store, VersioningType.FULL);
    }
    try (Database<XmlResourceSession> database = Databases.openXmlDatabase(store);
        XmlResourceSession session = database.beginResourceSession("resource");
        XmlNodeReadOnlyTrx cursor = session.beginNodeReadOnlyTrx()) {
      toRecord(cursor);
      assertTrue(cursor.moveToFirstChild()); // the root of a row has its links in lanes, this element has them in the shape
      final long title = cursor.getNodeKey();
      final StorageEngineReader reader = cursor.getStorageEngineReader();
      final ElementNode copy = (ElementNode) reader.getRecord(title, IndexType.DOCUMENT, -1);
      for (final WorkReport field : List.of(work(copy::getParentKey), work(copy::getLeftSiblingKey), work(copy::getRightSiblingKey),
          work(copy::getLocalNameKey), work(copy::getPathNodeKey))) {
        field.assertExactly(EngineWorkCounters.ROW_SHAPE_LONGS, 1, "one field of the shape")
             .assertExactly(EngineWorkCounters.ROW_PAGE_LONGS, 1, "where the shape is");
      }
      work(() -> {
        copy.unbind();
        return copy;
      });
      for (final WorkReport after : List.of(work(copy::getParentKey), work(copy::getPreviousRevisionNumber), work(copy::getPrefixKey),
          work(copy::getHash))) {
        after.assertZero(EngineWorkCounters.ROW_SHAPE_LONGS, "the copy has everything")
             .assertZero(EngineWorkCounters.ROW_PAGE_LONGS, "the copy has everything");
      }
    }
  }
}
