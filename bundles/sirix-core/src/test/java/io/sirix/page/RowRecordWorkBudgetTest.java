/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page;

import io.sirix.budget.EngineWorkCounters;
import io.sirix.budget.WorkCapture;
import io.sirix.page.row.RowFormDiagnostics;
import io.sirix.page.row.RowPage;
import io.sirix.page.row.RowRecord;
import io.sirix.page.row.RowRecordFixture;
import io.sirix.page.row.ShapeAppender;
import io.sirix.page.row.ShapeTable;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.Isolated;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * FMT-272, <em>Work</em>, for one record: what a reader loads to stand on it and to read from it. The answers would be
 * the same with more loads, so no other test sees them.
 */
@Verifies("FMT-272")
@Isolated
final class RowRecordWorkBudgetTest {

  private static final int FAR = 5_000_000;

  private final RowRecord reader = new RowRecord();
  private KeyValueLeafPage page;

  @AfterEach
  void closePage() {
    page.close();
  }

  private RowPage open(final List<RowRecordFixture> records) {
    assertTrue(RowFormDiagnostics.ENABLED, "run with -Dsirix.rowform.workDiag=true");
    final ShapeAppender shapes = new ShapeAppender(ShapeTable.EMPTY);
    final byte[] image = RowPageReaderConformanceTest.image(0, records, shapes);
    page = RowPageReaderPropertyTest.open(image, shapes.table());
    return page.rows();
  }

  private static long pageLongs(final Runnable read) {
    final long before = RowFormDiagnostics.pageLongs();
    read.run();
    return RowFormDiagnostics.pageLongs() - before;
  }

  /** A row for each value: an object with one field. */
  private static List<RowRecordFixture> texts(final List<byte[]> texts) {
    final List<RowRecordFixture> records = new ArrayList<>();
    for (int row = 0; row < texts.size(); row++) {
      final int root = 2 * row;
      records.add(new RowRecordFixture(root, 24, new long[] {FAR, root + 2, root - 1, root + 1, root + 1}, 1, 1, -1, -1,
          -1, 1, null));
      records.add(new RowRecordFixture(root + 1, 50, new long[] {root, -1, -1, -1, -1}, 0, 0, 1, 1, -1, 1,
          RowRecordFixture.text(texts.get(row))));
    }
    return records;
  }

  @Test
  void aStepInARowOrToTheNextOneLikeItReadsNothingFromThePage() throws Exception {
    final RowPage rows = open(RowPageReaderConformanceTest.objects(5, 3));
    reader.moveTo(rows, 0);
    for (int slot = 1; slot < 20; slot++) {
      final int to = slot;
      WorkCapture.of(EngineWorkCounters.ROW_READS)
                 .run(() -> reader.moveTo(rows, to))
                 .assertExactly(EngineWorkCounters.ROW_LOOKUPS, 0, "a search for the row of slot " + to)
                 .assertExactly(EngineWorkCounters.ROW_PAGE_LONGS, 0, "a load for slot " + to)
                 .assertExactly(EngineWorkCounters.ROW_SHAPE_LONGS, 1, "more than the head of the record at " + to);
    }
    WorkCapture.of(EngineWorkCounters.ROW_READS)
               .run(() -> reader.moveTo(rows, 3))
               .assertExactly(EngineWorkCounters.ROW_LOOKUPS, 1, "a row in front needs a search")
               .assertExactly(EngineWorkCounters.ROW_SHAPE_LONGS, 1, "more than the head of the record");
  }

  /** Eight bytes at a time from eight to 64 bytes; the last load may overlap. Other lengths are copied by the platform. */
  @Test
  void aShortTextTakesOneLoadForEightBytes() {
    final int[] lengths = {7, 8, 9, 15, 16, 17, 24, 63, 64, 65};
    final int[] loads = {0, 1, 2, 2, 2, 3, 3, 8, 8, 0};
    final List<byte[]> texts = new ArrayList<>();
    for (int i = 0; i < lengths.length; i++) {
      texts.add(String.valueOf((char) ('a' + i)).repeat(lengths[i]).getBytes(StandardCharsets.US_ASCII));
    }
    final RowPage rows = open(texts(texts));
    reader.moveTo(rows, 1);
    reader.text(); // the places of the shape are known from here on
    final long find = pageLongs(reader::text);
    for (int i = 0; i < lengths.length; i++) {
      reader.moveTo(rows, 2 * i + 1);
      final long loaded = pageLongs(reader::text);
      assertArrayEquals(texts.get(i), reader.text());
      assertEquals(loads[i], loaded - find, "loads for a text of " + lengths[i] + " bytes");
    }
  }

  @Test
  void theRevisionsOfAPageThatHasOnePairAreReadOnce() {
    final RowPage rows = open(RowPageReaderConformanceTest.objects(5, 3));
    reader.moveTo(rows, 0);
    // Two for the places of the shape, and the base and the form of both lanes.
    assertEquals(2 + 4, pageLongs(reader::previousRevision));
    for (int slot = 0; slot < 20; slot++) {
      reader.moveTo(rows, slot);
      assertEquals(0, pageLongs(() -> assertEquals(-1, reader.previousRevision())));
      assertEquals(0, pageLongs(() -> assertEquals(1, reader.lastModifiedRevision())));
    }
  }

  @Test
  void theRevisionsOfARowAreReadOnce() {
    final List<RowRecordFixture> records = new ArrayList<>();
    for (final RowRecordFixture record : RowPageReaderConformanceTest.objects(5, 3)) {
      records.add(new RowRecordFixture(record.slot(), record.kind(), record.links(), record.children(),
          record.descendants(), record.name(), record.path(), record.previous(), 1 + record.slot() / 4, record.value()));
    }
    final RowPage rows = open(records);
    for (int row = 0; row < 5; row++) {
      final int last = 1 + row;
      reader.moveTo(rows, 4 * row);
      // As above, but for the places after the first row, and two for the code of each lane and what it stands for.
      assertEquals((row == 0
          ? 2
          : 0) + 4 + 2 * 2, pageLongs(() -> assertEquals(last, reader.lastModifiedRevision())));
      for (int slot = 0; slot < 4; slot++) {
        reader.moveTo(rows, 4 * row + slot);
        assertEquals(0, pageLongs(() -> assertEquals(last, reader.lastModifiedRevision())));
      }
    }
  }

  /**
   * The listed values of a record stand side by side, and those of the record behind it follow. A container whose children
   * are far away has four: both links and both counts.
   */
  @Test
  void theListedValueBehindTheLastOneIsFoundWithoutASearch() {
    final int count = 16;
    final List<RowRecordFixture> records = new ArrayList<>();
    for (int slot = 0; slot < count; slot++) {
      records.add(new RowRecordFixture(slot, 25, new long[] {-1, -1, -1, FAR + 3L * slot, FAR + 7L * slot}, 2_000 + slot,
          9_000 + slot, 0, 1, -1, 1, null));
    }
    final RowPage rows = open(records);
    reader.moveTo(rows, 0);
    reader.firstChildKey();
    final long direct = pageLongs(() -> assertEquals(FAR, reader.lastChildKey()));
    assertEquals(3, direct, "where the list is, the key in it, and the value");
    assertEquals(direct, pageLongs(() -> assertEquals(2_000, reader.childCount())));
    assertEquals(direct, pageLongs(() -> assertEquals(9_000, reader.descendantCount())));
    for (int slot = 1; slot < count; slot++) {
      final int here = slot;
      reader.moveTo(rows, slot);
      assertEquals(direct, pageLongs(() -> assertEquals(FAR + 3L * here, reader.firstChildKey())), "first " + slot);
      assertEquals(direct, pageLongs(() -> assertEquals(FAR + 7L * here, reader.lastChildKey())), "last " + slot);
      assertEquals(direct, pageLongs(() -> assertEquals(2_000 + here, reader.childCount())), "children " + slot);
      assertEquals(direct, pageLongs(() -> assertEquals(9_000 + here, reader.descendantCount())), "all " + slot);
    }
  }

  /**
   * Whoever goes up the tree comes back to the root of the document and to the list below it again and again, and their
   * values are the first ones of page 0. So the first value is found with one more look, and the one behind it with none.
   */
  @Test
  void theFirstListedValueIsFoundWithoutASearch() {
    final int count = 200;
    final List<RowRecordFixture> records = new ArrayList<>();
    for (int slot = 0; slot < count; slot++) {
      records.add(new RowRecordFixture(slot, 25, new long[] {-1, -1, -1, FAR + 3L * slot, FAR + 7L * slot}, 2, 9, 0, 1,
          -1, 1, null));
    }
    final RowPage rows = open(records);
    reader.moveTo(rows, 0);
    reader.firstChildKey();
    final long direct = pageLongs(reader::lastChildKey);
    reader.moveTo(rows, count - 1);
    // Somewhere in the list, by a search that halves the 799 entries behind the first one: nine or ten steps.
    assertEquals(direct + 1 + 9, pageLongs(() -> assertEquals(FAR + 3L * (count - 1), reader.firstChildKey())));
    reader.moveTo(rows, 0);
    assertEquals(direct + 1, pageLongs(() -> assertEquals(FAR, reader.firstChildKey())));
    assertEquals(direct, pageLongs(() -> assertEquals(FAR, reader.lastChildKey())));
  }

  @Test
  void aLinkInsideTheRowIsOneLongOfItsShape() throws Exception {
    final RowPage rows = open(RowPageReaderConformanceTest.objects(5, 3));
    reader.moveTo(rows, 1);
    WorkCapture.of(EngineWorkCounters.ROW_READS)
               .run(() -> assertEquals(2, reader.rightSiblingKey()))
               .assertExactly(EngineWorkCounters.ROW_SHAPE_LONGS, 1, "the right sibling")
               .assertExactly(EngineWorkCounters.ROW_PAGE_LONGS, 0, "the right sibling");
  }
}
