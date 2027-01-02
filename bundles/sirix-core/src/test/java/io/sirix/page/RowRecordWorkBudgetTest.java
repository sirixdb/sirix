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
import it.unimi.dsi.fastutil.longs.LongArrayList;
import it.unimi.dsi.fastutil.longs.LongList;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.Isolated;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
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
  private @Nullable KeyValueLeafPage page;

  @AfterEach
  void closePage() {
    if (page != null) {
      page.close();
    }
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
    return rows(50, texts.stream().map(RowRecordFixture::text).toList());
  }

  private static List<RowRecordFixture> rows(final int kind, final List<byte[]> values) {
    final List<RowRecordFixture> records = new ArrayList<>();
    for (int row = 0; row < values.size(); row++) {
      final int root = 2 * row;
      records.add(new RowRecordFixture(root, 24, new long[] {FAR, root + 2, root - 1, root + 1, root + 1}, 1, 1, -1, -1,
          -1, 1, null));
      records.add(new RowRecordFixture(root + 1, kind, new long[] {root, -1, -1, -1, -1}, 0, 0, 1, 1, -1, 1,
          values.get(row)));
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
               // At most: where rows start, where their runs are, the run, the shape. It is counted as such.
               .assertExactly(EngineWorkCounters.ROW_PAGE_LONGS, 4, "a search")
               .assertExactly(EngineWorkCounters.ROW_SHAPE_LONGS, 1, "more than the head of the record");
  }

  /**
   * A text in its row takes the two longs of its column and one word, which has its start and both of its ends (FMT-264).
   * From eight to 24 bytes it is copied eight at a time; the last load may overlap. The platform copies other lengths.
   */
  @Test
  void aShortTextTakesOneLoadForEightBytes() {
    final int[] lengths = {7, 8, 9, 15, 16, 17, 23, 24, 25, 64, 65};
    final int[] loads = {0, 1, 2, 2, 2, 3, 3, 3, 0, 0, 0};
    final List<byte[]> texts = new ArrayList<>();
    for (int i = 0; i < lengths.length; i++) {
      texts.add(String.valueOf((char) ('a' + i)).repeat(lengths[i]).getBytes(StandardCharsets.US_ASCII));
    }
    final RowPage rows = open(texts(texts));
    reader.moveTo(rows, 1);
    reader.text(); // the places of the shape are known from here on
    final long find = pageLongs(reader::text);
    assertEquals(3, find, "loads for the place of a text");
    for (int i = 0; i < lengths.length; i++) {
      reader.moveTo(rows, 2 * i + 1);
      final long loaded = pageLongs(reader::text);
      assertArrayEquals(texts.get(i), reader.text());
      assertEquals(loads[i], loaded - find, "loads for a text of " + lengths[i] + " bytes");
    }
  }

  /**
   * A text that the page has written out for its row (FMT-278) needs half of its value, the loads for its bytes, and one for
   * its length if it is a number.
   */
  @Test
  void aPackedTextOfTheNextRowTakesTheLoadsOfItsBytes() {
    for (final boolean numbers : new boolean[] {true, false}) {
      final List<byte[]> texts = new ArrayList<>();
      for (int row = 0; row < 200; row++) {
        final int number = row * row * 40_009;
        texts.add((numbers
            ? Integer.toString(number)
            : String.format("%012x", number * 9L)).getBytes(StandardCharsets.US_ASCII));
      }
      final RowPage rows = open(texts(texts));
      reader.moveTo(rows, 1);
      // Two more for the places of the shape.
      assertEquals(2 + loadsOfPacked(texts.getFirst(), numbers), pageLongs(reader::text));
      for (int row = 0; row < texts.size(); row++) {
        reader.moveTo(rows, 2 * row + 1);
        final byte[] text = texts.get(row);
        final long loads = loadsOfPacked(text, numbers);
        assertEquals(loads, pageLongs(() -> assertArrayEquals(text, reader.text())), "loads for the text of row " + row);
        assertEquals(loads, pageLongs(() -> assertTrue(reader.isText(text))), "loads to compare the text of row " + row);
      }
      closePage();
    }
  }

  /** A packed text of a dictionary needs both halves of its value, its code and its length. */
  @Test
  void aPackedTextOfADictionaryTakesFourLoadsAndThoseOfItsBytes() {
    final List<byte[]> texts = new ArrayList<>();
    for (int row = 0; row < 200; row++) {
      texts.add(Integer.toString(1_000_003 * (1 + row * row % 7)).getBytes(StandardCharsets.US_ASCII));
    }
    final RowPage rows = open(texts(texts));
    reader.moveTo(rows, 1);
    reader.text(); // the places of the shape are known from here on
    for (int row = 0; row < texts.size(); row++) {
      reader.moveTo(rows, 2 * row + 1);
      final byte[] text = texts.get(row);
      assertEquals(4, pageLongs(() -> assertArrayEquals(text, reader.text())), "loads for the text of row " + row);
    }
  }

  /**
   * A packed decimal stays packed. It needs both halves of its value and its number; in a dictionary its code and the
   * smallest number of the column as well.
   */
  @Test
  void aPackedDecimalTakesThreeLoadsAndFiveFromADictionary() {
    for (final boolean dictionary : new boolean[] {false, true}) {
      final List<BigDecimal> numbers = new ArrayList<>();
      for (int row = 0; row < 200; row++) {
        numbers.add(BigDecimal.valueOf(dictionary
            ? 1_234_567_891L * (1 + row % 5)
            : 40_009L * row, 2));
      }
      final RowPage rows = open(rows(49, PackedColumnFixture.decimals(
          numbers.stream().map(BigDecimal::toString).toArray(String[]::new))));
      reader.moveTo(rows, 1);
      reader.numberValue(); // the places of the shape are known from here on
      for (int row = 0; row < numbers.size(); row++) {
        reader.moveTo(rows, 2 * row + 1);
        final BigDecimal number = numbers.get(row);
        assertEquals(dictionary
            ? 5
            : 3, pageLongs(() -> assertEquals(number, reader.numberValue())), "loads for the number of row " + row);
      }
      closePage();
    }
  }

  private static long loadsOfPacked(final byte[] text, final boolean number) {
    return (text.length < Long.BYTES
        ? 0
        : (text.length + Long.BYTES - 1) / Long.BYTES) + (number
            ? 2
            : 1);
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
    for (final RowRecordFixture fixture : RowPageReaderConformanceTest.objects(5, 3)) {
      records.add(new RowRecordFixture(fixture.slot(), fixture.kind(), fixture.links(), fixture.children(),
          fixture.descendants(), fixture.name(), fixture.path(), fixture.previous(), 1 + fixture.slot() / 4,
          fixture.value()));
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
      records.add(new RowRecordFixture(slot, 25, new long[] {-1, -1, -1, FAR + 3L * slot, FAR + 7L * slot}, 2_000L
          + slot,
          9_000L + slot, 0, 1, -1, 1, null));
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
      assertEquals(direct, pageLongs(() -> assertEquals(2_000L + here, reader.childCount())), "children " + slot);
      assertEquals(direct, pageLongs(() -> assertEquals(9_000L + here, reader.descendantCount())), "all " + slot);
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

  /** A copy keeps no place in the list. It asks where its shape is, where the list is, looks for the key and takes the value. */
  @Test
  void aCopyFindsTheFirstListedValueWithoutASearch() {
    final int count = 200;
    final List<RowRecordFixture> records = new ArrayList<>();
    for (int slot = 0; slot < count; slot++) {
      records.add(new RowRecordFixture(slot, 25, new long[] {-1, -1, -1, FAR + 3L * slot, FAR + 7L * slot}, 2, 9, 0, 1,
          -1, 1, null));
    }
    final RowPage rows = open(records);
    reader.moveTo(rows, 0);
    final long first = reader.run();
    assertEquals(1 + 2 + 1 + 1, pageLongs(() -> assertEquals(FAR, rows.firstChildKeyOfCopy(first, 0))));
    reader.moveTo(rows, count - 1);
    final long last = reader.run();
    assertEquals(1 + 2 + 1 + 9 + 1,
        pageLongs(() -> assertEquals(FAR + 3L * (count - 1), rows.firstChildKeyOfCopy(last, count - 1))));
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

  /**
   * The label of a record is put together out of that of the root of its row and a step for each record on the way there. The way
   * is gone twice, because the label is written from its end.
   */
  @Test
  void aLabelTakesTwoLoadsForEachRecordOnTheWayToTheRootOfItsRow() {
    final List<RowRecordFixture> records = new ArrayList<>();
    final int depth = 4; // a row is no deeper
    int[] label = {17, 33};
    for (int slot = 0; slot < depth; slot++) {
      records.add(element(slot, new long[] {slot == 0
          ? FAR
          : slot - 1, -1, -1, slot == depth - 1
              ? -1
              : slot + 1, slot == depth - 1
                  ? -1
                  : slot + 1}, new long[0]).withLabel(label));
      label = Arrays.copyOf(label, label.length + 1);
      label[label.length - 1] = 17;
    }
    final RowPage rows = open(records);
    for (int slot = 0; slot < depth; slot++) {
      reader.moveTo(rows, slot);
      final byte[] expected = records.get(slot).labelBytes();
      assertEquals(13 + 2 * slot, pageLongs(() -> assertArrayEquals(expected, reader.label())), "the label of slot " + slot);
    }
  }

  /** The key of an attribute that is far away from its element: where the list is, the look for the element, and the value. */
  @Test
  void aFarAttributeIsThreeLoadsWhereTheListIsShort() {
    final long[] near = {FAR + 1, 1, 2};
    final long[] far = {FAR + 1, 1, FAR + 2};
    assertEquals(3, loadsForKeys(far) - loadsForKeys(near));
  }

  private long loadsForKeys(final long[] attributes) {
    final RowPage rows = open(List.of(element(0, new long[] {-1, -1, -1, -1, -1}, attributes)));
    reader.moveTo(rows, 0);
    final LongList found = new LongArrayList();
    final long loads = pageLongs(() -> rows.addKeysOfCopy(reader.run(), 0, new LongArrayList(), found));
    assertEquals(LongList.of(attributes), found);
    page.close();
    return loads;
  }

  private static RowRecordFixture element(final int slot, final long[] links, final long[] attributes) {
    return new RowRecordFixture(slot, 1, links, links[3] < 0
        ? 0
        : 1, -1, 1, 1, -1, 1, null, new RowRecordFixture.Xml(-1, -1, new long[0], attributes), 0, null);
  }

  private static long linksCheckedToOpen(final long pageKey, final List<RowRecordFixture> records) {
    final ShapeAppender shapes = new ShapeAppender(ShapeTable.EMPTY);
    final byte[] image = RowPageReaderConformanceTest.image(pageKey, records, shapes);
    final long before = RowFormDiagnostics.linksChecked();
    RowPageReaderPropertyTest.open(image, shapes.table()).close();
    return RowFormDiagnostics.linksChecked() - before;
  }

  /**
   * A link of a shape leads at most 64 node keys back, so only those of the first 64 slots of page 0 can lead in front of
   * node 0. The parents of the rows are node 0, which no code can lead in front of.
   */
  @Test
  void onlyTheLinksOfTheFirstSlotsAreCheckedWhenAPageIsOpened() {
    final List<RowRecordFixture> records = new ArrayList<>();
    int expected = 0;
    for (int root = 2; root < 1_000; root += 4) {
      records.add(new RowRecordFixture(root, 24, new long[] {0, -1, -1, root + 1, root + 3}, 3, 3, -1, -1, -1, 1, null));
      final int[] links = {2, 2, 3, 2}; // both children; the parent and the siblings that a field has
      for (int field = 0; field < 3; field++) {
        final int slot = root + 1 + field;
        records.add(new RowRecordFixture(slot, 53, new long[] {root, field == 2
            ? -1
            : slot + 1, field == 0
                ? -1
                : slot - 1, -1, -1}, 0, 0, field, field + 1, -1, 1, null));
      }
      for (int slot = root; slot < Math.min(64, root + 4); slot++) {
        expected += links[slot - root];
      }
    }
    assertEquals(expected, linksCheckedToOpen(0, records));
    assertEquals(16 * 9 - 5, expected);
  }

  /**
   * The links in a lane are looked at one by one only if the base of the lane and a code with as many bits as the lane has
   * could lead behind the largest node key.
   */
  @ParameterizedTest
  @ValueSource(ints = {0, 1, 3, 7})
  void theLinksOfALaneAreCheckedOnlyIfOneCouldBeWrong(final int width) {
    final int rows = 256;
    final long last = Long.MAX_VALUE - 1_024 - (1L << width);
    for (final long base : new long[] {0, 5_000, last - 1, last, last + 1}) {
      final List<RowRecordFixture> records = new ArrayList<>();
      for (int row = 0; row < rows; row++) {
        records.add(new RowRecordFixture(2 * row, 25, new long[] {base + (row & (1 << width) - 1), -1, -1, -1, -1}, 0, 0, 0,
            1, -1, 1, null));
      }
      assertEquals(base > last
          ? rows
          : 0, linksCheckedToOpen(1, records), "base " + base);
    }
  }
}
