/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page;

import io.sirix.page.row.RowFormDiagnostics;
import io.sirix.page.row.RowLanes;
import io.sirix.page.row.RowPage;
import io.sirix.page.row.RowRecord;
import io.sirix.page.row.RowRecordFixture;
import io.sirix.page.row.ShapeAppender;
import io.sirix.page.row.ShapeTable;
import io.sirix.page.row.ValueClass;
import io.sirix.spec.Verifies;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.lang.foreign.MemorySegment;
import java.lang.foreign.ValueLayout;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.BitSet;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.function.LongSupplier;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * FMT-279, rule 6 and <em>Work</em>: which bytes of a loaded page a scan depends on. Each byte is
 * changed in turn; those that change the answer lie in the few lines that the table allows.
 */
@Verifies("FMT-279")
final class RowLanesReadSetTest {

  private static final int NUMBER = 1;
  private static final int TEXT = 2;
  private static final int OWN = 3;
  private static final int ABSENT = 9;
  private static final int LINE = 64;
  private static final int SHAPES = 3;
  private static final int LINES_OF_SHAPES = (SHAPES + 3) / 4 + 1;

  private KeyValueLeafPage page;
  private RowPage rows;
  private MemorySegment memory;
  private long rowsOfNumber;
  private long rowsOfTexts;

  /**
   * Rows of three shapes: an object with a number and two texts, one without the number, one with the
   * number alone.
   */
  @BeforeEach
  void openPage() {
    final List<RowRecordFixture> records = new ArrayList<>();
    int slot = 0;
    for (int row = 0; slot < 1_000; row++) {
      final int root = slot;
      final boolean number = row % 3 != 1;
      final boolean texts = row % 3 != 2;
      final int last = root + (number
          ? 1
          : 0)
          + (texts
              ? 2
              : 0);
      records.add(new RowRecordFixture(slot++, 24, new long[] {5_000, last + 1, -1, root + 1, last}, (long) last - root,
          (long) last - root, 0, 0, -1, 3, null));
      if (number) {
        records.add(field(slot, 49, root, last, NUMBER, RowRecordFixture.number(2, 7L * row)));
        slot++;
        rowsOfNumber++;
      }
      if (texts) {
        rowsOfTexts++;
        records.add(field(slot, 50, root, last, TEXT, RowRecordFixture.text("word " + row % 4)));
        slot++;
        records.add(field(slot, 50, root, last, OWN, RowRecordFixture.text("own text " + row)));
        slot++;
      }
    }
    final ShapeAppender shapes = new ShapeAppender(ShapeTable.EMPTY);
    final KeyValueLeafPage slotted = RowPageFixture.page(0, 3, records);
    page =
        RowPageReaderPropertyTest.open(RowPageRoundTrip.encode(RowPageFixture.CONFIG, slotted, shapes), shapes.table());
    slotted.close();
    rows = page.rows();
    assertNotNull(rows);
    final RowLanes lanes = RowLanes.ofField(NUMBER, -1);
    assertTrue(lanes.open(rows) == 2, "shapes with the number");
    lanes.lane(0, 0);
    memory = lanes.memory();
  }

  private static RowRecordFixture field(final int slot, final int kind, final int root, final int last, final int name,
      final byte[] value) {
    return new RowRecordFixture(slot, kind, new long[] {root, slot == last
        ? -1
        : slot + 1,
        slot == root + 1
            ? -1
            : slot - 1,
        -1, -1}, 0, 0, name, name, -1, 3, value);
  }

  @AfterEach
  void closePage() {
    page.close();
  }

  /** The bytes that change the answer when they are changed. */
  private BitSet bytesOf(final LongSupplier scan) {
    final long answer = scan.getAsLong();
    final BitSet read = new BitSet();
    for (int at = 0; at < memory.byteSize(); at++) {
      final byte old = memory.get(ValueLayout.JAVA_BYTE, at);
      memory.set(ValueLayout.JAVA_BYTE, at, (byte) ~old);
      try {
        if (scan.getAsLong() != answer) {
          read.set(at);
        }
      } catch (final RuntimeException _) {
        read.set(at);
      }
      memory.set(ValueLayout.JAVA_BYTE, at, old);
    }
    assertEquals(answer, scan.getAsLong());
    return read;
  }

  private static int lines(final BitSet bytes) {
    int lines = 0;
    for (int at = bytes.nextSetBit(0); at >= 0; at = bytes.nextSetBit((at / LINE + 1) * LINE)) {
      lines++;
    }
    return lines;
  }

  @Test
  void aPageWithoutTheNameIsSkippedAfterItsShapes() {
    final RowLanes lanes = RowLanes.ofField(ABSENT, -1);
    final BitSet read = bytesOf(() -> 31L * lanes.open(rows) + lanes.otherCount() + (lanes.hasName()
        ? 1_000
        : 0));
    assertTrue(!read.isEmpty() && lines(read) <= LINES_OF_SHAPES,
        "a scan for a name that no shape has depends on the bytes " + read);
  }

  @Test
  void theRowsOfAWholePageAreCountedFromItsShapes() {
    final ShapeAppender shapes = new ShapeAppender(ShapeTable.EMPTY);
    try (KeyValueLeafPage ofOneShape = RowPageReaderPropertyTest.open(
        RowPageReaderConformanceTest.image(0, RowPageReaderConformanceTest.objects(170, 5), shapes), shapes.table())) {
      final RowLanes lanes = RowLanes.ofField(1, -1);
      assertEquals(1, lanes.open(ofOneShape.rows()));
      assertEquals(170, lanes.rows(0));
      memory = lanes.memory();
      final BitSet read =
          bytesOf(() -> 1_000_000L * lanes.open(ofOneShape.rows()) + 1_000L * lanes.rows(0) + lanes.liveCount(0));
      assertTrue(!read.isEmpty() && lines(read) <= 2, "the number of rows depends on the bytes " + read);
    }
  }

  /**
   * Whichever way the shapes come in a page, the rows of each are known from the shapes, the header of
   * the body and the codes of the shapes. The runs of the page, eight bytes for one or more rows, are
   * not asked for.
   */
  @ParameterizedTest
  @CsvSource({"1, 40", "8, 8", "9, 9", "40, 40", "2, 3", "3, 20", "8, 21", "2, 64", "2, 65", "5, 200", "8, 300"})
  void theRowsOfEachShapeAreCountedWithoutTheRuns(final int shapesOfPage, final int rowsOfPage) {
    final List<RowRecordFixture> records = new ArrayList<>();
    final int[] rowsOf = new int[shapesOfPage];
    for (int row = 0; row < rowsOfPage; row++) {
      final int root = 3 * row;
      final int shape = row % shapesOfPage;
      rowsOf[shape]++;
      records.add(new RowRecordFixture(root, 24, new long[] {5_000, root + 3, -1, root + 1, root + 2}, 2, 2, 0, 0, -1,
          3, null));
      records.add(field(root + 1, 49, root, root + 2, NUMBER, RowRecordFixture.number(2, row)));
      records.add(field(root + 2, 49, root, root + 2, 100 + shape, RowRecordFixture.number(2, row)));
    }
    final ShapeAppender shapes = new ShapeAppender(ShapeTable.EMPTY);
    final KeyValueLeafPage slotted = RowPageFixture.page(0, 3, records);
    try (slotted; KeyValueLeafPage ofShapes = RowPageReaderPropertyTest.open(
        RowPageRoundTrip.encode(RowPageFixture.CONFIG, slotted, shapes), shapes.table())) {
      final RowPage opened = ofShapes.rows();
      final RowLanes lanes = RowLanes.ofField(NUMBER, -1);
      assertEquals(shapesOfPage, lanes.open(opened));
      for (int group = 0; group < shapesOfPage; group++) {
        assertEquals(rowsOf[group], lanes.rows(group), "rows of the shape " + group);
        assertEquals(rowsOf[group], lanes.liveCount(group), "live rows of the shape " + group);
      }
      memory = lanes.memory();
      final BitSet read = bytesOf(() -> {
        long answer = lanes.open(opened);
        for (int group = 0; group < shapesOfPage; group++) {
          answer = 1_031 * (1_031 * answer + lanes.rows(group)) + lanes.liveCount(group);
        }
        return answer;
      });
      final int codeWidth = Integer.SIZE - Integer.numberOfLeadingZeros(shapesOfPage - 1);
      final int bound = 2 * Integer.BYTES * shapesOfPage + Long.BYTES + (rowsOfPage * codeWidth + 7) / 8;
      assertTrue(!read.isEmpty() && read.cardinality() <= bound,
          "the rows depend on " + read.cardinality() + " bytes, and may read " + bound + ": " + read);
    }
  }

  @Test
  void aSumDependsOnTheShapesAndOnTheLanesOfItsNumberOnly() {
    final RowLanes lanes = RowLanes.ofField(NUMBER, -1);
    final long[] numbers = new long[1_024];
    int width = 0;
    for (int group = 0; group < lanes.open(rows); group++) {
      assertEquals(ValueClass.INTEGER, lanes.lane(group, 0));
    }
    final BitSet read = bytesOf(() -> {
      long sum = 0;
      final int groups = lanes.open(rows);
      for (int group = 0; group < groups; group++) {
        if (lanes.lane(group, 0) != ValueClass.INTEGER) {
          return -1;
        }
        lanes.numbers(group, numbers);
        for (int row = 0; row < lanes.rows(group); row++) {
          sum += numbers[row];
        }
      }
      return sum;
    });
    for (long largest = 7 * (rowsOfNumber * 3 / 2); largest != 0; largest >>>= 1) {
      width++;
    }
    // The word of a row with texts holds the lengths and the place of its own text, and the code of the
    // other: at most
    // 40 bits more. Two lanes, each on one more line than its bits fill; the codes of the shapes have
    // two bits a row.
    final int bound = LINES_OF_SHAPES + 2 + 2 * (1 + 1) + (int) (rowsOfNumber * (width + 40) / 512) + 1;
    assertTrue(read.cardinality() > rowsOfNumber, "the sum depends on " + read.cardinality() + " bytes only");
    assertTrue(lines(read) <= bound, "a sum depends on " + lines(read) + " lines, and may read " + bound);
    assertTrue(lines(read) < memory.byteSize() / LINE / 2,
        "a sum depends on " + lines(read) + " lines of " + memory.byteSize() / LINE);
  }

  /** Rule 5: when a path has a dictionary, which texts it has depends on that dictionary and on no row. */
  @Test
  void theTextsOfAPathWithADictionaryDoNotDependOnTheRows() {
    new RowRecord().moveToRow(rows, 0); // the places of the values are written
    final RowLanes texts = RowLanes.ofField(TEXT, TEXT);
    final long[] found = new long[1_024];
    final long[] taken = new long[16];
    final int[] count = new int[1];
    final BitSet read = bytesOf(() -> {
      Arrays.fill(taken, 0);
      long sum = texts.open(rows);
      count[0] = texts.textsOfPage(found, taken);
      for (int i = 0; i < count[0]; i++) {
        for (int at = 0; at < found[i] >>> 32; at++) {
          sum = 31 * sum + texts.memory().get(ValueLayout.JAVA_BYTE, (found[i] & 0xFFFF_FFFFL) + at);
        }
      }
      return 31 * sum + taken[0];
    });
    assertEquals(4, count[0]);
    assertEquals(0b11, taken[0]);
    // Four texts of six letters and five offsets of five bits, on two lines each at most, and the two longs of one value.
    assertTrue(lines(read) <= LINES_OF_SHAPES + 2 + 2 + 2 + 1, () -> "the texts depend on " + lines(read) + " lines");
  }

  /** Rule 5: once a scan has found that all rows of a page are live, the next one looks at no row and at no code of one. */
  @Test
  void theTextsOfAPageThatIsKnownToBeWholeDependOnItsShapesAndTheDictionary() {
    new RowRecord().moveToRow(rows, 0); // the places of the values are written
    final long[] found = new long[1_024];
    RowLanes.ofField(TEXT, TEXT).open(rows);
    final RowLanes texts = RowLanes.ofField(TEXT, TEXT);
    final int[] count = new int[1];
    final BitSet read = bytesOf(() -> {
      count[0] = texts.textsOfWholePage(rows, found);
      long sum = 0;
      for (int i = 0; i < count[0]; i++) {
        for (int at = 0; at < found[i] >>> 32; at++) {
          sum = 31 * sum + texts.memory().get(ValueLayout.JAVA_BYTE, (found[i] & 0xFFFF_FFFFL) + at);
        }
      }
      return sum;
    });
    assertEquals(4, count[0]);
    // The texts and their offsets on two lines each at most, and the two longs of one value.
    assertTrue(lines(read) <= LINES_OF_SHAPES + 2 + 2 + 1, () -> "the texts depend on " + lines(read) + " lines");
  }

  @Test
  void aSearchInADictionaryDoesNotDependOnOtherTexts() {
    final RowLanes texts = RowLanes.ofField(TEXT, -1);
    final RowLanes own = RowLanes.ofField(OWN, -1);
    own.open(rows);
    own.lane(0, 0);
    assertEquals(0, own.different());
    final BitSet ofOthers = new BitSet();
    for (int row = 0; row < own.rows(0); row++) {
      final long text = own.textOfRow(row);
      ofOthers.set((int) text, (int) text + (int) (text >>> 32));
    }
    final long[] codes = new long[1_024];
    final BitSet read = bytesOf(() -> {
      texts.open(rows);
      long sum = texts.lane(0, 0);
      for (int code = 0; code < texts.different(); code++) {
        final long text = texts.textOfCode(code);
        for (int i = 0; i < text >>> 32; i++) {
          sum = 31 * sum + texts.memory().get(ValueLayout.JAVA_BYTE, (int) text + i);
        }
      }
      texts.codes(0, codes);
      for (int row = 0; row < texts.rows(0); row++) {
        sum = 31 * sum + codes[row];
      }
      return sum;
    });
    assertTrue(!read.isEmpty() && !ofOthers.isEmpty(), "nothing was read");
    read.and(ofOthers);
    assertEquals(new BitSet(), read, "bytes of texts that rows have for themselves");
  }

  private long textsAtOnce(final int name, final int path, final Set<Long> found) {
    final RowLanes texts = RowLanes.ofField(name, path);
    texts.open(rows);
    final long[] places = new long[1_024];
    final long[] taken = new long[16];
    final long before = RowFormDiagnostics.pageLongs();
    final int count = texts.textsOfPage(places, taken);
    final long loaded = RowFormDiagnostics.pageLongs() - before;
    assertEquals(0b11, taken[0]);
    for (int i = 0; i < count; i++) {
      assertTrue(found.add(places[i]), "a text twice");
    }
    return loaded;
  }

  /** <em>Work</em>: a row costs one word at most, a path with a dictionary costs none, and a dictionary of two shapes gives its texts once. */
  @Test
  void theTextsOfAPageCostOneWordOfEachRowAtMost() {
    assertTrue(RowFormDiagnostics.ENABLED, "run with -Dsirix.rowform.workDiag=true");
    new RowRecord().moveToRow(rows, 0); // the places of the values are written
    final long wordsOfShapes = 2 * 4;
    final Set<Long> own = new HashSet<>();
    assertEquals(wordsOfShapes + rowsOfTexts, textsAtOnce(OWN, -1, own));
    assertEquals(rowsOfTexts, own.size());
    final Set<Long> ofRows = new HashSet<>();
    final long wordsOfTexts = 4 * 2; // an end and the one in front of it
    assertEquals(wordsOfShapes + rowsOfTexts + wordsOfTexts, textsAtOnce(TEXT, -1, ofRows));
    final Set<Long> ofPath = new HashSet<>();
    assertEquals(wordsOfShapes / 2 + 4 + 1, textsAtOnce(TEXT, TEXT, ofPath)); // of one shape, and each end once
    assertEquals(4, ofPath.size());
    assertEquals(ofPath, ofRows);
  }

  /** Rule 5 for a page whose rows all have one shape: its first scan has found out that they are live, without any code of a shape. */
  @Test
  void aPageOfOneShapeIsKnownToBeWholeAfterItsFirstScan() {
    final List<RowRecordFixture> records = new ArrayList<>();
    for (int root = 0; root < 400; root += 2) {
      records.add(new RowRecordFixture(root, 24, new long[] {5_000, root + 2, -1, root + 1, root + 1}, 1, 1, 0, 0, -1, 3, null));
      records.add(field(root + 1, 50, root, root + 1, TEXT, RowRecordFixture.text("word " + root % 6)));
    }
    final ShapeAppender shapes = new ShapeAppender(ShapeTable.EMPTY);
    try (KeyValueLeafPage ofOneShape =
        RowPageReaderPropertyTest.open(RowPageReaderConformanceTest.image(0, records, shapes), shapes.table())) {
      final RowPage opened = ofOneShape.rows();
      new RowRecord().moveToRow(opened, 1); // the places of the values are written
      final long[] found = new long[1_024];
      assertTrue(RowLanes.ofField(TEXT, TEXT).textsOfWholePage(opened, found) < 0, "nobody has looked at the rows");
      assertEquals(1, RowLanes.ofField(TEXT, TEXT).open(opened));
      assertEquals(3, RowLanes.ofField(TEXT, TEXT).textsOfWholePage(opened, found));
    }
  }
}
