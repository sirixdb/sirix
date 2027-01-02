/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page;

import io.sirix.node.Bytes;
import io.sirix.page.DocumentPageForms.Guess;
import io.sirix.page.row.RowPageEncoder;
import io.sirix.page.row.RowRecordFixture;
import io.sirix.page.row.ShapeAppender;
import io.sirix.page.row.ShapeTable;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.TreeMap;
import java.util.stream.IntStream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** FMT-265: a page whose first rows share no shape gets the slotted form, and its shapes are known when they come again. */
@Verifies("FMT-265")
final class RowsWithoutASharedShapeConformanceTest {

  /** Every page pays for its shapes with so many bytes, so that only the look at its first rows can decline it. */
  private static final long MUCH = 1L << 40;
  private static final String NOT_EXACT = "a record is not in the form that the row form gives back";

  /** Objects one behind the other, each with the names of its fields. The shape of its row is these names. */
  private static KeyValueLeafPage page(final List<List<Integer>> rows) {
    return page(rows, -1);
  }

  /** As {@link #page(List)}, where the value of one field, the record at {@code damaged}, has no row form. */
  private static KeyValueLeafPage page(final List<List<Integer>> rows, final int damaged) {
    final List<RowRecordFixture> records = new ArrayList<>();
    int slot = 1;
    for (final List<Integer> names : rows) {
      final int object = slot++;
      final int fields = names.size();
      records.add(new RowRecordFixture(object, 24, new long[] {1_000_000, 1_000_000L + object, -1, slot,
          slot + fields - 1}, fields, fields, 0, 0, -1, 1, null));
      for (int field = 0; field < fields; field++, slot++) {
        records.add(new RowRecordFixture(slot, 48, new long[] {object, field + 1 < fields
            ? slot + 1
            : -1, field == 0
                ? -1
                : slot - 1, -1, -1}, 0, 0, names.get(field), names.get(field), -1, 1, new byte[] {records.size() == damaged
                    ? (byte) 9
                    : 1}));
      }
    }
    return RowPageFixture.page(0, 1, records);
  }

  private static String write(final KeyValueLeafPage page, final ShapeAppender shapes) {
    return RowFormChoice.write(Bytes.elasticOffHeapByteBuffer(), RowPageFixture.CONFIG, page, 0, shapes, MUCH, 0);
  }

  /** Rows of so many records, each with a name that no other row has. */
  private static List<List<Integer>> different(final int rows, final int recordsOfRow, final int firstName) {
    return IntStream.range(0, rows)
                    .mapToObj(row -> IntStream.range(0, recordsOfRow - 1).mapToObj(field -> field == 0
                        ? firstName + row
                        : field).toList())
                    .toList();
  }

  private static String outcomeOf(final List<List<Integer>> rows, final ShapeAppender shapes) {
    try (final KeyValueLeafPage page = page(rows)) {
      final int known = shapes.table().size();
      final String reason = write(page, shapes);
      if (reason != null) {
        assertEquals(known, shapes.table().size());
      }
      return reason;
    }
  }

  @Test
  void sevenRowsSayNothingAndEightDo() {
    // All rows of the page end with it.
    assertNull(outcomeOf(different(7, 10, 1_000), new ShapeAppender(ShapeTable.EMPTY)));
    assertEquals(RowPageEncoder.NO_SHAPE_SHARED,
        outcomeOf(different(8, 10, 1_000), new ShapeAppender(ShapeTable.EMPTY)));
    // Of eight rows with 32 records the eighth ends with record 256, and only a page that has no other says so.
    assertEquals(RowPageEncoder.NO_SHAPE_SHARED,
        outcomeOf(different(8, 32, 1_000), new ShapeAppender(ShapeTable.EMPTY)));
    assertNull(outcomeOf(different(9, 32, 1_000), new ShapeAppender(ShapeTable.EMPTY)));
    // With 28 records nine rows end within 256.
    assertEquals(RowPageEncoder.NO_SHAPE_SHARED,
        outcomeOf(different(20, 28, 1_000), new ShapeAppender(ShapeTable.EMPTY)));
  }

  /** The last row of a page has ended, whatever a change of the page has marked beside its records. */
  @Test
  void thePageEndsWithItsLastRecord() {
    try (final KeyValueLeafPage page = page(different(8, 32, 1_000))) {
      page.markSlotForPreservation(3);
      assertEquals(RowPageEncoder.NO_SHAPE_SHARED, write(page, new ShapeAppender(ShapeTable.EMPTY)));
    }
  }

  /** A record that the row form cannot give back is the reason wherever it stands. */
  @ParameterizedTest
  @ValueSource(ints = {5, 255, 256, 257, 700})
  void aRecordThatHasNoRowFormIsTheReason(final int slot) {
    final List<RowRecordFixture> records = new ArrayList<>();
    for (int at = 0; at < 800; at++) {
      records.add(new RowRecordFixture(at, 48, new long[] {-1, -1, -1, -1, -1}, 0, 0, 1, 1, -1, 1, new byte[] {at == slot
          ? (byte) 9
          : 1}));
    }
    try (final KeyValueLeafPage page = RowPageFixture.page(0, 1, records)) {
      final String reason = write(page, new ShapeAppender(ShapeTable.EMPTY));
      assertEquals(NOT_EXACT, reason);
    }
  }

  /** What stands behind the first 256 records is not looked at, whatever it shares. */
  @Test
  void rowsBehindTheFirst256RecordsSayNothing() {
    final List<List<Integer>> rows = new ArrayList<>(different(26, 10, 1_000));
    for (int row = 0; row < 60; row++) {
      rows.add(List.of(1, 2, 3, 4, 5, 6, 7, 8, 9));
    }
    assertEquals(RowPageEncoder.NO_SHAPE_SHARED, outcomeOf(rows, new ShapeAppender(ShapeTable.EMPTY)));
  }

  /** One known row of eight is enough, one of nine is not, and it takes two of sixteen. */
  @Test
  void oneRowOfEightHasToHaveAKnownShape() {
    final List<Integer> known = List.of(7, 8, 9);
    for (final int rows : new int[] {8, 9, 15, 16, 17, 24, 25}) {
      for (int repeated = 0; repeated <= 4; repeated++) {
        // In front, so that one of them is among the first 64 records.
        final List<List<Integer>> page = new ArrayList<>(Collections.nCopies(repeated, known));
        page.addAll(different(rows - repeated, 6, 1_000));
        final ShapeAppender inTable = new ShapeAppender(ShapeTable.EMPTY);
        assertNull(outcomeOf(List.of(known), inTable));
        final boolean enough = repeated * 8 >= rows;
        assertEquals(enough, outcomeOf(page, inTable) == null, rows + " rows, " + repeated + " in the table");
        // Without the table the first of the equal rows is new.
        assertEquals((repeated - 1) * 8 >= rows, outcomeOf(page, new ShapeAppender(ShapeTable.EMPTY)) == null,
            rows + " rows, " + repeated + " equal ones");
      }
    }
  }

  /**
   * Eight new shapes that end within 64 records decide, whatever stands behind them. A row has ended when the
   * next one has begun, so the eighth row of 8 records has not, and one of 8 behind eight of 7 has not either.
   */
  @Test
  void eightNewShapesWithinTheFirst64RecordsDecide() {
    final List<Integer> known = List.of(1, 2, 3, 4, 5, 6, 7);
    for (final int recordsOfRow : new int[] {2, 7, 8, 9}) {
      for (int place = 0; place <= 8; place++) {
        final List<List<Integer>> rows = new ArrayList<>(different(place, recordsOfRow, 1_000));
        rows.addAll(Collections.nCopies(40, known));
        final ShapeAppender inTable = new ShapeAppender(ShapeTable.EMPTY);
        assertNull(outcomeOf(List.of(known), inTable));
        final boolean declined = place == 8 && recordsOfRow == 7;
        assertEquals(declined
            ? RowPageEncoder.NO_SHAPE_SHARED
            : null, outcomeOf(rows, inTable), place + " new shapes of " + recordsOfRow + " records");
      }
    }
  }

  /** No record behind the step that decides is read: one without a row form would be the reason. */
  @Test
  void aPageIsReadNoFurtherThanTheStepThatDecides() {
    assertEquals(RowPageEncoder.NO_SHAPE_SHARED, outcomeWithADamagedRecord(0, 64));
    assertEquals(RowPageEncoder.NO_SHAPE_SHARED, outcomeWithADamagedRecord(1, 256));
    assertEquals(NOT_EXACT, outcomeWithADamagedRecord(0, 62));
    assertEquals(NOT_EXACT, outcomeWithADamagedRecord(1, 255));
    assertEquals(NOT_EXACT, outcomeWithADamagedRecord(1, 64));
  }

  /** The reason of a page of objects of seven records, of which so many have a known shape. */
  private static String outcomeWithADamagedRecord(final int known, final int damaged) {
    final ShapeAppender shapes = new ShapeAppender(ShapeTable.EMPTY);
    final List<List<Integer>> rows = different(45, 7, 1_000);
    for (final List<Integer> row : rows.subList(0, known)) {
      assertNull(outcomeOf(List.of(row), shapes));
    }
    try (final KeyValueLeafPage page = page(rows, damaged)) {
      return write(page, shapes);
    }
  }

  @Test
  void aShapeThatComesAgainIsKnown() {
    final ShapeAppender shapes = new ShapeAppender(ShapeTable.EMPTY);
    assertEquals(RowPageEncoder.NO_SHAPE_SHARED, outcomeOf(different(20, 10, 1_000), shapes));
    assertFalse(shapes.hasNewShapes());
    assertEquals(RowPageEncoder.NO_SHAPE_SHARED, outcomeOf(different(20, 10, 2_000), shapes), "other shapes");
    assertNull(outcomeOf(different(20, 10, 1_000), shapes), "the shapes of the first page");
    assertEquals(20, shapes.table().size());
  }

  /** A spilled page pays for no shape, and nothing of it may be left on an account. */
  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void aSpilledPageIsNotLookedAt(final boolean spilled) {
    final ShapeAppender shapes = new ShapeAppender(ShapeTable.EMPTY);
    try (final KeyValueLeafPage page = page(different(20, 10, 1_000))) {
      final DocumentPageForms forms = new DocumentPageForms(() -> shapes, new Guess());
      page.setDocumentPageForms(spilled
          ? forms.ofSpilledPages(shapes.table())
          : forms);
      final RowFormChoice choice = RowFormChoice.begin(page, RowPageFixture.CONFIG, false);
      assertNotNull(choice);
      assertEquals(spilled, choice.isCertain(MUCH));
      choice.release();
      assertEquals(spilled, RowPageEncoder.NO_SHAPE_SHARED.equals(write(page, shapes)));
    }
  }

  /** How many rows of a page with so many records end within the first {@code most} of them. */
  private static int endedWithin(final int most, final List<List<Integer>> rows, final int records) {
    int begun = 0;
    for (int first = 0; begun < rows.size() && first < most; begun++) {
      first += 1 + rows.get(begun).size();
    }
    return records > most
        ? begun - 1
        : begun;
  }

  private static int knownOf(final List<List<Integer>> rows, final Set<List<Integer>> known,
      final Set<List<Integer>> seen) {
    int share = 0;
    for (final List<Integer> row : rows) {
      share += !seen.add(row) || known.contains(row)
          ? 1
          : 0;
    }
    return share;
  }

  /** Pages of random objects beside a plain model of the rule. */
  @Test
  void theFirstRowsDecideAsTheRuleSays() {
    final Map<String, Integer> met = new TreeMap<>();
    for (int seed = 0; seed < 600; seed++) {
      final Random random = new Random(seed);
      final ShapeAppender shapes = new ShapeAppender(ShapeTable.EMPTY);
      final Set<List<Integer>> known = new HashSet<>();
      final int fields = 1 + random.nextInt(40);
      final int names = 2 + random.nextInt(60);
      for (int number = 0; number < 6; number++) {
        final List<List<Integer>> rows = new ArrayList<>();
        final int most = random.nextInt(3) == 0
            ? 200 + random.nextInt(100)
            : 50 + random.nextInt(900);
        int records = 0;
        while (records < most) {
          final List<Integer> row = random.ints(1 + random.nextInt(fields), 0, names).boxed().toList();
          rows.add(row);
          records += 1 + row.size();
        }
        final Set<List<Integer>> seen = new HashSet<>();
        int ended = endedWithin(64, rows, records);
        int share = knownOf(rows.subList(0, ended), known, seen);
        final boolean atOnce = ended >= 8 && share == 0;
        if (!atOnce) {
          ended = endedWithin(256, rows, records);
          seen.clear();
          share = knownOf(rows.subList(0, ended), known, seen);
        }
        final boolean declined = atOnce || ended >= 8 && share * 8 < ended;
        assertEquals(declined
            ? RowPageEncoder.NO_SHAPE_SHARED
            : null, outcomeOf(rows, shapes), "seed " + seed + ", page " + number + ": " + share + " of " + ended);
        known.addAll(declined
            ? seen
            : rows);
        met.merge(declined
            ? atOnce
                ? "declined at once"
                : "declined"
            : ended < 8
                ? "too few rows"
                : "known", 1, Integer::sum);
        if (ended == 7 || ended == 8 || share * 8 == ended || share * 8 + 8 == ended) {
          met.merge("at a limit", 1, Integer::sum);
        }
      }
    }
    assertEquals(5, met.size(), met::toString);
    assertTrue(met.values().stream().allMatch(count -> count >= 50), met::toString);
  }
}
