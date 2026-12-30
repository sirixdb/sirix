/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page;

import io.sirix.budget.EngineWorkCounters;
import io.sirix.node.Bytes;
import io.sirix.node.NodeKind;
import io.sirix.page.row.RowFormDiagnostics;
import io.sirix.page.row.RowLanes;
import io.sirix.page.row.RowPage;
import io.sirix.page.row.RowRecord;
import io.sirix.page.row.RowRecordFixture;
import io.sirix.page.row.ShapeAppender;
import io.sirix.page.row.ShapeTable;
import io.sirix.page.row.ValueClass;
import io.sirix.spec.Verifies;

import net.jqwik.api.ForAll;
import net.jqwik.api.Property;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.Isolated;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.TreeMap;
import java.util.concurrent.Callable;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * FMT-272, rule 3, and FMT-279, rule 9: a page that is read for a few columns does not get the places of its other
 * values, and nobody can see from an answer who came to the page first.
 */
@Verifies("FMT-272")
@Verifies("FMT-278")
@Verifies("FMT-279")
@Isolated
final class RowPagePlacesConformanceTest {

  private static final int COLUMNS = 40;
  private static final int SHAPES = 3;
  /** The second shape lacks the last field and the third the last two. */
  private static final int VALUES = COLUMNS + COLUMNS - 1 + COLUMNS - 2;
  /** What a scan that comes back to a page writes beside its lanes, if so many are missing. */
  private static final int PLACES_OF_A_SCAN = 64;
  private static final int LAST_NAME = 100 + COLUMNS - 1;
  private static final int ROWS_WITH_ACCOUNTS = 240;
  private static final long[] ACCOUNTS = new Random(7).longs(ROWS_WITH_ACCOUNTS, 0, 1L << 40).toArray();

  private final ShapeAppender shapes = new ShapeAppender(ShapeTable.EMPTY);
  private final List<KeyValueLeafPage> pages = new ArrayList<>();
  private final RowLanes ofFirst = RowLanes.ofField(100, -1);
  private final RowLanes ofLast = RowLanes.ofField(LAST_NAME, -1);

  @AfterEach
  void closePages() {
    pages.forEach(KeyValueLeafPage::close);
  }

  /** Objects of {@value #COLUMNS} fields or up to two less, with numbers, repeated texts and texts of their own in turn. */
  private static List<RowRecordFixture> wide(final int from, final int to, final int salt) {
    final List<RowRecordFixture> records = new ArrayList<>();
    int slot = from;
    for (int row = 0;; row++) {
      final int fields = COLUMNS - row % SHAPES;
      if (slot + fields >= to) {
        return records;
      }
      final int root = slot++;
      records.add(new RowRecordFixture(root, 24, new long[] {5_000, root + fields + 1, -1, root + 1, root + fields}, fields,
          fields, 0, 0, -1, 3, null));
      for (int field = 0; field < fields; field++, slot++) {
        final byte[] value = switch (field % 3) {
          case 0 -> RowRecordFixture.number(2, (long) salt + 7 * row + field);
          case 1 -> RowRecordFixture.text("word " + row % 2);
          default -> RowRecordFixture.text("own text " + salt + " " + row + " " + field);
        };
        records.add(new RowRecordFixture(slot, field % 3 == 0
            ? 49
            : 50,
            new long[] {root, field == fields - 1
                ? -1
                : slot + 1,
                field == 0
                    ? -1
                    : slot - 1,
                -1, -1},
            0, 0, 100 + field, 100 + field, -1, 3, value));
      }
    }
  }

  private KeyValueLeafPage page(final List<RowRecordFixture> records) {
    final byte[] image = RowPageReaderConformanceTest.image(0, records, shapes);
    final KeyValueLeafPage page = RowPageReaderPropertyTest.open(image, shapes.table());
    pages.add(page);
    return page;
  }

  private RowPage rows(final int salt) {
    return page(wide(0, 1_024, salt)).rows();
  }

  private static long placesOf(final Runnable work) {
    assertTrue(RowFormDiagnostics.ENABLED, "run with -Dsirix.rowform.workDiag=true");
    final long before = EngineWorkCounters.ROW_PLACES_OF_VALUES.read();
    work.run();
    return EngineWorkCounters.ROW_PLACES_OF_VALUES.read() - before;
  }

  private static int scan(final RowLanes lanes, final RowPage page) {
    final int groups = lanes.open(page);
    for (int group = 0; group < groups; group++) {
      lanes.lane(group, 0);
    }
    return groups;
  }

  @Test
  void openingAPageWritesNoPlace() {
    final byte[] image = RowPageReaderConformanceTest.image(0, wide(0, 1_024, 0), shapes);
    final ShapeTable table = shapes.table();
    assertEquals(0, placesOf(() -> pages.add(RowPageReaderPropertyTest.open(image, table))));
  }

  @Test
  void aScanWritesOnePlaceForEachLane() {
    final RowPage rows = rows(0);
    assertEquals(SHAPES, placesOf(() -> assertEquals(SHAPES, scan(ofFirst, rows))));
    assertEquals(1, placesOf(() -> assertEquals(1, scan(ofLast, rows))), "another scan of the page that was just opened");
  }

  @Test
  void aPageWithoutTheNameGetsNoPlace() {
    final RowPage rows = rows(0);
    final RowLanes none = RowLanes.ofField(99, -1);
    for (int time = 0; time < 3; time++) {
      assertEquals(0, placesOf(() -> assertEquals(0, scan(none, rows))));
      rows(time);
    }
  }

  /** Two pages of wide records in turn. No scan pays for a whole page, and after a few of them no place is missing. */
  @Test
  void theScansThatComeBackWriteAllPlacesAFewAtATime() {
    final RowPage first = rows(0);
    final RowPage second = rows(1_000);
    assertEquals(SHAPES, placesOf(() -> scan(ofFirst, first)), "its body is read again for this");
    assertEquals(SHAPES, placesOf(() -> scan(ofFirst, second)));
    // The last field is in one lane, which the scan writes for itself.
    assertEquals(PLACES_OF_A_SCAN + 1, placesOf(() -> scan(ofLast, first)));
    assertEquals(PLACES_OF_A_SCAN + 1, placesOf(() -> scan(ofLast, second)));
    final int left = VALUES - PLACES_OF_A_SCAN;
    assertEquals(left, placesOf(() -> scan(ofLast, first)), "nothing is missing then, so no lane is looked for");
    assertEquals(left, placesOf(() -> scan(ofFirst, second)));
    assertEquals(0, placesOf(() -> scan(ofFirst, first)));
    assertEquals(0, placesOf(() -> scan(ofLast, second)));
  }

  @Test
  void scansThatComeBackToAPageOfTwoFragmentsWriteThePlacesOfBoth() {
    final KeyValueLeafPage merged = merged();
    final RowPage rows = merged.rows();
    final RowPage other = rows(1_000);
    scan(ofFirst, rows);
    int scans = 0;
    for (long written = 1; written != 0; scans++) {
      scan(ofFirst, other);
      written = placesOf(() -> scan(ofLast, rows));
      assertTrue(written <= PLACES_OF_A_SCAN + 2, written + " places by one scan");
    }
    assertTrue(scans > 2, "all at once");
    assertEquals(0, placesOf(() -> new RowRecord().moveTo(rows, 5)));
    assertEquals(0, placesOf(() -> new RowRecord().moveTo(rows, 900)));
  }

  @Test
  void aPageOfFewValuesGetsAllPlacesFromTheSecondScan() {
    final List<RowRecordFixture> oneRow = wide(0, COLUMNS + 2, 0);
    final RowPage first = page(oneRow).rows();
    final RowPage second = page(oneRow).rows();
    scan(ofFirst, first);
    scan(ofFirst, second);
    assertEquals(COLUMNS, placesOf(() -> scan(ofFirst, first)));
    assertEquals(0, placesOf(() -> new RowRecord().moveTo(first, 5)));
  }

  @Test
  void aCursorWritesOnlyThePlacesThatScansHaveLeft() {
    final RowPage rows = rows(0);
    final RowPage other = rows(1_000);
    scan(ofFirst, rows);
    scan(ofFirst, other);
    assertEquals(PLACES_OF_A_SCAN + SHAPES, placesOf(() -> scan(ofFirst, rows)));
    assertEquals(VALUES - PLACES_OF_A_SCAN, placesOf(() -> new RowRecord().moveTo(rows, 5)));
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void aCursorWritesAllPlacesOnceWhenItFindsARecord(final boolean scannedBefore) {
    final RowPage rows = rows(0);
    if (scannedBefore) {
      scan(ofLast, rows);
    }
    final RowRecord reader = new RowRecord();
    assertEquals(0, placesOf(() -> assertEquals(RowRecord.NO_ROW, reader.moveTo(rows, 1_023))));
    assertEquals(VALUES, placesOf(() -> reader.moveTo(rows, 5)));
    assertEquals(0, placesOf(() -> {
      reader.moveTo(rows, 900);
      new RowRecord().moveTo(rows, 5);
      scan(ofFirst, rows);
    }));
  }

  /** Account numbers in the rows of three shapes, which have one column and, if few numbers come again, one dictionary. */
  private RowPage accounts(final int different) {
    final List<RowRecordFixture> records = new ArrayList<>();
    int slot = 0;
    for (int row = 0; row < ROWS_WITH_ACCOUNTS; row++) {
      final int fields = 1 + row % SHAPES;
      final int root = slot++;
      records.add(new RowRecordFixture(root, 24, new long[] {5_000, root + fields + 1, -1, root + 1, root + fields}, fields,
          fields, 0, 0, -1, 3, null));
      for (int field = 0; field < fields; field++, slot++) {
        records.add(new RowRecordFixture(slot, field == 0
            ? 50
            : 49,
            new long[] {root, field == fields - 1
                ? -1
                : slot + 1,
                field == 0
                    ? -1
                    : slot - 1,
                -1, -1},
            0, 0, 100 + field, 100 + field, -1, 3, field == 0
                ? RowRecordFixture.text(Long.toString(10_000_000_000_000L + ACCOUNTS[row % different]))
                : RowRecordFixture.number(2, row)));
      }
    }
    return page(records).rows();
  }

  private static long textsOf(final Runnable work) {
    assertTrue(RowFormDiagnostics.ENABLED, "run with -Dsirix.rowform.workDiag=true");
    final long before = EngineWorkCounters.ROW_TEXTS_WRITTEN_OUT.read();
    work.run();
    return EngineWorkCounters.ROW_TEXTS_WRITTEN_OUT.read() - before;
  }

  /** FMT-278: a reader writes each different text of a packed column once, however many shapes and scans ask for it. */
  @ParameterizedTest
  @ValueSource(ints = {5, 40, ROWS_WITH_ACCOUNTS})
  void aReaderWritesEachTextOfAPackedColumnOnce(final int different) {
    final RowPage[] opened = new RowPage[1];
    assertEquals(0, textsOf(() -> opened[0] = accounts(different)), "opening the page only leaves the room");
    final RowPage rows = opened[0];
    assertEquals(different, textsOf(() -> new RowRecord().moveTo(rows, 1)));
    assertEquals(0, textsOf(() -> {
      new RowRecord().moveTo(rows, 1);
      scan(ofFirst, rows);
    }));
  }

  /** The newer fragment hides a row of the older one and brings a shape of its own. */
  private KeyValueLeafPage merged() {
    final KeyValueLeafPage older = page(wide(0, 1_024, 0));
    final KeyValueLeafPage newer = page(wide(0, 2 * COLUMNS + 2, 500));
    final KeyValueLeafPage merged = RowLeaf.merge(List.of(newer, older), 9, shapes.table());
    pages.add(merged);
    return merged;
  }

  @Test
  void aMergeWritesNoPlaceAndAScanOfItOneForEachLane() {
    final RowPage[] merged = new RowPage[1];
    assertEquals(0, placesOf(() -> merged[0] = merged().rows()));
    final RowPage rows = merged[0];
    assertEquals(2, rows.fragments());
    final int[] groups = new int[1];
    final long places = placesOf(() -> groups[0] = scan(ofFirst, rows));
    assertEquals(groups[0], places);
    assertTrue(groups[0] > SHAPES, "shapes of both fragments");
    final long all = placesOf(() -> new RowRecord().moveTo(rows, 5));
    assertTrue(all >= VALUES, "the places of both fragments, not " + all);
    assertEquals(0, placesOf(() -> scan(ofLast, rows)));
  }

  /** What anybody reads from a page, in an order of their own; every answer is compared with what was stored. */
  private static void readAll(final Random random, final RowPage rows, final RowPage other, final Map<Integer, RowRecordFixture> records) {
    final RowRecord reader = new RowRecord();
    final List<Integer> slots = new ArrayList<>(records.keySet());
    for (int step = 0; step < 60; step++) {
      final RowRecordFixture fixture = records.get(slots.get(random.nextInt(slots.size())));
      if (random.nextInt(3) == 0) {
        scan(RowLanes.ofField(100, -1), other); // the next scan comes back to the page
      }
      if (random.nextInt(10) == 0 && (fixture.kind() < 48 || random.nextInt(4) == 0)) {
        RowPageReaderPropertyTest.requireRecord(rows, reader, fixture, 0);
      } else {
        requireLanes(rows, fixture.name(), records);
      }
    }
  }

  /** The numbers and texts of a name, by its lanes. */
  private static void requireLanes(final RowPage rows, final int name, final Map<Integer, RowRecordFixture> records) {
    final RowLanes lanes = RowLanes.ofField(name, -1);
    final int groups = lanes.open(rows);
    final int[] slots = new int[1_024];
    final long[] numbers = new long[1_024];
    final byte[] text = new byte[70_000];
    for (int group = 0; group < groups; group++) {
      if (lanes.liveCount(group) == 0) {
        continue;
      }
      final int valueClass = lanes.lane(group, 0);
      lanes.slots(group, 0, slots);
      if (valueClass == ValueClass.INTEGER) {
        lanes.numbers(group, numbers);
      }
      for (int row = 0; row < lanes.rows(group); row++) {
        if (slots[row] < 0) {
          continue;
        }
        final byte[] stored = records.get(slots[row]).value();
        if (valueClass == ValueClass.INTEGER) {
          assertEquals(NodeKind.deserializeNumber(Bytes.wrapForRead(stored)).longValue(), numbers[row],
              "slot " + slots[row]);
        } else if (valueClass == ValueClass.TEXT) {
          final byte[] expected = RowRecordFixture.textOf(stored);
          final int length = lanes.copyText(row, text);
          assertArrayEquals(expected, Arrays.copyOf(text, length), "slot " + slots[row]);
        }
      }
    }
  }

  /** Fragments with values of every class, read by several threads that all come first. */
  @Property(tries = 150)
  void noAnswerShowsWhoCameFirst(@ForAll final long seed) throws Exception {
    final Random random = new Random(seed);
    final Map<Integer, RowRecordFixture> records = new TreeMap<>();
    final List<KeyValueLeafPage> fragments = new ArrayList<>();
    for (int fragment = random.nextInt(3); fragment >= 0; fragment--) {
      final int from = random.nextInt(600);
      final List<RowRecordFixture> stored = random.nextInt(3) == 0
          ? wide(from, from + 100 + random.nextInt(324), random.nextInt(9_000))
          : RowPageFixture.random(random, 0);
      stored.forEach(fixture -> records.put(fixture.slot(), fixture));
      fragments.addFirst(page(stored));
    }
    final KeyValueLeafPage page = fragments.size() == 1
        ? fragments.getFirst()
        : RowLeaf.merge(fragments, 9, shapes.table());
    if (fragments.size() > 1) {
      pages.add(page);
    }
    final RowPage rows = assertNotNullRows(page);
    final RowPage other = rows(1_000);
    final int threads = 1 + random.nextInt(4);
    final CyclicBarrier start = new CyclicBarrier(threads);
    try (ExecutorService pool = Executors.newFixedThreadPool(threads)) {
      final List<Future<Boolean>> readers = new ArrayList<>();
      for (int thread = 0; thread < threads; thread++) {
        final Random own = new Random(random.nextLong());
        final Callable<Boolean> reader = () -> {
          start.await();
          readAll(own, rows, other, records);
          return true;
        };
        readers.add(pool.submit(reader));
      }
      for (final Future<Boolean> reader : readers) {
        requireDone(reader);
      }
    }
    closePages();
    pages.clear();
  }

  private static RowPage assertNotNullRows(final KeyValueLeafPage page) {
    final RowPage rows = page.rows();
    assertNotNull(rows);
    return rows;
  }

  private static void requireDone(final Future<Boolean> reader) throws InterruptedException {
    try {
      assertTrue(reader.get());
    } catch (final ExecutionException failed) {
      throw new AssertionError(failed.getCause());
    }
  }
}
