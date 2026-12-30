/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page;

import io.sirix.node.Bytes;
import io.sirix.node.NodeKind;
import io.sirix.page.pax.DoubleRegion;
import io.sirix.exception.SirixIOException;
import io.sirix.page.row.RowLanes;
import io.sirix.page.row.RowPage;
import io.sirix.page.row.RowPageForms;
import io.sirix.page.row.RowRecord;
import io.sirix.page.row.RowRecordFixture;
import io.sirix.page.row.ShapeAppender;
import io.sirix.page.row.ShapeEntry;
import io.sirix.page.row.ShapeTable;
import io.sirix.page.row.TimeBounds;
import io.sirix.page.row.TimestampText;
import io.sirix.page.row.ValueClass;
import io.sirix.spec.Verifies;

import net.jqwik.api.ForAll;
import net.jqwik.api.Property;

import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.lang.foreign.ValueLayout;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * FMT-279: the lanes of a page and the records beside them are the records of the page, once each
 * and with their values.
 */
@Verifies("FMT-279")
final class RowLanesConformanceTest {

  /** One view is kept for all pages of a run, as a scan does. */
  private final Map<Long, RowLanes> views = new HashMap<>();
  private int rowsInLanes;
  private int comparedRanges;
  private int groupsInOnePass;

  private RowLanes view(final int name, final long path) {
    return views.computeIfAbsent((long) name << 32 | path & 0xFFFF_FFFFL, _ -> RowLanes.ofField(name, path));
  }

  private static KeyValueLeafPage merged(final Random random, final List<List<RowRecordFixture>> oldestFirst,
      final ShapeAppender shapes, final Map<Integer, RowRecordFixture> inRows) {
    final List<KeyValueLeafPage> pages = new ArrayList<>();
    for (final List<RowRecordFixture> records : oldestFirst) {
      final KeyValueLeafPage slotted = RowPageFixture.page(0, 1, records);
      if (pages.isEmpty() || random.nextInt(4) != 0) {
        final byte[] image = RowPageRoundTrip.encode(RowPageFixture.CONFIG, slotted, shapes);
        slotted.close();
        pages.addFirst(RowPageReaderPropertyTest.read(image));
        records.forEach(fixture -> inRows.put(fixture.slot(), fixture));
      } else {
        pages.addFirst(slotted);
        records.forEach(fixture -> inRows.remove(fixture.slot())); // beside the rows
      }
    }
    for (final KeyValueLeafPage page : pages) {
      if (page.needsShapes()) {
        page.openRows(shapes.table());
      }
    }
    final KeyValueLeafPage merged = RowLeaf.merge(pages, 77, shapes.table());
    pages.forEach(KeyValueLeafPage::close);
    return merged;
  }

  @Property(tries = 1_000)
  void aFieldOfAnyPage(@ForAll final long seed) {
    final Random random = new Random(seed);
    final ShapeAppender shapes = new ShapeAppender(ShapeTable.EMPTY);
    final List<List<RowRecordFixture>> fragments = new ArrayList<>();
    for (int i = random.nextInt(3); i >= 0; i--) {
      fragments.add(random.nextBoolean()
          ? RowPageFixture.random(random, 0)
          : objects(random));
    }
    checkFields(random, fragments, shapes);
  }

  /** The same with columns that are packed in every form, alone and beside fragments without them. */
  @Property(tries = 1_000)
  void aFieldOfAPageWithPackedColumns(@ForAll final long seed) {
    final Random random = new Random(seed);
    final List<List<RowRecordFixture>> fragments = new ArrayList<>();
    for (int i = random.nextInt(3); i >= 0; i--) {
      fragments.add(random.nextInt(4) == 0
          ? objects(random)
          : PackedColumnFixture.random(random));
    }
    checkFields(random, fragments, new ShapeAppender(ShapeTable.EMPTY));
  }

  private void checkFields(final Random random, final List<List<RowRecordFixture>> fragments,
      final ShapeAppender shapes) {
    final Map<Integer, RowRecordFixture> inRows = new TreeMap<>();
    checkFields(random, merged(random, fragments, shapes, inRows), inRows);
  }

  private void checkFields(final Random random, final KeyValueLeafPage page,
      final Map<Integer, RowRecordFixture> inRows) {
    try {
      final RowPage rows = page.rows();
      if (rows == null) {
        assertTrue(inRows.isEmpty());
        return;
      }
      if (random.nextBoolean()) {
        // Somebody has read the page by its records, so the places of its values are written.
        new RowRecord().moveToRow(rows, inRows.keySet().iterator().next());
      }
      final Map<Long, TreeSet<Integer>> fields = new HashMap<>();
      for (final RowRecordFixture fixture : inRows.values()) {
        if (fixture.kind() >= 48) {
          fields.computeIfAbsent((long) fixture.name() << 32 | fixture.path() & 0xFFFF_FFFFL, _ -> new TreeSet<>())
                .add(fixture.slot());
          fields.computeIfAbsent((long) fixture.name() << 32 | 0xFFFF_FFFFL, _ -> new TreeSet<>()).add(fixture.slot());
        }
      }
      fields.forEach((key, slots) -> checkField(random, rows, (int) (key >>> 32), key.intValue(), slots, inRows));
      // A field that no row has: no group, and nothing to read one by one.
      final RowLanes none = view(123_456, -1);
      assertEquals(0, none.open(rows));
      assertEquals(0, none.otherCount());
      assertFalse(none.hasName());
      for (final RowRecordFixture fixture : inRows.values()) {
        if (fixture.kind() >= 48) {
          // No row has the path, but the page is still one with the name.
          final RowLanes elsewhere = view(fixture.name(), 123_456_789);
          assertEquals(0, elsewhere.open(rows));
          assertEquals(0, elsewhere.otherCount());
          assertTrue(elsewhere.hasName());
          break;
        }
      }
    } finally {
      page.close();
    }
  }

  private void checkField(final Random random, final RowPage rows, final int name, final int path,
      final TreeSet<Integer> expected, final Map<Integer, RowRecordFixture> records) {
    final RowLanes lanes = view(name, path);
    final int groups = lanes.open(rows);
    assertTrue(lanes.hasName());
    final TreeSet<Integer> seen = new TreeSet<>();
    for (int i = 0; i < lanes.otherCount(); i++) {
      assertTrue(seen.add(lanes.others()[i]), "a record twice");
    }
    final int[] slots = new int[1_024];
    for (int group = 0; group < groups; group++) {
      if (lanes.rows(group) == 0) {
        assertEquals(0, lanes.liveCount(group));
        continue; // all of its records are read one by one
      }
      lanes.slots(group, 0, slots);
      final long[] live = new long[17];
      live[16] = 77;
      lanes.fill(group, live);
      lanes.keepLive(group, live);
      assertEquals(77, live[16]);
      int count = 0;
      int before = -1;
      for (int row = 0; row < 1_024; row++) {
        final boolean isLive = (live[row >>> 6] >>> row & 1) != 0;
        assertEquals(isLive, row < lanes.rows(group) && slots[row] >= 0);
        if (isLive) {
          count++;
          assertTrue(slots[row] > before, "rows are in the order of their slots");
          before = slots[row];
          assertTrue(seen.add(slots[row]), "a record twice");
          assertEquals(lanes.kind(group, 0), records.get(slots[row]).kind());
          assertEquals(lanes.pathNodeKey(group, 0), records.get(slots[row]).path());
        }
      }
      assertEquals(count, lanes.liveCount(group));
      rowsInLanes += count;
      checkValues(random, lanes, group, 0, slots, live, records);
    }
    assertEquals(expected, seen, () -> "name " + name + ", path " + path + ", " + records.get(expected.first()));
    if (path > 0 && records.values().stream().anyMatch(fixture -> fixture.path() == path && fixture.name() != name)) {
      return; // no store has a path with two names, and the texts of a path are asked for without looking at the name
    }
    checkTextsOfPage(lanes, groups, records);
  }

  /**
   * A scan has one view for all pages. What a page answers does not depend on the one in front of it, whose column can have been packed,
   * have had no dictionary, or have had numbers, nor on what the scan has read of that one last.
   */
  @Test
  void thePageInFrontDoesNotChangeTheTextsOfTheNext() {
    final Random random = new Random(11);
    final ShapeAppender shapes = new ShapeAppender(ShapeTable.EMPTY);
    final int[] answeredWhole = new int[1];
    for (int number = 0; number < 3_000; number++) {
      final List<RowRecordFixture> stored = PackedColumnFixture.random(random);
      final Map<Integer, RowRecordFixture> records = new TreeMap<>();
      stored.forEach(record -> records.put(record.slot(), record));
      final KeyValueLeafPage page = RowPageReaderPropertyTest.open(RowPageReaderConformanceTest.image(0, stored, shapes), shapes.table());
      final RowPage rows = page.rows();
      new RowRecord().moveToRow(rows, stored.getFirst().slot()); // has the places of all values written
      stored.stream().filter(record -> record.kind() >= 48).map(RowRecordFixture::path).distinct().forEach(path -> {
        final RowRecordFixture field = stored.stream().filter(record -> record.path() == path).findFirst().orElseThrow();
        final RowLanes lanes = view(field.name(), path);
        requireTextsOfWholePage(lanes, rows, path, stored);
        final int groups = lanes.open(rows);
        checkTextsOfPage(lanes, groups, records);
        if (requireTextsOfWholePage(lanes, rows, path, stored)) {
          answeredWhole[0]++;
        }
        lanes.open(rows);
        if (random.nextBoolean()) {
          lanes.lane(random.nextInt(groups), 0);
        }
      });
      page.close();
    }
    assertTrue(groupsInOnePass > 3_000, groupsInOnePass + " groups");
    assertTrue(answeredWhole[0] > 800, answeredWhole[0] + " columns without their groups");
  }

  /** @return whether the page answered, which it does for a path with texts only when it has a dictionary of them */
  private static boolean requireTextsOfWholePage(final RowLanes lanes, final RowPage rows, final long path,
      final List<RowRecordFixture> stored) {
    final long[] places = new long[1_024];
    Arrays.fill(places, -1);
    final int count = lanes.textsOfWholePage(rows, places);
    assertTrue(Arrays.stream(places, Math.max(count, 0), places.length).allMatch(place -> place == -1), "something behind the last text");
    if (count < 0) {
      return false;
    }
    final List<String> found = new ArrayList<>();
    for (int i = 0; i < count; i++) {
      found.add(new String(textAt(lanes, places[i]), StandardCharsets.ISO_8859_1));
    }
    final Set<String> expected = new HashSet<>();
    for (final RowRecordFixture record : stored) {
      if (record.path() == path) {
        assertEquals(50, record.kind(), "a number is no text");
        expected.add(new String(RowRecordFixture.textOf(record.value()), StandardCharsets.ISO_8859_1));
      }
    }
    assertEquals(expected, new HashSet<>(found));
    assertEquals(expected.size(), found.size(), "a text twice");
    return true;
  }

  /** The texts of one pass are those that the rows of the groups have that it says it took, and no group is without a text. */
  private void checkTextsOfPage(final RowLanes lanes, final int groups, final Map<Integer, RowRecordFixture> records) {
    final long[] taken = new long[16];
    final long[] places = new long[1_024];
    Arrays.fill(places, -1);
    final int count = lanes.textsOfPage(places, taken);
    assertTrue(Arrays.stream(places, count, places.length).allMatch(place -> place == -1), "something behind the last text");
    final Set<String> found = new HashSet<>();
    for (int i = 0; i < count; i++) {
      found.add(new String(textAt(lanes, places[i]), StandardCharsets.ISO_8859_1));
    }
    final Set<String> expected = new HashSet<>();
    final int[] slots = new int[1_024];
    for (int group = 0; group < groups; group++) {
      if ((taken[group >>> 6] >>> group & 1) != 0) {
        groupsInOnePass++;
        assertTrue(lanes.liveCount(group) > 0);
        lanes.slots(group, 0, slots);
        for (int row = 0; row < lanes.rows(group); row++) {
          final byte[] text = RowRecordFixture.textOf(records.get(slots[row]).value());
          expected.add(new String(text, StandardCharsets.ISO_8859_1));
        }
      }
    }
    assertEquals(expected, found);
  }

  /**
   * Rows of two shapes, of which a newer slotted fragment has removed the first ones. The page still has one body, but the shape
   * that comes first among the rows that are left can be the second one of the body.
   */
  @Test
  void rowsBelowRemovedRecordsAreNotCounted() {
    final Random random = new Random(5);
    for (int wide = 2; wide <= 5; wide++) {
      for (int narrow = 1; narrow < wide; narrow++) {
        for (int order = 1; order < 1 << 5; order++) { // a bit for each of five rows that is a wide one
          final List<RowRecordFixture> older = new ArrayList<>();
          final int[] starts = new int[6];
          for (int row = 0; row < 5; row++) {
            starts[row + 1] = addObject(older, starts[row], (order >>> row & 1) != 0
                ? wide
                : narrow);
          }
          for (int removed = 1; removed < 5; removed++) {
            checkFieldsBelow(random, older, starts[removed]);
          }
        }
      }
    }
  }

  /**
   * A merge that leaves the shapes their numbers makes no list of them, which would be memory for the page and a line to read for
   * each scan; one that gives them others has to make it. In a thread of its own, whose scratch has seen no other page.
   */
  @Test
  void onlyAMergeThatRenumbersShapesListsThem() throws Exception {
    final List<RowRecordFixture> older = new ArrayList<>();
    final int narrow = addObject(older, 0, 2);
    final int second = addObject(older, narrow, 1);
    addObject(older, second, 1);
    try (ExecutorService thread = Executors.newSingleThreadExecutor()) {
      assertTrue(thread.submit(() -> hasShapesAsInBody(older, second, 1_000)).get(), "both shapes have a row left");
      assertTrue(thread.submit(() -> hasShapesAsInBody(older, narrow, 1_000)).get(), "the first shape is left");
      assertFalse(thread.submit(() -> hasShapesAsInBody(older, 0, narrow)).get(), "the second shape is left");
    }
  }

  /** Whether a page has its shapes as in its body when the slots of a range are removed. */
  private static boolean hasShapesAsInBody(final List<RowRecordFixture> older, final int from, final int to) {
    final KeyValueLeafPage page = below(older, from, to, new ShapeAppender(ShapeTable.EMPTY));
    try {
      return RowPageForms.hasShapesAsInBody(page.rows());
    } finally {
      page.close();
    }
  }

  /** A page of rows under a slotted fragment that removes the records of some slots. */
  private static KeyValueLeafPage below(final List<RowRecordFixture> older, final int from, final int to,
      final ShapeAppender shapes) {
    final byte[] image;
    try (KeyValueLeafPage slotted = RowPageFixture.page(0, 1, older)) {
      image = RowPageRoundTrip.encode(RowPageFixture.CONFIG, slotted, shapes);
    }
    try (KeyValueLeafPage rows = RowPageReaderPropertyTest.read(image);
        KeyValueLeafPage newer =
            RowPageFixture.page(0, 2, IntStream.range(from, to).mapToObj(RowRecordFixture::removed).toList())) {
      rows.openRows(shapes.table());
      return RowLeaf.merge(List.of(newer, rows), 77, shapes.table());
    }
  }

  /** Add an object with some fields that have a number. @return the slot behind it */
  private static int addObject(final List<RowRecordFixture> records, final int object, final int fields) {
    records.add(new RowRecordFixture(object, 24, new long[] {-1, -1, -1, object + 1, object + fields}, fields, fields, -1, -1, -1, 1,
        null));
    for (int name = 1; name <= fields; name++) {
      final int slot = object + name;
      records.add(new RowRecordFixture(slot, 49, new long[] {object, name == fields
          ? -1
          : slot + 1, name == 1
              ? -1
              : slot - 1, -1, -1}, 0, 0, name, name, -1, 1, RowRecordFixture.number(2, slot)));
    }
    return object + fields + 1;
  }

  private void checkFieldsBelow(final Random random, final List<RowRecordFixture> older, final int removed) {
    final Map<Integer, RowRecordFixture> left = new TreeMap<>();
    older.stream().filter(fixture -> fixture.slot() >= removed).forEach(fixture -> left.put(fixture.slot(), fixture));
    checkFields(random, below(older, 0, removed, new ShapeAppender(ShapeTable.EMPTY)), left);
  }

  /** On a page without gaps, one pass has all texts of all shapes, with one dictionary or with texts of their own. */
  @Test
  void onePassHasAllTextsOfAPage() {
    final ShapeAppender shapes = new ShapeAppender(ShapeTable.EMPTY);
    for (long seed = 0; seed < 40; seed++) {
      checkFields(new Random(seed), List.of(objects(new Random(seed))), shapes);
    }
    assertTrue(groupsInOnePass > 100, () -> groupsInOnePass + " groups");
  }

  private void checkValues(final Random random, final RowLanes lanes, final int group, final int field,
      final int[] slots, final long[] live, final Map<Integer, RowRecordFixture> records) {
    final int valueClass = lanes.lane(group, field);
    final int rows = lanes.rows(group);
    final long[] numbers = new long[1_025];
    switch (valueClass) {
      case ValueClass.NONE -> {
        for (int row = 0; row < rows; row++) {
          if (slots[row] >= 0) {
            assertTrue(records.get(slots[row]).value() == null);
          }
        }
      }
      case ValueClass.INTEGER, ValueClass.LONG, ValueClass.BOOLEAN, ValueClass.DOUBLE -> {
        numbers[rows] = 77;
        lanes.numbers(group, numbers);
        assertEquals(77, numbers[rows]);
        for (int row = 0; row < rows; row++) {
          if (slots[row] >= 0) {
            requireNumber(valueClass, numbers[row], records.get(slots[row]));
          }
        }
        if (valueClass != ValueClass.DOUBLE) {
          checkRanges(random, lanes, group, live, numbers);
        }
      }
      case ValueClass.TEXT, ValueClass.NUMBER_BYTES ->
        checkTexts(random, lanes, group, slots, live, records, valueClass);
      default -> {
        final byte[] text = new byte[TimestampText.MAX_LENGTH];
        for (int row = 0; row < rows; row++) {
          if (slots[row] >= 0) {
            final byte[] expected = RowRecordFixture.textOf(records.get(slots[row]).value());
            assertEquals(expected.length, lanes.copyText(row, text));
            assertArrayEquals(expected, Arrays.copyOf(text, expected.length));
          }
        }
        lanes.numbers(group, numbers);
        checkRanges(random, lanes, group, live, numbers);
        checkTimes(random, lanes, group, slots, records, valueClass);
      }
    }
  }

  private static void requireNumber(final int valueClass, final long number, final RowRecordFixture fixture) {
    final byte[] stored = fixture.value();
    if (valueClass == ValueClass.BOOLEAN) {
      assertEquals(stored[0] != 0
          ? 1
          : 0, number);
      return;
    }
    final Number expected = NodeKind.deserializeNumber(Bytes.wrapForRead(stored));
    if (valueClass == ValueClass.DOUBLE) {
      assertEquals(Double.doubleToRawLongBits((Double) expected), number);
    } else {
      assertEquals(valueClass == ValueClass.INTEGER
          ? Integer.class
          : Long.class, expected.getClass());
      assertEquals(expected.longValue(), number);
    }
  }

  private void checkRanges(final Random random, final RowLanes lanes, final int group, final long[] live,
      final long[] numbers) {
    final int rows = lanes.rows(group);
    for (int i = 0; i < 6; i++) {
      final long low = bound(random, numbers, rows);
      final long high = bound(random, numbers, rows);
      final long[] bits = {77, 77, 77, 77, 77, 77, 77, 77, 77, 77, 77, 77, 77, 77, 77, 77, 77};
      lanes.selectRange(group, low, high, bits);
      assertEquals(77, bits[rows + 63 >>> 6]);
      lanes.keepLive(group, bits);
      for (int row = 0; row < rows; row++) {
        assertEquals((live[row >>> 6] >>> row & 1) != 0 && low <= numbers[row] && numbers[row] <= high,
            (bits[row >>> 6] >>> row & 1) != 0, () -> "range " + low + " to " + high);
      }
      final long[] others = bits.clone();
      lanes.invert(group, others);
      assertEquals(77, others[rows + 63 >>> 6]);
      for (int row = 0; row < rows + 63 >>> 6 << 6; row++) {
        assertEquals(row < rows && (bits[row >>> 6] >>> row & 1) == 0, (others[row >>> 6] >>> row & 1) != 0);
      }
      comparedRanges++;
    }
  }

  private static long bound(final Random random, final long[] numbers, final int rows) {
    return switch (random.nextInt(6)) {
      case 0 -> Long.MIN_VALUE + random.nextInt(2);
      case 1 -> Long.MAX_VALUE - random.nextInt(2);
      default -> numbers[random.nextInt(rows)] + random.nextInt(3) - 1;
    };
  }

  /**
   * The order of the texts of a class of times is the order of their numbers, for any text that is
   * compared with them.
   */
  private static void checkTimes(final Random random, final RowLanes lanes, final int group, final int[] slots,
      final Map<Integer, RowRecordFixture> records, final int timeClass) {
    final int rows = lanes.rows(group);
    final byte[][] literals =
        {new byte[0], "~".getBytes(StandardCharsets.UTF_8), "2024".getBytes(StandardCharsets.UTF_8), null, null};
    for (int i = 3; i < literals.length; i++) {
      final int slot = slots[random.nextInt(rows)];
      final byte[] text = slot < 0
          ? new byte[] {'1'}
          : RowRecordFixture.textOf(records.get(slot).value()).clone();
      if (random.nextBoolean()) {
        text[random.nextInt(text.length)] += (byte) (random.nextInt(3) - 1);
      }
      literals[i] = text;
    }
    final long[] from = new long[16];
    final long[] above = new long[16];
    for (final byte[] literal : literals) {
      lanes.selectRange(group, TimeBounds.firstFrom(literal, timeClass, true), Long.MAX_VALUE, from);
      lanes.selectRange(group, TimeBounds.firstFrom(literal, timeClass, false), Long.MAX_VALUE, above);
      for (int row = 0; row < rows; row++) {
        if (slots[row] >= 0) {
          final int order = Arrays.compareUnsigned(RowRecordFixture.textOf(records.get(slots[row]).value()), literal);
          assertEquals(order >= 0, (from[row >>> 6] >>> row & 1) != 0);
          assertEquals(order > 0, (above[row >>> 6] >>> row & 1) != 0);
        }
      }
    }
  }

  private static void checkTexts(final Random random, final RowLanes lanes, final int group, final int[] slots,
      final long[] live, final Map<Integer, RowRecordFixture> records, final int valueClass) {
    final int rows = lanes.rows(group);
    final int different = lanes.different();
    final long[] codes = new long[1_024];
    if (different > 0) {
      lanes.codes(group, codes);
    } else {
      codes[rows == 1_024
          ? 0
          : rows] = 77;
      lanes.ownTexts(group, codes);
      assertTrue(rows == 1_024 || codes[rows] == 77);
    }
    for (int row = 0; row < rows; row++) {
      if (slots[row] < 0) {
        continue;
      }
      final byte[] stored = records.get(slots[row]).value();
      final long ofRow = lanes.textOfRow(row);
      final long ofCode = different > 0
          ? lanes.textOfCode((int) codes[row])
          : codes[row];
      if (valueClass == ValueClass.TEXT) {
        final byte[] expected = RowRecordFixture.textOf(stored);
        assertArrayEquals(expected, textAt(lanes, ofRow));
        assertArrayEquals(expected, textAt(lanes, ofCode));
        continue;
      }
      final Number number = NodeKind.deserializeNumber(Bytes.wrapForRead(stored));
      assertEquals(number, lanes.numberValue(row));
      checkNumber(lanes, ofRow, number);
      checkNumber(lanes, ofCode, number);
    }
    if (different == 0) {
      return;
    }
    for (int i = 0; i < 4; i++) {
      final long[] set = new long[different + 63 >>> 6];
      for (int code = 0; code < different; code++) {
        if (i == 0 || i == 1 && code == different - 1 || i == 2 && random.nextBoolean()) {
          set[code >>> 6] |= 1L << code;
        }
      }
      final long[] bits = new long[17];
      Arrays.fill(bits, 77);
      lanes.selectTexts(group, set, bits);
      assertEquals(77, bits[rows + 63 >>> 6]);
      if ((rows & 63) != 0) {
        assertEquals(0, bits[rows >>> 6] >>> rows, "a bit behind the last row");
      }
      for (int row = 0; row < rows; row++) {
        final int code = (int) codes[row];
        assertEquals((set[code >>> 6] >>> code & 1) != 0, (bits[row >>> 6] >>> row & 1) != 0);
      }
      lanes.keepLive(group, bits);
      for (int row = 0; row < rows; row++) {
        assertEquals((live[row >>> 6] >>> row & 1) != 0 && (set[(int) codes[row] >>> 6] >>> codes[row] & 1) != 0,
            (bits[row >>> 6] >>> row & 1) != 0);
      }
    }
  }

  /** What a lane of numbers that have no bytes of their own says of one: the number, and its digits if they fit. */
  private static void checkNumber(final RowLanes lanes, final long found, final Number number) {
    assertEquals(number, lanes.numberOf(found));
    final int[] scale = new int[1];
    final long unscaled = lanes.decimal(found, scale);
    if (scale[0] != KeyValueLeafPage.DECIMAL_SCALE_UNAVAILABLE) {
      assertEquals(number, BigDecimal.valueOf(unscaled, scale[0]));
    } else {
      assertFalse(number instanceof BigDecimal decimal && decimal.unscaledValue().bitLength() < Long.SIZE
          && decimal.scale() >= 0 && decimal.scale() <= DoubleRegion.MAX_DECIMAL_SCALE);
    }
  }

  private static byte[] textAt(final RowLanes lanes, final long found) {
    return lanes.memory().asSlice(found & 0xFFFF_FFFFL, found >>> 32).toArray(ValueLayout.JAVA_BYTE);
  }

  // ==================== FIELDS OF ONE OBJECT ====================

  private static final int NAMED_OBJECT = 52;
  private static final int NAMED_ARRAY = 53;

  /** A field, and the fields of its object if it has one. */
  private record Field(int name, int kind, List<Field> fields) {

    static List<Field> some(final Random random, final int depth) {
      final List<Field> fields = new ArrayList<>();
      for (int i = random.nextInt(8); i > 0; i--) {
        final boolean object = depth > 0 && random.nextInt(6) == 0;
        fields.add(new Field(1 + random.nextInt(6), object
            ? NAMED_OBJECT
            : random.nextInt(12) == 0
                ? NAMED_ARRAY
                : 48 + random.nextInt(4),
            object
                ? some(random, depth - 1)
                : List.of()));
      }
      return fields;
    }

    static int records(final List<Field> fields) {
      int records = fields.size();
      for (final Field field : fields) {
        records += records(field.fields);
      }
      return records;
    }
  }

  /**
   * Objects one behind the other, of up to seven fields in any order, some with a field twice or with
   * an object.
   */
  private static List<RowRecordFixture> objects(final Random random) {
    final List<RowRecordFixture> records = new ArrayList<>();
    final List<List<Field>> forms = new ArrayList<>();
    for (int form = random.nextInt(3); form >= 0; form--) {
      forms.add(Field.some(random, 2));
    }
    final int numberSize = 1 + random.nextInt(40);
    final int differentTexts = random.nextBoolean()
        ? 9
        : 150;
    int slot = 1 + random.nextInt(5);
    final int last = random.nextInt(2) == 0
        ? 1_015
        : 1 + random.nextInt(1_015);
    while (slot < last) {
      final List<Field> form = forms.get(random.nextInt(forms.size()));
      if (slot + Field.records(form) >= 1_020) {
        break;
      }
      final int object = slot++;
      final int children = form.size();
      records.add(new RowRecordFixture(object, 24, new long[] {0, -1, -1, children == 0
          ? -1
          : object + 1, 0}, children, Field.records(form), -1, -1, -1, 1, null));
      slot = addFields(random, records, form, object, slot, numberSize, differentTexts);
    }
    if (records.isEmpty()) {
      records.add(RowRecordFixture.removed(1));
    }
    return records;
  }

  /** Add the fields of an object, and say in its record which of them is the last. */
  private static int addFields(final Random random, final List<RowRecordFixture> records, final List<Field> fields,
      final int object, final int firstSlot, final int numberSize, final int differentTexts) {
    int slot = firstSlot;
    int before = -1;
    for (int i = 0; i < fields.size(); i++) {
      final Field field = fields.get(i);
      final int inside = Field.records(field.fields);
      final byte[] value = switch (field.kind) {
        case 48 -> new byte[] {(byte) random.nextInt(2)};
        case 49 -> switch (random.nextInt(9)) {
          case 0 -> RowRecordFixture.number(3, random.nextLong());
          case 1 -> RowPageFixture.stored(BigDecimal.valueOf(random.nextInt(5_000), 2));
          default -> RowRecordFixture.number(2, random.nextInt() >> 32 - Math.min(32, numberSize));
        };
        case 50 -> RowRecordFixture.text(random.nextInt(3) == 0
            ? "text " + random.nextInt(differentTexts)
            : String.format("2024-0%d-1%dT10:%02d:%02d", 1 + random.nextInt(9), random.nextInt(9), slot / 60 % 60,
                slot % 60));
        default -> null;
      };
      records.add(new RowRecordFixture(slot, field.kind, new long[] {object, i == fields.size() - 1
          ? -1
          : slot + inside + 1, before,
          field.fields.isEmpty()
              ? -1
              : slot + 1,
          -1}, field.fields.size(), inside, field.name, field.name, -1, 1, value));
      before = slot++;
      slot = addFields(random, records, field.fields, before, slot, numberSize, differentTexts);
    }
    final int index = records.size() - 1 - Field.records(fields);
    final RowRecordFixture whole = records.get(index);
    whole.links()[4] = before;
    return slot;
  }

  /** What the objects of a live row have, by walking their children in a model. */
  @Property(tries = 700)
  void fieldsOfOneObject(@ForAll final long seed) {
    final Random random = new Random(seed);
    final ShapeAppender shapes = new ShapeAppender(ShapeTable.EMPTY);
    final List<List<RowRecordFixture>> fragments = new ArrayList<>();
    fragments.add(random.nextInt(4) == 0
        ? RowPageFixture.random(random, 0)
        : objects(random));
    for (int i = random.nextInt(3); i > 0; i--) {
      final int keep = random.nextInt(4);
      final List<RowRecordFixture> change = new ArrayList<>(objects(random));
      change.removeIf(_ -> random.nextInt(4) > keep);
      change.add(RowRecordFixture.removed(1_020));
      fragments.add(change);
    }
    final Map<Integer, RowRecordFixture> inRows = new TreeMap<>();
    final KeyValueLeafPage page = merged(random, fragments, shapes, inRows);
    try {
      final RowPage rows = page.rows();
      if (rows == null) {
        return;
      }
      for (int first = 1; first < 7; first++) {
        final int[] names = {first, 1 + random.nextInt(6), 1 + random.nextInt(8)};
        final int path = random.nextBoolean()
            ? -1
            : first;
        final RowLanes lanes = RowLanes.ofObject(names, path);
        final TreeSet<Integer> seen = new TreeSet<>();
        final int groups = lanes.open(rows);
        for (int i = 0; i < lanes.otherCount(); i++) {
          assertTrue(seen.add(lanes.others()[i]));
        }
        for (int group = 0; group < groups; group++) {
          checkObjects(random, lanes, group, names, inRows, seen);
        }
        final int name = first;
        final TreeSet<Integer> expected = new TreeSet<>();
        inRows.values()
              .stream()
              .filter(fixture -> fixture.kind() >= 48 && fixture.name() == name && (path == -1
              || fixture.path() == path))
              .forEach(fixture -> expected.add(fixture.slot()));
        assertEquals(expected, seen);
      }
    } finally {
      page.close();
    }
  }

  private void checkObjects(final Random random, final RowLanes lanes, final int group, final int[] names,
      final Map<Integer, RowRecordFixture> records, final TreeSet<Integer> seen) {
    if (lanes.liveCount(group) == 0) {
      return;
    }
    final int[] firsts = new int[1_024];
    final int[] slots = new int[1_024];
    lanes.slots(group, 0, firsts);
    for (int field = 1; field < names.length; field++) {
      lanes.slots(group, field, slots);
      final long[] live = new long[17];
      for (int row = 0; row < lanes.rows(group); row++) {
        if (firsts[row] < 0) {
          assertEquals(-1, slots[row]);
          continue;
        }
        if (field == 1) {
          assertTrue(seen.add(firsts[row]));
        }
        live[row >>> 6] |= 1L << row;
        int found = -1;
        long child = records.get((int) records.get(firsts[row]).links()[0]).links()[3];
        while (child != -1) {
          final RowRecordFixture fixture = records.get((int) child);
          if (fixture.kind() >= 48 && fixture.name() == names[field]) {
            assertEquals(-1, found, "a field that an object has twice is not one lane");
            found = fixture.slot();
          }
          child = fixture.links()[1];
        }
        assertEquals(found, slots[row]);
        assertEquals(found < 0
            ? RowLanes.MISSING
            : records.get(found).kind(), lanes.kind(group, field));
        if (found >= 0) {
          assertNotEquals(NAMED_ARRAY, records.get(found).kind(), "its elements decide what a comparison says");
          assertEquals(records.get(found).path(), lanes.pathNodeKey(group, field));
        }
      }
      if (lanes.kind(group, field) == RowLanes.MISSING) {
        assertEquals(RowLanes.MISSING, lanes.lane(group, field));
      } else {
        checkValues(random, lanes, group, field, slots, live, records);
      }
    }
  }

  /**
   * Pages as an import writes them must come from the lanes, or the tests above check only the way
   * around them.
   */
  @Test
  void anOrderlyPageHasNothingBesideItsLanes() {
    final ShapeAppender shapes = new ShapeAppender(ShapeTable.EMPTY);
    final List<RowRecordFixture> records = RowPageReaderConformanceTest.objects(170, 5);
    checkFields(new Random(1), List.of(records), shapes);
    assertEquals(2 * 170 * 5, rowsInLanes);
    assertTrue(comparedRanges > 0);
    final KeyValueLeafPage page =
        RowPageReaderPropertyTest.open(RowPageReaderConformanceTest.image(0, records, shapes), shapes.table());
    final RowLanes lanes = RowLanes.ofObject(new int[] {3, 1, 5, 9}, 3);
    assertEquals(1, lanes.open(page.rows()));
    assertEquals(0, lanes.otherCount());
    assertEquals(170, lanes.liveCount(0));
    assertEquals(170, lanes.rows(0));
    assertEquals(RowLanes.MISSING, lanes.kind(0, 3));
    page.close();
  }

  /** The object of the first field ends with that field, or is a field itself: both are lanes. */
  @Test
  void theOnlyFieldOfAnObjectAndTheFieldsOfAnInnerObjectAreLanes() {
    final Random random = new Random(3);
    final List<Field> form =
        List.of(new Field(4, 49, List.of()), new Field(5, NAMED_OBJECT, List.of(new Field(1, 49, List.of()))),
            new Field(6, NAMED_OBJECT, List.of(new Field(2, 49, List.of()), new Field(3, 50, List.of()))));
    final List<RowRecordFixture> records = new ArrayList<>();
    for (int slot = 0; slot < 700;) {
      records.add(new RowRecordFixture(slot, 24, new long[] {5_000, -1, -1, slot + 1, 0}, 3, 6, -1, -1, -1, 1, null));
      slot = addFields(random, records, form, slot, slot + 1, 20, 9);
    }
    final ShapeAppender shapes = new ShapeAppender(ShapeTable.EMPTY);
    final KeyValueLeafPage page =
        RowPageReaderPropertyTest.open(RowPageReaderConformanceTest.image(0, records, shapes), shapes.table());
    for (final int[] names : new int[][] {{1, 2}, {2, 3}, {3, 2}, {4, 1}, {5, 4}}) {
      final RowLanes lanes = RowLanes.ofObject(names, -1);
      int live = 0;
      for (int group = lanes.open(page.rows()) - 1; group >= 0; group--) {
        live += lanes.liveCount(group);
      }
      assertEquals(0, lanes.otherCount(), "records of field " + names[0] + " beside the lanes");
      assertEquals(100, live);
    }
    page.close();
    // The same when one record of the first row is gone, and the rows are found by their runs.
    final KeyValueLeafPage cut =
        merged(new Random(0), List.of(records, List.of(RowRecordFixture.removed(2))), shapes, new TreeMap<>());
    for (final int[] names : new int[][] {{1, 2}, {2, 3}, {3, 2}}) {
      final RowLanes lanes = RowLanes.ofObject(names, -1);
      int live = 0;
      for (int group = lanes.open(cut.rows()) - 1; group >= 0; group--) {
        live += lanes.liveCount(group);
      }
      assertTrue(live >= 99 && lanes.otherCount() <= 1,
          live + " rows in lanes, " + lanes.otherCount() + " beside them");
    }
    cut.close();
  }

  /**
   * The next field of an object is in a row of its own, as its parent says something else: it is not
   * missing.
   */
  @Test
  void aFieldInAnotherRowIsNotTakenForMissing() {
    final List<RowRecordFixture> records = new ArrayList<>();
    for (int slot = 0; slot < 300; slot += 3) {
      records.add(
          new RowRecordFixture(slot, 24, new long[] {5_000, -1, -1, slot + 1, slot + 2}, 2, 2, -1, -1, -1, 1, null));
      records.add(new RowRecordFixture(slot + 1, 49, new long[] {slot, slot + 2, -1, -1, -1}, 0, 0, 1, 1, -1, 1,
          RowRecordFixture.number(2, slot)));
      records.add(new RowRecordFixture(slot + 2, 49, new long[] {6_000, -1, slot + 1, -1, -1}, 0, 0, 2, 2, -1, 1,
          RowRecordFixture.number(2, slot)));
    }
    requireAllOneByOne(records, 100);
  }

  /** Links that lead in a circle are no list of fields; the scan ends all the same. */
  @Test
  void aCircleOfSiblingsIsReadOneByOne() {
    final List<RowRecordFixture> records = new ArrayList<>();
    for (int slot = 0; slot < 300; slot += 2) {
      records.add(
          new RowRecordFixture(slot, 24, new long[] {5_000, -1, -1, slot + 1, slot + 1}, 1, 1, -1, -1, -1, 1, null));
      records.add(new RowRecordFixture(slot + 1, 49, new long[] {slot, slot + 1, -1, -1, -1}, 0, 0, 1, 1, -1, 1,
          RowRecordFixture.number(2, slot)));
    }
    requireAllOneByOne(records, 150);
  }

  /**
   * The last field of an object has a sibling right behind the row. There the table of shapes has
   * another shape, or ends: a table grows in powers of two, so that some of these objects fill one to
   * its last word.
   */
  @Test
  void aSiblingBehindTheRowIsNoFieldOfTheObject() {
    int full = 0;
    for (int size = 2; size <= 1_024; size *= 2) {
      final List<RowRecordFixture> records = new ArrayList<>();
      final int fields = size - 1;
      for (int slot = 0; slot + size <= 1_024; slot += size) {
        records.add(new RowRecordFixture(slot, 24, new long[] {5_000, -1, -1, slot + 1, slot + fields}, fields, fields,
            -1, -1, -1, 1, null));
        for (int field = 1; field <= fields; field++) {
          records.add(new RowRecordFixture(slot + field, 49, new long[] {slot, slot + field + 1, -1, -1, -1}, 0, 0,
              field, field, -1, 1, RowRecordFixture.number(2, slot)));
        }
      }
      final ShapeAppender shapes = new ShapeAppender(ShapeTable.EMPTY);
      requireAllOneByOne(records, records.size() / size, shapes);
      final ShapeTable table = shapes.table();
      full += table.firstLong(0) + size * ShapeEntry.LONGS == table.entries().length
          ? 1
          : 0;
    }
    assertTrue(full > 0, "no table of shapes was full");
  }

  /** A damaged shape can say that a field follows itself: the scan does not go round and round. */
  @Test
  void aFieldThatFollowsItselfIsReadOneByOne() {
    final List<RowRecordFixture> records = new ArrayList<>();
    for (int slot = 0; slot < 300; slot += 2) {
      records.add(
          new RowRecordFixture(slot, 24, new long[] {5_000, -1, -1, slot + 1, slot + 1}, 1, 1, -1, -1, -1, 1, null));
      records.add(new RowRecordFixture(slot + 1, 49, new long[] {slot, -1, -1, -1, -1}, 0, 0, 1, 1, -1, 1,
          RowRecordFixture.number(2, slot)));
    }
    final ShapeAppender shapes = new ShapeAppender(ShapeTable.EMPTY);
    final KeyValueLeafPage page =
        RowPageReaderPropertyTest.open(RowPageReaderConformanceTest.image(0, records, shapes), shapes.table());
    final ShapeTable table = shapes.table();
    final int name = table.firstLong(0) + ShapeEntry.LONGS + 1;
    assertEquals(ShapeEntry.NONE, ShapeEntry.rightSibling(table.entries()[name]));
    table.entries()[name] &= (1L << 48) - 1;
    assertEquals(0, ShapeEntry.rightSibling(table.entries()[name]));
    final RowLanes lanes = RowLanes.ofObject(new int[] {1, 2}, -1);
    for (int group = lanes.open(page.rows()) - 1; group >= 0; group--) {
      assertEquals(0, lanes.liveCount(group));
    }
    assertEquals(150, lanes.otherCount());
    page.close();
  }

  /**
   * A damaged shape can say that a field is its own parent. Its children are not the fields beside it,
   * so the record is read one by one and the other field is not taken from them.
   */
  @Test
  void aFieldThatIsItsOwnParentIsReadOneByOne() {
    final List<RowRecordFixture> records = new ArrayList<>();
    for (int slot = 0; slot < 300; slot += 3) {
      records.add(
          new RowRecordFixture(slot, 24, new long[] {5_000, -1, -1, slot + 1, slot + 1}, 1, 2, -1, -1, -1, 1, null));
      records.add(new RowRecordFixture(slot + 1, NAMED_OBJECT, new long[] {slot, -1, -1, slot + 2, slot + 2}, 1, 1, 1,
          1, -1, 1, null));
      records.add(new RowRecordFixture(slot + 2, 49, new long[] {slot + 1, -1, -1, -1, -1}, 0, 0, 2, 2, -1, 1,
          RowRecordFixture.number(2, slot)));
    }
    final ShapeAppender shapes = new ShapeAppender(ShapeTable.EMPTY);
    final KeyValueLeafPage page =
        RowPageReaderPropertyTest.open(RowPageReaderConformanceTest.image(0, records, shapes), shapes.table());
    final ShapeTable table = shapes.table();
    final int name = table.firstLong(0) + ShapeEntry.LONGS + 1;
    assertEquals(-1, ShapeEntry.parent(table.entries()[name]));
    table.entries()[name] &= ~(0xFFFFL << 32);
    assertEquals(0, ShapeEntry.parent(table.entries()[name]));
    final RowLanes lanes = RowLanes.ofObject(new int[] {1, 2}, -1);
    for (int group = lanes.open(page.rows()) - 1; group >= 0; group--) {
      assertEquals(0, lanes.liveCount(group));
    }
    assertEquals(100, lanes.otherCount());
    page.close();
  }

  private static void requireAllOneByOne(final List<RowRecordFixture> records, final int expected) {
    requireAllOneByOne(records, expected, new ShapeAppender(ShapeTable.EMPTY));
  }

  private static void requireAllOneByOne(final List<RowRecordFixture> records, final int expected,
      final ShapeAppender shapes) {
    final KeyValueLeafPage page =
        RowPageReaderPropertyTest.open(RowPageReaderConformanceTest.image(0, records, shapes), shapes.table());
    final RowLanes lanes = RowLanes.ofObject(new int[] {1, 2}, -1);
    for (int group = lanes.open(page.rows()) - 1; group >= 0; group--) {
      assertEquals(0, lanes.liveCount(group));
    }
    assertEquals(expected, lanes.otherCount());
    page.close();
  }

  /**
   * Two lanes say that they have one dictionary exactly if they have; a predicate keeps what it knows
   * of the texts.
   */
  @Property(tries = 300)
  void lanesWithOneDictionaryHaveTheSameTexts(@ForAll final long seed) {
    final Random random = new Random(seed);
    final ShapeAppender shapes = new ShapeAppender(ShapeTable.EMPTY);
    final List<List<RowRecordFixture>> fragments = new ArrayList<>();
    for (int i = random.nextInt(3); i >= 0; i--) {
      fragments.add(objects(random));
    }
    final KeyValueLeafPage page = merged(random, fragments, shapes, new TreeMap<>());
    try {
      if (page.rows() == null) {
        return;
      }
      final Map<Long, List<String>> known = new HashMap<>();
      final Map<Long, Integer> nameOf = new HashMap<>();
      for (int name = 1; name < 7; name++) {
        final RowLanes lanes = view(name, -1);
        for (int group = lanes.open(page.rows()) - 1; group >= 0; group--) {
          if (lanes.rows(group) == 0 || lanes.lane(group, 0) != ValueClass.TEXT || lanes.different() == 0) {
            continue;
          }
          final List<String> texts = new ArrayList<>();
          for (int code = 0; code < lanes.different(); code++) {
            texts.add(new String(textAt(lanes, lanes.textOfCode(code)), StandardCharsets.UTF_8));
          }
          assertEquals(texts, known.computeIfAbsent(lanes.dictionary(), _ -> texts));
          assertTrue(lanes.dictionary() > 0 && lanes.dictionary() < (lanes.textOfCode(0) & 0xFFFF_FFFFL));
          final int column = name;
          assertEquals(name, nameOf.computeIfAbsent(lanes.dictionary(), _ -> column), "a dictionary of two columns");
        }
      }
    } finally {
      page.close();
    }
  }

  /**
   * What a lane gives at once is what its rows give one by one, also for a damaged page: a number, or
   * that it is damaged.
   */
  @Test
  void aDamagedLaneIsRefusedAsItsRowsAre() {
    final Random random = new Random(5);
    final List<Field> form =
        List.of(new Field(1, 48, List.of()), new Field(2, 49, List.of()), new Field(3, 50, List.of()),
            new Field(4, 50, List.of()), new Field(5, 50, List.of()), new Field(6, 49, List.of()));
    final List<RowRecordFixture> records = new ArrayList<>();
    for (int slot = 0; slot < 200;) {
      final int row = slot / 7;
      records.add(new RowRecordFixture(slot, 24, new long[] {5_000, -1, -1, slot + 1, 0}, 6, 6, -1, -1, -1, 1, null));
      slot = addFields(random, records, form, slot, slot + 1, 20, 9);
      final int first = records.size() - 6;
      setValue(records, first + 1, RowRecordFixture.number(2, Integer.MAX_VALUE - 300L * (row % 9)));
      setValue(records, first + 2, RowRecordFixture.text("own text " + row));
      setValue(records, first + 3, RowRecordFixture.text("word " + row % 5));
      setValue(records, first + 4, RowRecordFixture.text("9999-12-31T23:59:" + (10 + row)));
      setValue(records, first + 5, RowRecordFixture.number(3, Long.MAX_VALUE - 1_000L * (row % 7)));
    }
    final ShapeAppender shapes = new ShapeAppender(ShapeTable.EMPTY);
    final byte[] image = RowPageReaderConformanceTest.image(0, records, shapes);
    final Map<Integer, List<Object>> whole = new HashMap<>();
    int refused = 0;
    int other = 0;
    // Bit 0 stands for the page as it is.
    for (int bit = 0; bit < image.length * 8; bit = Math.max(8, bit + 1)) {
      final byte[] damaged = image.clone();
      if (bit > 0) {
        damaged[bit >>> 3] ^= (byte) (1 << (bit & 7));
      }
      final KeyValueLeafPage page = openIfItCanBe(damaged, shapes.table());
      if (page == null) {
        continue;
      }
      for (int name = 2; name < 7; name++) {
        final RowLanes lanes = view(name, -1);
        if (lanes.open(page.rows()) == 0 || lanes.rows(0) == 0 || lanes.lane(0, 0) == ValueClass.NONE) {
          continue;
        }
        final List<Object> expected = oneByOne(lanes);
        final String what = "bit " + bit + " of the image, name " + name;
        assertEquals(expected, atOnce(lanes), what);
        if (lanes.lane(0, 0) == ValueClass.TEXT) {
          assertEquals(new HashSet<>(expected), inOnePass(lanes, page.rows()), what);
        }
        final List<Object> before = whole.putIfAbsent(name, expected);
        if (expected.isEmpty()) {
          refused++;
        } else if (before != null && !expected.equals(before)) {
          other++;
        }
      }
      page.close();
    }
    assertEquals(5, whole.size());
    assertTrue(refused > 20 && other > 500, refused + " refused, " + other + " with other values");
  }

  private static @Nullable KeyValueLeafPage openIfItCanBe(final byte[] image, final ShapeTable table) {
    try {
      return RowPageReaderPropertyTest.open(image, table);
    } catch (final RuntimeException | AssertionError _) {
      return null;
    }
  }

  private static void setValue(final List<RowRecordFixture> records, final int index, final byte[] value) {
    final RowRecordFixture fixture = records.get(index);
    records.set(index, new RowRecordFixture(fixture.slot(), fixture.kind(), fixture.links(), 0, 0, fixture.name(),
        fixture.path(), -1, 1, value));
  }

  /** The values of all rows, or none if one of them is refused. */
  private static List<Object> oneByOne(final RowLanes lanes) {
    final List<Object> values = new ArrayList<>();
    try {
      final boolean texts = lanes.kind(0, 0) == 50;
      final byte[] text = new byte[TimestampText.MAX_LENGTH];
      for (int row = 0; row < lanes.rows(0); row++) {
        if (!texts) {
          values.add(lanes.numberValue(row).longValue());
        } else if (isTime(lanes)) {
          values.add(new String(text, 0, lanes.copyText(row, text), StandardCharsets.UTF_8));
        } else {
          values.add(lanes.textOfRow(row));
        }
      }
    } catch (final SirixIOException | IndexOutOfBoundsException _) {
      values.clear();
    }
    return values;
  }

  /** The texts of a page whose rows have one shape, or none if one of them is refused. */
  private static Set<Object> inOnePass(final RowLanes lanes, final RowPage page) {
    final Set<Object> texts = new HashSet<>();
    final long[] target = new long[1_024];
    final long[] taken = new long[16];
    final int[] slots = new int[1_024];
    lanes.slots(0, 0, slots);
    new RowRecord().moveToRow(page, (page.pageKey() << 10) + slots[0]); // has the places of all values written
    try {
      final int count = lanes.textsOfPage(target, taken);
      assertEquals(1, taken[0]);
      for (int i = 0; i < count; i++) {
        assertTrue(texts.add(target[i]) || lanes.different() == 0, "a text of a dictionary twice");
      }
    } catch (final SirixIOException | IndexOutOfBoundsException _) {
      texts.clear();
    }
    return texts;
  }

  private static boolean isTime(final RowLanes lanes) {
    return lanes.lane(0, 0) != ValueClass.TEXT;
  }

  private static List<Object> atOnce(final RowLanes lanes) {
    final List<Object> values = new ArrayList<>();
    final long[] target = new long[1_024];
    try {
      final boolean texts = lanes.kind(0, 0) == 50;
      final int timeClass = lanes.lane(0, 0);
      final boolean times = texts && isTime(lanes);
      if (!texts || times) {
        lanes.numbers(0, target);
      } else if (lanes.different() != 0) {
        lanes.codes(0, target);
      } else {
        lanes.ownTexts(0, target);
      }
      for (int row = 0; row < lanes.rows(0); row++) {
        if (times) {
          final byte[] text = new byte[TimestampText.MAX_LENGTH];
          values.add(new String(text, 0, TimestampText.write(target[row], timeClass, text, 0), StandardCharsets.UTF_8));
        } else {
          values.add(texts && lanes.different() != 0
              ? lanes.textOfCode((int) target[row])
              : target[row]);
        }
      }
    } catch (final SirixIOException | IndexOutOfBoundsException _) {
      values.clear();
    }
    return values;
  }

  /** A dictionary with more texts than a word has bits. */
  @Test
  void setsOfALargeDictionary() {
    final Random random = new Random(11);
    final List<Field> form = List.of(new Field(1, 50, List.of()));
    final List<RowRecordFixture> records = new ArrayList<>();
    for (int slot = 0; slot < 1_000;) {
      records.add(new RowRecordFixture(slot, 24, new long[] {5_000, -1, -1, slot + 1, 0}, 1, 1, -1, -1, -1, 1, null));
      slot = addFields(random, records, form, slot, slot + 1, 20, 9);
      setValue(records, records.size() - 1, RowRecordFixture.text("a text of the dictionary " + random.nextInt(150)));
    }
    final ShapeAppender shapes = new ShapeAppender(ShapeTable.EMPTY);
    final KeyValueLeafPage page =
        RowPageReaderPropertyTest.open(RowPageReaderConformanceTest.image(0, records, shapes), shapes.table());
    final RowLanes lanes = RowLanes.ofField(1, -1);
    assertEquals(1, lanes.open(page.rows()));
    lanes.lane(0, 0);
    assertTrue(lanes.different() > 130);
    final long[] codes = new long[1_024];
    lanes.codes(0, codes);
    for (final int[] texts : new int[][] {{}, {0}, {64}, {129}, {60, 61, 62, 63, 64, 65}, {3, 6}, {3, 129}, {63, 65}}) {
      final long[] set = new long[lanes.different() + 63 >>> 6];
      for (final int text : texts) {
        set[text >>> 6] |= 1L << text;
      }
      final long[] bits = new long[16];
      lanes.selectTexts(0, set, bits);
      for (int row = 0; row < lanes.rows(0); row++) {
        final int code = (int) codes[row];
        assertEquals(Arrays.stream(texts).anyMatch(text -> text == code), (bits[row >>> 6] >>> row & 1) != 0);
      }
    }
    page.close();
  }

  /** A record in a slot that a newer fragment has is gone from the older one, and all others of its row are still there. */
  @Property(tries = 500)
  void aFieldOfAFragmentBelowNewerSlots(@ForAll final long seed) {
    final Random random = new Random(seed);
    final List<RowRecordFixture> stored = objects(random);
    if (stored.isEmpty()) {
      return;
    }
    final ShapeAppender shapes = new ShapeAppender(ShapeTable.EMPTY);
    final long[] newer = new long[16];
    for (int i = random.nextInt(1 << random.nextInt(9)); i >= 0; i--) {
      final int slot = random.nextInt(1_024);
      newer[slot >>> 6] |= 1L << slot;
    }
    try (KeyValueLeafPage page =
        RowPageReaderPropertyTest.open(RowPageReaderConformanceTest.image(0, stored, shapes), shapes.table())) {
      final int[] slots = new int[1_024];
      for (int name = 1; name < 7; name++) {
        final int field = name;
        final Set<Integer> expected = new TreeSet<>();
        stored.stream()
              .filter(record -> record.kind() >= 48 && record.name() == field && (newer[record.slot() >>> 6] >>> record.slot() & 1) == 0)
              .forEach(record -> expected.add(record.slot()));
        final RowLanes lanes = view(name, -1);
        final int groups = lanes.open(page.rows(), newer);
        final Set<Integer> seen = new TreeSet<>();
        for (int i = 0; i < lanes.otherCount(); i++) {
          assertTrue(seen.add(lanes.others()[i]), "a record twice");
        }
        for (int group = 0; group < groups; group++) {
          final long[] live = new long[16];
          lanes.fill(group, live);
          lanes.keepLive(group, live);
          lanes.slots(group, 0, slots);
          for (int row = 0; row < lanes.rows(group); row++) {
            assertEquals((live[row >>> 6] >>> row & 1) != 0, slots[row] >= 0, "a row that is live has a slot");
            if (slots[row] >= 0) {
              assertTrue(seen.add(slots[row]), "a record twice");
            }
          }
        }
        assertEquals(expected, seen, "name " + name);
      }
    }
  }

  private static List<RowRecordFixture> twoNamesWithoutPath(final int textsOfFirst) {
    final List<RowRecordFixture> records = new ArrayList<>();
    for (int root = 0; root < 300; root += 3) {
      records.add(new RowRecordFixture(root, 24, new long[] {5_000, root + 3, -1, root + 1, root + 2}, 2, 2, -1, 0, -1, 1, null));
      records.add(new RowRecordFixture(root + 1, 50, new long[] {root, root + 2, -1, -1, -1}, 0, 0, 1, 0, -1, 1,
          RowRecordFixture.text("word " + root % textsOfFirst)));
      records.add(new RowRecordFixture(root + 2, 50, new long[] {root, -1, root + 1, -1, -1}, 0, 0, 2, 0, -1, 1,
          RowRecordFixture.text("word " + root / 3 % 7)));
    }
    return records;
  }

  /**
   * Fields without a path share one column whatever their names are (FMT-262), so its dictionary says nothing about one name. And a page
   * that is refused in the middle leaves nothing behind in the view that the next one could show.
   */
  @Test
  void theTextsOfANameThatHasNoPath() {
    final ShapeAppender shapes = new ShapeAppender(ShapeTable.EMPTY);
    final byte[] image = RowPageReaderConformanceTest.image(0, twoNamesWithoutPath(3), shapes);
    final byte[] other = RowPageReaderConformanceTest.image(0, twoNamesWithoutPath(15), shapes);
    int refused = 0;
    try (KeyValueLeafPage page = RowPageReaderPropertyTest.open(image, shapes.table())) {
      final RowPage rows = page.rows();
      new RowRecord().moveToRow(rows, 0); // has the places of all values written
      for (final int path : new int[] {-1, 0}) {
        final RowLanes lanes = RowLanes.ofField(1, path);
        for (int bit = 0; bit < other.length * 8; bit = Math.max(8, bit + 1)) {
          final byte[] damaged = other.clone();
          if (bit > 0) {
            damaged[bit >>> 3] ^= (byte) (1 << (bit & 7));
          }
          final KeyValueLeafPage before = openIfItCanBe(damaged, shapes.table());
          if (before == null) {
            continue;
          }
          try (before) {
            new RowRecord().moveToRow(before.rows(), 0);
            lanes.open(before.rows());
            lanes.textsOfPage(new long[1_024], new long[16]);
          } catch (final SirixIOException | IndexOutOfBoundsException _) {
            refused++;
          }
          assertEquals(1, lanes.open(rows));
          final long[] places = new long[1_024];
          final long[] taken = new long[16];
          final int count = lanes.textsOfPage(places, taken);
          final String what = "path " + path + ", behind a page with bit " + bit;
          assertEquals(1, taken[0], what);
          assertEquals(1, count, what);
          assertEquals("word 0", new String(textAt(lanes, places[0]), StandardCharsets.UTF_8), what);
        }
        assertTrue(lanes.textsOfWholePage(rows, new long[1_024]) < 0, "the dictionary has texts of the other name");
      }
    }
    assertTrue(refused > 50, refused + " pages refused");
  }

  /** One field, as text or number: few texts of a column, of three forms, then texts of their own, of three forms, then integers and few decimals. */
  private static byte[] valueOfForm(final int form, final Random random) {
    final Random few = new Random(form * 100 + random.nextInt(9));
    return switch (form) {
      case 0 -> RowRecordFixture.text("w\u00f6rter \u4e16 " + few.nextInt() + " \u20ac");
      case 1 -> RowRecordFixture.text(Long.toString(10_000_000_000_000L + few.nextLong(1L << 40)));
      case 2 -> RowRecordFixture.text("%016x".formatted(few.nextLong()));
      case 3 -> RowRecordFixture.text("own \u00e4\u4e16".repeat(random.nextInt(4)) + random.nextInt());
      case 4 -> RowRecordFixture.text(Long.toString(10_000_000_000_000L + random.nextLong(1L << 40)));
      case 5 -> RowRecordFixture.text("%016x".formatted(random.nextLong()));
      case 6 -> RowRecordFixture.number(2, random.nextInt());
      default -> PackedColumnFixture.stored(BigDecimal.valueOf(few.nextLong(1L << 40), 2));
    };
  }

  /**
   * Objects with a field that has the same name in all of them and a path and a form of its own for each number of fields.
   *
   * @param forms what the field of a row is, by the number of fields in its object, from 1 on
   */
  private static List<RowRecordFixture> oneNameOnManyPaths(final int[] forms, final Random random) {
    final List<RowRecordFixture> records = new ArrayList<>();
    for (int root = 0;;) {
      final int fields = 1 + random.nextInt(forms.length);
      if (root + fields >= 1_024) {
        return records;
      }
      records.add(new RowRecordFixture(root, 24, new long[] {5_000, root + fields + 1, -1, root + 1, root + fields}, fields, fields, -1,
          0, -1, 1, null));
      for (int field = 0; field < fields; field++) {
        final int slot = root + 1 + field;
        final int form = field == 0
            ? forms[fields - 1]
            : 6;
        records.add(new RowRecordFixture(slot, form >= 6
            ? 49
            : 50,
            new long[] {root, field == fields - 1
                ? -1
                : slot + 1,
                field == 0
                    ? -1
                    : slot - 1,
                -1, -1},
            0, 0, 1 + field, field == 0
                ? 1 + form
                : 20 + field,
            -1, 1, valueOfForm(form, random)));
      }
      root += fields + 1;
    }
  }

  /** A name can be on several paths, whose columns have dictionaries, texts of the rows and numbers, in any order. */
  @Property(tries = 300)
  void theTextsOfANameOnManyPaths(@ForAll final long seed) {
    final Random random = new Random(seed);
    final List<RowRecordFixture> stored = oneNameOnManyPaths(random.ints(1 + random.nextInt(8), 0, 7).toArray(), random);
    final Map<Integer, RowRecordFixture> records = new TreeMap<>();
    stored.forEach(record -> records.put(record.slot(), record));
    final ShapeAppender shapes = new ShapeAppender(ShapeTable.EMPTY);
    try (KeyValueLeafPage page =
        RowPageReaderPropertyTest.open(RowPageReaderConformanceTest.image(0, stored, shapes), shapes.table())) {
      final RowPage rows = page.rows();
      new RowRecord().moveToRow(rows, 0); // has the places of all values written
      final RowLanes lanes = RowLanes.ofField(1, -1);
      final int groups = lanes.open(rows);
      checkTextsOfPage(lanes, groups, records);
      for (int group = 0; group < groups; group++) {
        if (lanes.lane(group, 0) == ValueClass.TEXT) {
          final long[] taken = new long[16];
          lanes.textsOfPage(new long[1_024], taken);
          assertTrue((taken[group >>> 6] >>> group & 1) != 0, "a group with texts is left out");
        }
      }
    }
  }

  /** On a page of two bodies a packed dictionary is known by its place, that of texts by the place of the first one. */
  @ParameterizedTest
  @CsvSource({"1, 2", "7, 1", "1, 7"})
  void aPackedDictionaryIsKnownByItsPlace(final int firstForm, final int secondForm) {
    final Random random = new Random(4);
    final ShapeAppender shapes = new ShapeAppender(ShapeTable.EMPTY);
    final List<RowRecordFixture> older = oneNameOnManyPaths(new int[] {firstForm, secondForm}, random);
    final List<RowRecordFixture> newer = oneNameOnManyPaths(new int[] {secondForm, firstForm}, random).subList(0, 300);
    try (KeyValueLeafPage below = RowPageReaderPropertyTest.open(RowPageReaderConformanceTest.image(0, older, shapes), shapes.table());
        KeyValueLeafPage above = RowPageReaderPropertyTest.open(RowPageReaderConformanceTest.image(0, newer, shapes), shapes.table());
        KeyValueLeafPage merged = RowLeaf.merge(List.of(above, below), 77, shapes.table())) {
      final RowPage rows = merged.rows();
      assertEquals(2, rows.fragments());
      final RowLanes lanes = RowLanes.ofField(1, -1);
      final int groups = lanes.open(rows);
      final Set<Long> dictionaries = new HashSet<>();
      for (int group = 0; group < groups; group++) {
        final int valueClass = lanes.lane(group, 0);
        assertTrue(lanes.different() > 1, "no dictionary");
        if (valueClass == ValueClass.TEXT) {
          assertEquals(lanes.textOfCode(0) & 0xFFFF_FFFFL, lanes.dictionary());
        } else {
          assertEquals(ValueClass.NUMBER_BYTES, valueClass);
          assertTrue(lanes.dictionary() > 0 && lanes.dictionary() < lanes.memory().byteSize());
        }
        dictionaries.add(lanes.dictionary());
      }
      assertEquals(4, dictionaries.size(), "two columns in each of two bodies");
    }
  }

  /** A page has a record in each of its slots, each a text, and nearly every one is a text of its own that the dictionary has. */
  @Test
  void theTextsOfTheLargestDictionary() {
    final int different = 970;
    final Random random = new Random(3);
    // Letters of so many kinds that packing them gains nothing, and a long text that comes so often that a dictionary does.
    final String longText = random.ints(300, 0x21, 0x2FF).mapToObj(Character::toString).collect(Collectors.joining());
    final List<RowRecordFixture> records = new ArrayList<>();
    final Set<String> expected = new HashSet<>();
    for (int slot = 0; slot < 1_024; slot++) {
      final String text = slot < different
          ? slot + random.ints(6, 0x21, 0x2FF).mapToObj(Character::toString).collect(Collectors.joining())
          : longText;
      expected.add(text);
      // Each has a parent of its own on another page, so it is a row of its own.
      records.add(new RowRecordFixture(slot, 50, new long[] {5_000 + slot, -1, -1, -1, -1}, 0, 0, 1, 1, -1, 1,
          RowRecordFixture.text(text)));
    }
    final ShapeAppender shapes = new ShapeAppender(ShapeTable.EMPTY);
    try (KeyValueLeafPage page =
        RowPageReaderPropertyTest.open(RowPageReaderConformanceTest.image(0, records, shapes), shapes.table())) {
      final RowPage rows = page.rows();
      new RowRecord().moveToRow(rows, 0); // has the places of all values written
      for (final int path : new int[] {-1, 1}) {
        final RowLanes lanes = RowLanes.ofField(1, path);
        assertEquals(1, lanes.open(rows));
        final long[] places = new long[1_024];
        final int count = lanes.textsOfPage(places, new long[16]);
        assertEquals(different + 1, lanes.different());
        assertEquals(different + 1, count);
        final Set<String> found = new HashSet<>();
        for (int i = 0; i < count; i++) {
          found.add(new String(textAt(lanes, places[i]), StandardCharsets.UTF_8));
        }
        assertEquals(expected, found);
      }
    }
  }

  /**
   * A newer fragment has removed the only records with some texts. The dictionary still has them, for it is as it was stored, but the page
   * does not: a scan that asks for the texts without looking at the rows is told to look at them, before another scan has done so and after it.
   */
  @Test
  void theTextsOfRemovedRecordsAreNotOfThePage() {
    final List<RowRecordFixture> older = new ArrayList<>();
    for (int slot = 0; slot < 200; slot++) {
      older.add(new RowRecordFixture(slot, 50, new long[] {5_000 + slot, -1, -1, -1, -1}, 0, 0, 1, 1, -1, 1,
          RowRecordFixture.text(slot < 100 ? "gone " + slot % 4 : "here " + slot % 3)));
    }
    for (final int removed : new int[] {0, 100}) {
      try (KeyValueLeafPage page = below(older, 0, removed, new ShapeAppender(ShapeTable.EMPTY))) {
        final RowPage rows = page.rows();
        new RowRecord().moveToRow(rows, 150); // has the places of all values written
        final RowLanes lanes = RowLanes.ofField(1, 1);
        assertEquals(RowLanes.NOT_KNOWN, lanes.textsOfWholePage(rows, new long[1_024]), "nobody has looked at the rows");
        assertEquals(1, lanes.open(rows));
        assertEquals(200 - removed, lanes.liveCount(0));
        final int texts = RowLanes.ofField(1, 1).textsOfWholePage(rows, new long[1_024]);
        assertEquals(removed == 0 ? 7 : RowLanes.NOT_KNOWN, texts, removed + " removed");
      }
    }
  }
}
