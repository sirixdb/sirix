/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page;

import io.sirix.node.Bytes;
import io.sirix.node.NodeKind;
import io.sirix.page.pax.DoubleRegion;
import io.sirix.page.row.RowLanes;
import io.sirix.page.row.RowPage;
import io.sirix.page.row.RowRecordFixture;
import io.sirix.page.row.ShapeAppender;
import io.sirix.page.row.ShapeTable;
import io.sirix.page.row.TimeBounds;
import io.sirix.page.row.TimestampText;
import io.sirix.page.row.ValueClass;
import io.sirix.spec.Verifies;

import net.jqwik.api.ForAll;
import net.jqwik.api.Property;

import org.junit.jupiter.api.Test;

import java.lang.foreign.ValueLayout;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.TreeMap;
import java.util.TreeSet;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** FMT-274: the lanes of a page and the records beside them are the records of the page, once each and with their values. */
@Verifies("FMT-274")
final class RowLanesConformanceTest {

  /** One view is kept for all pages of a run, as a scan does. */
  private final Map<Long, RowLanes> views = new HashMap<>();
  private int rowsInLanes;
  private int comparedRanges;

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
        records.forEach(record -> inRows.put(record.slot(), record));
      } else {
        pages.addFirst(slotted);
        records.forEach(record -> inRows.remove(record.slot())); // beside the rows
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

  private void checkFields(final Random random, final List<List<RowRecordFixture>> fragments,
      final ShapeAppender shapes) {
    final Map<Integer, RowRecordFixture> inRows = new TreeMap<>();
    final KeyValueLeafPage page = merged(random, fragments, shapes, inRows);
    try {
      final RowPage rows = page.rows();
      if (rows == null) {
        assertTrue(inRows.isEmpty());
        return;
      }
      final Map<Long, TreeSet<Integer>> fields = new HashMap<>();
      for (final RowRecordFixture record : inRows.values()) {
        if (record.kind() >= 48) {
          fields.computeIfAbsent((long) record.name() << 32 | record.path() & 0xFFFF_FFFFL, _ -> new TreeSet<>()).add(record.slot());
          fields.computeIfAbsent((long) record.name() << 32 | 0xFFFF_FFFFL, _ -> new TreeSet<>()).add(record.slot());
        }
      }
      fields.forEach((key, slots) -> checkField(random, rows, (int) (key >>> 32), key.intValue(), slots, inRows));
      // A field that no row has: no group, and nothing to read one by one.
      final RowLanes none = view(123_456, -1);
      assertEquals(0, none.open(rows));
      assertEquals(0, none.otherCount());
      assertFalse(none.hasName());
      for (final RowRecordFixture record : inRows.values()) {
        if (record.kind() >= 48) {
          // No row has the path, but the page is still one with the name.
          final RowLanes elsewhere = view(record.name(), 123_456_789);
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
  }

  private void checkValues(final Random random, final RowLanes lanes, final int group, final int field, final int[] slots,
      final long[] live, final Map<Integer, RowRecordFixture> records) {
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
          checkRanges(random, lanes, group, slots, live, numbers);
        }
      }
      case ValueClass.TEXT, ValueClass.NUMBER_BYTES -> checkTexts(random, lanes, group, slots, live, records, valueClass);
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
        checkRanges(random, lanes, group, slots, live, numbers);
        checkTimes(random, lanes, group, slots, live, records, valueClass);
      }
    }
  }

  private static void requireNumber(final int valueClass, final long number, final RowRecordFixture record) {
    final byte[] stored = record.value();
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

  private void checkRanges(final Random random, final RowLanes lanes, final int group, final int[] slots,
      final long[] live, final long[] numbers) {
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

  /** The order of the texts of a class of times is the order of their numbers, for any text that is compared with them. */
  private static void checkTimes(final Random random, final RowLanes lanes, final int group, final int[] slots,
      final long[] live, final Map<Integer, RowRecordFixture> records, final int timeClass) {
    final int rows = lanes.rows(group);
    final byte[][] literals = {new byte[0], "~".getBytes(StandardCharsets.UTF_8), "2024".getBytes(StandardCharsets.UTF_8), null,
        null};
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
          final int order =
              Arrays.compareUnsigned(RowRecordFixture.textOf(records.get(slots[row]).value()), literal);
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
      codes[rows == 1_024 ? 0 : rows] = 77;
      lanes.ownTexts(group, codes);
      assertTrue(rows == 1_024 || codes[rows] == 77);
    }
    for (int row = 0; row < rows; row++) {
      if (slots[row] < 0) {
        continue;
      }
      final byte[] stored = records.get(slots[row]).value();
      final byte[] expected = valueClass == ValueClass.TEXT
          ? RowRecordFixture.textOf(stored)
          : stored;
      assertArrayEquals(expected, textAt(lanes, lanes.textOfRow(row)));
      if (valueClass == ValueClass.NUMBER_BYTES) {
        final Number number = NodeKind.deserializeNumber(Bytes.wrapForRead(stored));
        assertEquals(number, lanes.numberValue(row));
        final int[] scale = new int[1];
        final long unscaled = lanes.decimal(lanes.textOfRow(row), scale);
        if (scale[0] != KeyValueLeafPage.DECIMAL_SCALE_UNAVAILABLE) {
          assertEquals(number, BigDecimal.valueOf(unscaled, scale[0]));
        } else {
          assertFalse(number instanceof BigDecimal decimal && decimal.unscaledValue().bitLength() < Long.SIZE
              && decimal.scale() >= 0 && decimal.scale() <= DoubleRegion.MAX_DECIMAL_SCALE);
        }
      }
      assertArrayEquals(expected, textAt(lanes, different > 0
          ? lanes.textOfCode((int) codes[row])
          : codes[row]));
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
      lanes.keepLive(group, bits);
      for (int row = 0; row < rows; row++) {
        final int code = (int) codes[row];
        assertEquals((live[row >>> 6] >>> row & 1) != 0 && (set[code >>> 6] >>> code & 1) != 0,
            (bits[row >>> 6] >>> row & 1) != 0);
      }
    }
  }

  private static byte[] textAt(final RowLanes lanes, final long found) {
    return lanes.memory().asSlice(found & 0xFFFF_FFFFL, found >>> 32).toArray(ValueLayout.JAVA_BYTE);
  }

  // ==================== FIELDS OF ONE OBJECT ====================

  /** Objects one behind the other, of up to seven fields in any order, some with a field twice. */
  private static List<RowRecordFixture> objects(final Random random) {
    final List<RowRecordFixture> records = new ArrayList<>();
    final int forms = 1 + random.nextInt(3);
    final int[][] names = new int[forms][];
    final int[][] kinds = new int[forms][];
    final int numberSize = 1 + random.nextInt(40);
    for (int form = 0; form < forms; form++) {
      final int fields = random.nextInt(8);
      names[form] = random.ints(fields, 1, 7).toArray();
      kinds[form] = random.ints(fields, 48, 52).toArray();
    }
    int slot = 1 + random.nextInt(5);
    int step = random.nextInt(1_000_000);
    final int last = random.nextInt(2) == 0
        ? 1_015
        : 1 + random.nextInt(1_015);
    while (slot < last) {
      final int form = random.nextInt(forms);
      final int fields = names[form].length;
      final int object = slot++;
      records.add(new RowRecordFixture(object, 24, new long[] {0, -1, -1, fields == 0
          ? -1
          : object + 1, fields == 0
              ? -1
              : object + fields}, fields, fields, -1, -1, -1, 1, null));
      for (int i = 0; i < fields; i++, slot++) {
        final int name = names[form][i];
        final byte[] value = switch (kinds[form][i]) {
          case 48 -> new byte[] {(byte) random.nextInt(2)};
          case 49 -> random.nextInt(9) == 0
              ? RowRecordFixture.number(3, random.nextLong())
              : RowRecordFixture.number(2, random.nextInt() >> 32 - Math.min(32, numberSize));
          case 50 -> RowRecordFixture.text(random.nextInt(3) == 0
              ? "text " + random.nextInt(9)
              : String.format("2024-0%d-1%dT10:%02d:%02d", 1 + random.nextInt(9), random.nextInt(9), step / 60 % 60,
                  step++ % 60));
          default -> null;
        };
        records.add(new RowRecordFixture(slot, kinds[form][i], new long[] {object, i == fields - 1
            ? -1
            : slot + 1, i == 0
                ? -1
                : slot - 1, -1, -1}, 0, 0, name, name, -1, 1, value));
      }
    }
    if (records.isEmpty()) {
      records.add(RowRecordFixture.removed(1));
    }
    return records;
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
        inRows.values().stream().filter(record -> record.kind() >= 48 && record.name() == name
            && (path == -1 || record.path() == path)).forEach(record -> expected.add(record.slot()));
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
          final RowRecordFixture record = records.get((int) child);
          if (record.kind() >= 48 && record.name() == names[field]) {
            assertEquals(-1, found, "a field that an object has twice is not one lane");
            found = record.slot();
          }
          child = record.links()[1];
        }
        assertEquals(found, slots[row]);
        assertEquals(found < 0
            ? RowLanes.MISSING
            : records.get(found).kind(), lanes.kind(group, field));
      }
      if (lanes.kind(group, field) == RowLanes.MISSING) {
        assertEquals(RowLanes.MISSING, lanes.lane(group, field));
      } else {
        checkValues(random, lanes, group, field, slots, live, records);
      }
    }
  }

  /** Pages as an import writes them must come from the lanes, or the tests above check only the way around them. */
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
}
