/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page;

import io.sirix.page.row.RowComparison;
import io.sirix.page.row.RowPage;
import io.sirix.page.row.RowRecordFixture;
import io.sirix.page.row.ShapeAppender;
import io.sirix.page.row.ShapeTable;
import io.sirix.spec.Verifies;

import net.jqwik.api.ForAll;
import net.jqwik.api.Property;
import net.jqwik.api.statistics.Statistics;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.TreeMap;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * FMT-279, rule 1: two row pages have the same record at a slot when the slotted records would have
 * the same bytes.
 */
@Verifies("FMT-279")
final class RowComparisonConformanceTest {

  private final RowComparison comparison = new RowComparison();

  /** A record with one thing of it changed. */
  private static RowRecordFixture changed(final Random random, final RowRecordFixture fixture) {
    final long[] links = fixture.links().clone();
    long children = fixture.children();
    long descendants = fixture.descendants();
    int name = fixture.name();
    int path = fixture.path();
    int previous = fixture.previous();
    int last = fixture.last();
    byte[] value = fixture.value();
    int[] label = fixture.label();
    switch (random.nextInt(label == null
        ? 8
        : 9)) {
      case 8 -> label = RowPageFixture.any(random);
      case 0 -> links[random.nextInt(5)] = (long) random.nextInt(3) - 1;
      case 1 -> children++;
      case 2 -> descendants += descendants < 0
          ? 0
          : 1;
      case 3 -> name++;
      case 4 -> path++;
      case 5 -> previous++;
      case 6 -> last++;
      default -> {
        if (fixture.kind() == 27 || fixture.kind() == 48) {
          value = new byte[] {(byte) (value[0] ^ 1)};
        } else if (value != null && (fixture.kind() == 28 || fixture.kind() == 49)) {
          value = RowRecordFixture.number(2, random.nextInt(5));
        } else if (value != null) {
          value = RowRecordFixture.text(random.nextBoolean()
              ? "2024-01-0" + random.nextInt(10)
              : "text " + random.nextInt(3));
        }
      }
    }
    return new RowRecordFixture(fixture.slot(), fixture.kind(), links, children, descendants, name, path, previous,
        last,
        value).withLabel(label);
  }

  /** Both forms of the page, for a record can be in rows in one revision and slotted in the other. */
  private void requireSameWithSlots(final KeyValueLeafPage slotted, final RowPage rows,
      final Map<Integer, RowRecordFixture> ofSlots, final Map<Integer, RowRecordFixture> ofRows) {
    for (final RowRecordFixture fixture : ofSlots.values()) {
      final RowRecordFixture other = ofRows.get(fixture.slot());
      final boolean expected = other != null && fixture.kind() != 5 && !RowPageFixture.isOverflow(fixture)
          && Arrays.equals(fixture.image(rows.pageKey() << 10), other.image(rows.pageKey() << 10))
          && Arrays.equals(fixture.labelBytes(), other.labelBytes());
      assertEquals(expected, comparison.isSame(rows, slotted.getSlottedPage(), fixture.slot()),
          () -> "slotted " + fixture + " and in a row " + other);
    }
  }

  private static KeyValueLeafPage page(final List<RowRecordFixture> records, final ShapeAppender shapes) {
    return page(0, records, shapes);
  }

  private static KeyValueLeafPage page(final long pageKey, final List<RowRecordFixture> records, final ShapeAppender shapes) {
    final KeyValueLeafPage slotted = RowPageFixture.page(pageKey, 1, records);
    final byte[] image = RowPageRoundTrip.encode(slotted, shapes);
    slotted.close();
    return RowPageReaderPropertyTest.read(image);
  }

  /** The length of a label has two bytes: a label deep in a document can have more than 255. */
  @Test
  void aLabelOfMoreThan255BytesIsTheSameInBothForms() {
    final ShapeAppender shapes = new ShapeAppender(ShapeTable.EMPTY);
    final Map<Integer, RowRecordFixture> records = new HashMap<>();
    final Map<Integer, RowRecordFixture> others = new HashMap<>();
    for (int slot = 0; slot < 8; slot++) {
      final int[] label = new int[253 + slot]; // each division has one byte
      Arrays.fill(label, 1);
      final RowRecordFixture record = new RowRecordFixture(slot, 24, new long[] {5_000 + slot, -1, -1, -1, -1}, 0, 0, 0, 0, -1, 1, null);
      records.put(slot, record.withLabel(label));
      assertEquals(253 + slot, records.get(slot).labelBytes().length);
      final int[] other = label.clone();
      other[252 + slot] = 2;
      others.put(slot, record.withLabel(other));
    }
    final KeyValueLeafPage rows = page(List.copyOf(new TreeMap<>(records).values()), shapes);
    final KeyValueLeafPage slotted = RowPageFixture.page(0, 1, List.copyOf(new TreeMap<>(records).values()));
    final KeyValueLeafPage slottedOthers = RowPageFixture.page(0, 1, List.copyOf(new TreeMap<>(others).values()));
    try (rows; slotted; slottedOthers) {
      rows.openRows(shapes.table());
      for (final RowRecordFixture record : records.values()) {
        assertArrayEquals(record.labelBytes(), rows.rows().labelOfSlot(record.slot()));
      }
      requireSameWithSlots(slotted, rows.rows(), records, records);
      requireSameWithSlots(slottedOthers, rows.rows(), others, records);
    }
  }

  /** One decimal of scale 64 keeps a whole column from being packed (FMT-278), and the others stay what they were. */
  @Test
  void aDecimalIsTheSameWhetherItsPageHasItPackedOrNot() {
    final ShapeAppender shapes = new ShapeAppender(ShapeTable.EMPTY);
    final List<byte @Nullable []> packed = new ArrayList<>();
    final List<byte @Nullable []> plain = new ArrayList<>();
    for (int row = 0; row < 50; row++) {
      final byte[] number = PackedColumnFixture.decimals(row * row + ".25").getFirst();
      packed.add(row == 7
          ? PackedColumnFixture.decimals("0.25").getFirst()
          : number);
      plain.add(row == 9
          ? PackedColumnFixture.decimals("1E-64").getFirst()
          : number);
    }
    final List<RowRecordFixture> before = PackedColumnFixture.rows(PackedColumnFixture.NUMBER, packed);
    final List<RowRecordFixture> after = PackedColumnFixture.rows(PackedColumnFixture.NUMBER, plain);
    final KeyValueLeafPage oldPage = page(before, shapes);
    final KeyValueLeafPage newPage = page(after, shapes);
    try (oldPage; newPage) {
      oldPage.openRows(shapes.table());
      newPage.openRows(shapes.table());
      int different = 0;
      for (int i = 0; i < before.size(); i++) {
        final int slot = before.get(i).slot();
        final boolean expected = Arrays.equals(before.get(i).image(0), after.get(i).image(0));
        different += expected
            ? 0
            : 1;
        assertEquals(expected, comparison.isSame(oldPage.rows(), newPage.rows(), slot), "slot " + slot);
        assertEquals(expected, comparison.isSame(newPage.rows(), oldPage.rows(), slot), "slot " + slot);
        assertTrue(comparison.isSame(oldPage.rows(), oldPage.rows(), slot), "slot " + slot);
        assertTrue(comparison.isSame(newPage.rows(), newPage.rows(), slot), "slot " + slot);
      }
      assertEquals(2, different);
      final KeyValueLeafPage slotted = RowPageFixture.page(0, 1, after);
      try (slotted) {
        for (int i = 0; i < before.size(); i++) {
          assertEquals(Arrays.equals(before.get(i).image(0), after.get(i).image(0)),
              comparison.isSame(oldPage.rows(), slotted.getSlottedPage(), before.get(i).slot()));
        }
      }
    }
  }

  /** A slotted record that the row form cannot give back has to be read, whatever stood in the record that was compared before. */
  @Test
  void aSlottedRecordInAnotherFormIsNotSaidToBeTheSame() {
    final ShapeAppender shapes = new ShapeAppender(ShapeTable.EMPTY);
    final List<RowRecordFixture> plain = PackedColumnFixture.rows(PackedColumnFixture.NUMBER,
        Collections.singletonList(RowRecordFixture.number(2, 5)));
    final List<RowRecordFixture> longer =
        PackedColumnFixture.rows(PackedColumnFixture.NUMBER, Collections.singletonList(new byte[] {2, (byte) 0x8A, 0}));
    final KeyValueLeafPage rows = page(plain, shapes);
    final KeyValueLeafPage before = RowPageFixture.page(0, 1, plain);
    final KeyValueLeafPage after = RowPageFixture.page(0, 1, longer);
    try (rows; before; after) {
      rows.openRows(shapes.table());
      final int slot = plain.getLast().slot();
      assertTrue(comparison.isSame(rows.rows(), before.getSlottedPage(), slot));
      assertFalse(comparison.isSame(rows.rows(), after.getSlottedPage(), slot), "the number has a byte too many");
    }
  }

  @Property(tries = 1_000)
  void sameSlotsHaveTheSameBytes(@ForAll final long seed) {
    final Random random = new Random(seed);
    final long pageKey = random.nextInt(3) * 1_000_003L;
    final ShapeAppender shapes = new ShapeAppender(ShapeTable.EMPTY);
    final List<RowRecordFixture> before = RowPageFixture.randomWithLabels(random, pageKey);
    final List<RowRecordFixture> after = new ArrayList<>();
    for (final RowRecordFixture fixture : before) {
      switch (random.nextInt(12)) {
        case 0 -> after.add(RowRecordFixture.removed(fixture.slot()));
        case 1, 2, 3 -> after.add(fixture.kind() == 5
            ? fixture
            : changed(random, fixture));
        case 4 -> {
          // Not on the page.
        }
        default -> after.add(fixture);
      }
    }
    if (after.isEmpty()) {
      after.add(before.getFirst());
    }
    if (random.nextInt(3) == 0 && before.stream().allMatch(fixture -> fixture.label() != null || fixture.kind() == 5)) {
      after.replaceAll(fixture -> fixture.withLabel(null)); // a record with a label is not the one without
    }
    final KeyValueLeafPage oldPage = page(pageKey, before, shapes);
    final KeyValueLeafPage newPage = page(pageKey, after, shapes);
    try {
      oldPage.openRows(shapes.table());
      newPage.openRows(shapes.table());
      final Map<Integer, RowRecordFixture> left = new HashMap<>();
      before.forEach(fixture -> left.put(fixture.slot(), fixture));
      final Map<Integer, RowRecordFixture> right = new HashMap<>();
      after.forEach(fixture -> right.put(fixture.slot(), fixture));
      final RowPage oldRows = oldPage.rows();
      final RowPage newRows = newPage.rows();
      int same = 0;
      for (int slot = 0; slot < 1_024; slot++) {
        final RowRecordFixture old = left.get(slot);
        final RowRecordFixture found = right.get(slot);
        final boolean expected = old != null && found != null && old.kind() != 5 && !RowPageFixture.isOverflow(old)
            && Arrays.equals(old.image(pageKey << 10), found.image(pageKey << 10))
            && Arrays.equals(old.labelBytes(), found.labelBytes());
        assertEquals(expected, comparison.isSame(oldRows, newRows, slot), () -> old + " and " + found);
        same += expected
            ? 1
            : 0;
      }
      final KeyValueLeafPage slottedBefore = RowPageFixture.page(pageKey, 1, before);
      final KeyValueLeafPage slottedAfter = RowPageFixture.page(pageKey, 1, after);
      try (slottedBefore; slottedAfter) {
        requireSameWithSlots(slottedBefore, newRows, left, right);
        requireSameWithSlots(slottedAfter, oldRows, right, left);
      }
      Statistics.collect(same > 0, same < before.size());
    } finally {
      oldPage.close();
      newPage.close();
    }
  }
}
