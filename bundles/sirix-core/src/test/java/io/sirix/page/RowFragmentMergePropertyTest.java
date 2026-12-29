/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page;

import io.sirix.page.row.RowPage;
import io.sirix.page.row.RowRecord;
import io.sirix.page.row.RowRecordFixture;
import io.sirix.page.row.ShapeAppender;
import io.sirix.page.row.ShapeTable;
import io.sirix.spec.Verifies;
import net.jqwik.api.ForAll;
import net.jqwik.api.Property;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.TreeMap;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** FMT-272, rule 6: fragments of both forms in any order say what a model says that applies them slot by slot. */
@Verifies("FMT-272")
final class RowFragmentMergePropertyTest {

  /** What the newest fragment that speaks of a slot says: a record, or only an overflow page. */
  private record Said(RowRecordFixture record, long overflowPage) {
  }

  private record Fragment(KeyValueLeafPage page, Map<Integer, Said> says) {
  }

  /** A fragment with records, whole records in overflow pages, or both, in one of the forms. */
  private static Fragment fragment(final Random random, final long pageKey, final int number, final boolean rows,
      final ShapeAppender shapes) {
    // Every fragment may have packed columns, so that they are read from other bodies than the first too.
    List<RowRecordFixture> records = random.nextInt(3) == 0
        ? PackedColumnFixture.random(random)
        : RowPageFixture.random(random, pageKey);
    if (random.nextInt(3) == 0) {
      final int keep = random.nextInt(8); // a small change, as most fragments are
      records = records.stream().filter(_ -> random.nextInt(8) <= keep).toList();
      if (records.isEmpty()) {
        records = List.of(RowRecordFixture.removed(random.nextInt(1_024)));
      }
    }
    final KeyValueLeafPage slotted = RowPageFixture.page(pageKey, number, records);
    final Map<Integer, Said> says = new TreeMap<>();
    for (final RowRecordFixture record : records) {
      says.put(record.slot(), new Said(record, RowPageFixture.isOverflow(record)
          ? 8L * ((pageKey << 10) + record.slot()) + 512
          : -1));
    }
    for (int i = random.nextInt(4); i > 0; i--) {
      final int slot = random.nextInt(1_024);
      if (!says.containsKey(slot)) {
        final long place = 8L * random.nextInt(1 << 20) + 8;
        slotted.setPageReference((pageKey << 10) + slot, new PageReference().setKey(place));
        says.put(slot, new Said(null, place));
      }
    }
    if (!rows) {
      return new Fragment(slotted, says);
    }
    final byte[] image = RowPageRoundTrip.encode(RowPageFixture.CONFIG, slotted, shapes);
    slotted.close();
    return new Fragment(RowPageReaderPropertyTest.read(image), says);
  }

  @Property(tries = 1_500)
  void theNewestFragmentDecidesEachSlot(@ForAll final long seed) {
    final Random random = new Random(seed);
    final long pageKey = random.nextInt(3) * 40_000L;
    final int count = 1 + random.nextInt(8);
    final int rowsIn8 = 1 + random.nextInt(8);
    final ShapeAppender shapes = new ShapeAppender(ShapeTable.EMPTY);
    final List<KeyValueLeafPage> pages = new ArrayList<>();
    final Map<Integer, Said> model = new TreeMap<>();
    // Oldest first into the model, newest first into the merge.
    for (int i = 0; i < count; i++) {
      final Fragment fragment = fragment(random, pageKey, i, i == 0 || random.nextInt(8) < rowsIn8, shapes);
      model.putAll(fragment.says());
      pages.addFirst(fragment.page());
    }
    for (final KeyValueLeafPage page : pages) {
      if (page.needsShapes()) {
        // Each fragment is opened with the table of its revision or a longer one.
        page.openRows(shapes.table());
      }
    }
    final boolean expanded = random.nextInt(4) == 0;
    if (expanded) {
      pages.get(random.nextInt(count)).getSlottedPage(); // somebody needed the slots of a cached fragment
    }
    final KeyValueLeafPage merged = RowLeaf.merge(pages, 77, shapes.table());
    for (final KeyValueLeafPage page : pages) {
      if (!expanded && page.holdsRows()) {
        assertNotNull(page.rows(), "the merge made slots of a fragment");
      }
      page.close(); // the merged page has to stand by itself
    }
    try {
      assertEquals(pageKey, merged.getPageKey());
      assertEquals(77, merged.getRevision());
      assertEquals(model.size(), merged.size());
      requireModel(merged, model);
      requireSlots(merged, model);
    } finally {
      merged.close();
    }
  }

  private static void requireModel(final KeyValueLeafPage merged, final Map<Integer, Said> model) {
    final RowPage rows = merged.rows();
    final KeyValueLeafPage rest = merged.slottedRest();
    final RowRecord reader = new RowRecord();
    final long firstKey = merged.getPageKey() << 10;
    for (int slot = 0; slot < 1_024; slot++) {
      final Said said = model.get(slot);
      final PageReference reference = merged.getPageReference(firstKey + slot);
      assertEquals(said == null
          ? -1
          : said.overflowPage(), reference == null
              ? -1
              : reference.getKey(), "overflow page of slot " + slot);
      if (rows == null) {
        continue;
      }
      final boolean inRest = rest != null && rest.hasSlot(slot);
      assertEquals(said != null && said.record() != null, rows.covers(slot) || inRest);
      assertFalse(rows.covers(slot) && inRest);
      if (inRest) {
        assertArrayEquals(said.record().image(firstKey), rest.getSlotAsByteArray(slot));
      } else if (rows.covers(slot)) {
        RowPageReaderPropertyTest.requireRecord(rows, reader, said.record(), firstKey);
      }
    }
  }

  private static void requireSlots(final KeyValueLeafPage merged, final Map<Integer, Said> model) {
    final long firstKey = merged.getPageKey() << 10;
    for (int slot = 0; slot < 1_024; slot++) {
      final Said said = model.get(slot);
      final byte[] expected = said == null || said.record() == null
          ? null
          : said.record().image(firstKey);
      assertArrayEquals(expected, merged.getSlotAsByteArray(slot), "slot " + slot);
    }
    assertEquals(model.size(), merged.size());
  }

  private static KeyValueLeafPage page(final ShapeAppender shapes, final boolean rows, final RowRecordFixture... records) {
    final KeyValueLeafPage slotted = RowPageFixture.page(0, 1, List.of(records));
    if (!rows) {
      return slotted;
    }
    final byte[] image = RowPageRoundTrip.encode(RowPageFixture.CONFIG, slotted, shapes);
    slotted.close();
    return RowPageReaderPropertyTest.open(image, shapes.table());
  }

  private static RowRecordFixture object(final int slot, final long children) {
    return new RowRecordFixture(slot, 24, new long[] {900, -1, -1, 901, 902}, children, children, -1, -1, -1, 1, null);
  }

  /** An older fragment of which nothing is left is not kept, and no row at all gives a page of slots. */
  @Test
  void whatIsHiddenCompletelyIsNotKept() {
    final ShapeAppender shapes = new ShapeAppender(ShapeTable.EMPTY);
    final KeyValueLeafPage old = page(shapes, true, object(3, 2));
    final KeyValueLeafPage newer = page(shapes, true, object(3, 4), object(5, 4));
    final KeyValueLeafPage slots = page(shapes, false, object(3, 6), RowRecordFixture.removed(5));
    final KeyValueLeafPage two = RowLeaf.merge(List.of(newer, old), 2, shapes.table());
    assertEquals(1, two.rows().fragments());
    assertNull(two.slottedRest());
    final KeyValueLeafPage three = RowLeaf.merge(List.of(slots, newer, old), 3, shapes.table());
    assertFalse(three.holdsRows());
    assertArrayEquals(object(3, 6).image(0), three.getSlotAsByteArray(3));
    assertArrayEquals(new byte[] {5}, three.getSlotAsByteArray(5));
    final KeyValueLeafPage only = RowPageFixture.page(0, 1, List.of());
    only.setPageReference(3, new PageReference().setKey(64));
    only.setPageReference(5, new PageReference().setKey(72));
    final KeyValueLeafPage references = RowLeaf.merge(List.of(only, newer), 3, shapes.table());
    assertEquals(2, references.size());
    assertNull(references.getSlotAsByteArray(3));
    assertEquals(64, references.getPageReference(3).getKey());
    for (final KeyValueLeafPage page : List.of(old, newer, slots, two, three, only, references)) {
      page.close();
    }
  }

  /** The slots beside the rows are in the memory of the page and take no more of it than they need. */
  @Test
  void theMemoryOfAMergedPageIsCounted() {
    final ShapeAppender shapes = new ShapeAppender(ShapeTable.EMPTY);
    final KeyValueLeafPage old = page(shapes, true, object(3, 2), object(5, 2));
    final KeyValueLeafPage newer = page(shapes, false, object(5, 4));
    final KeyValueLeafPage merged = RowLeaf.merge(List.of(newer, old), 2, shapes.table());
    final long rest = merged.slottedRest().getActualMemorySize();
    assertTrue(rest < PageLayout.INITIAL_PAGE_SIZE, "the slots take " + rest + " bytes");
    final long asRows = merged.getActualMemorySize();
    assertTrue(asRows >= rest + merged.rows().frameBytes());
    merged.getSlottedPage();
    assertTrue(merged.getActualMemorySize() >= asRows + PageLayout.INITIAL_PAGE_SIZE);
    for (final KeyValueLeafPage page : List.of(old, newer, merged)) {
      page.close();
    }
  }

  @Test
  void aFragmentOfAnotherPageIsRefused() {
    final ShapeAppender shapes = new ShapeAppender(ShapeTable.EMPTY);
    final KeyValueLeafPage one = page(shapes, true, object(3, 2));
    final KeyValueLeafPage other = RowPageFixture.page(7, 1, List.of(object(3, 2)));
    assertEquals("Fragment 1 of page 0 is one of page 7",
        assertThrows(IllegalArgumentException.class, () -> RowLeaf.merge(List.of(one, other), 2, shapes.table())).getMessage());
    one.close();
    other.close();
  }
}
