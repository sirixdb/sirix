/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page;

import io.sirix.access.ResourceConfiguration;
import io.sirix.page.row.RowPage;
import io.sirix.page.row.RowRecord;
import io.sirix.page.row.RowRecordFixture;
import io.sirix.page.row.ShapeAppender;
import io.sirix.page.row.ShapeFixture;
import io.sirix.page.row.ShapeTable;
import io.sirix.spec.Verifies;
import net.jqwik.api.ForAll;
import net.jqwik.api.Property;
import org.junit.jupiter.api.Test;

import org.jspecify.annotations.Nullable;

import java.util.ArrayList;
import java.util.Arrays;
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
  private record Said(@Nullable RowRecordFixture record, long overflowPage, int @Nullable [] label) {

    Said(final @Nullable RowRecordFixture record, final long overflowPage) {
      this(record, overflowPage, record == null
          ? null
          : record.label());
    }
  }

  private record Fragment(KeyValueLeafPage page, Map<Integer, Said> says) {
  }

  /** A fragment with records, whole records in overflow pages, or both, in one of the forms. */
  private static Fragment fragment(final Random random, final long pageKey, final int number, final boolean rows,
      final boolean labelled, final ShapeAppender shapes) {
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
    final ResourceConfiguration config = labelled
        ? RowPageFixture.LABELLED
        : RowPageFixture.CONFIG;
    records = labelled
        ? RowPageFixture.withLabels(random, pageKey, records)
        : records.stream().map(RowRecordFixture::withoutLabel).toList();
    final KeyValueLeafPage slotted = RowPageFixture.page(config, pageKey, number, records);
    final Map<Integer, Said> says = new TreeMap<>();
    for (final RowRecordFixture fixture : records) {
      says.put(fixture.slot(), new Said(fixture, RowPageFixture.isOverflow(fixture)
          ? 8L * ((pageKey << 10) + fixture.slot()) + 512
          : -1));
    }
    boolean beside = false;
    for (int i = labelled && random.nextBoolean()
        ? 0
        : random.nextInt(4); i > 0; i--) {
      final int slot = random.nextInt(1_024);
      if (!says.containsKey(slot)) {
        final long place = 8L * random.nextInt(1 << 20) + 8;
        slotted.setPageReference((pageKey << 10) + slot, new PageReference().setKey(place));
        final int[] label = labelled
            ? RowPageFixture.any(random)
            : null;
        if (label != null) {
          // The label of a record that is in its overflow page as a whole stands beside the heap of the page.
          final byte[] bytes = RowRecordFixture.removed(slot).withLabel(label).labelBytes();
          final byte[] image = Arrays.copyOf(bytes, bytes.length + 2);
          image[bytes.length] = (byte) bytes.length;
          slotted.publishSideSlot(slot, slotted.prepareSideSlot(0, image, image.length));
          beside = true;
        }
        says.put(slot, new Said(null, place, label));
      }
    }
    if (!rows || beside) { // a label without a record has no row form
      return new Fragment(slotted, says);
    }
    final byte[] image = RowPageRoundTrip.encode(slotted, shapes);
    slotted.close();
    return new Fragment(RowPageReaderPropertyTest.read(config, image), says);
  }

  @Property(tries = 1_500)
  void theNewestFragmentDecidesEachSlot(@ForAll final long seed) {
    final Random random = new Random(seed);
    final long pageKey = random.nextInt(3) * 40_000L;
    final int count = 1 + random.nextInt(8);
    final int rowsIn8 = 1 + random.nextInt(8);
    final boolean labelled = random.nextBoolean();
    final ShapeAppender shapes = new ShapeAppender(ShapeTable.EMPTY);
    final List<KeyValueLeafPage> pages = new ArrayList<>();
    final Map<Integer, Said> model = new TreeMap<>();
    // Oldest first into the model, newest first into the merge.
    for (int i = 0; i < count; i++) {
      final Fragment fragment = fragment(random, pageKey, i, i == 0 || random.nextInt(8) < rowsIn8, labelled, shapes);
      model.putAll(fragment.says());
      pages.addFirst(fragment.page());
    }
    for (final KeyValueLeafPage page : pages) {
      if (page.needsShapes()) {
        // Each fragment is opened with the table of its revision or a longer one.
        page.openRows(table(random, shapes));
      }
    }
    final boolean expanded = random.nextInt(4) == 0;
    if (expanded) {
      pages.get(random.nextInt(count)).getSlottedPage(); // somebody needed the slots of a cached fragment
    }
    final KeyValueLeafPage merged = RowLeaf.merge(pages, 77, table(random, shapes));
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

  /**
   * What a reader finds in a slot does not depend on where it comes from. The pages here are like those of a
   * collection, in which a row is often like the one before it, for such a page has more to say of the next row than
   * others. Some have gaps, rows of other shapes, removed records and rows that a newer fragment has changed in part.
   */
  @Property(tries = 1_000)
  void anyStepOfAReaderLeadsToTheRecordOfItsSlot(@ForAll final long seed) {
    final Random random = new Random(seed);
    final ShapeAppender shapes = new ShapeAppender(ShapeTable.EMPTY);
    final Map<Integer, Said> model = new TreeMap<>();
    final int size = 1 + random.nextInt(12);
    final int regular = 1 + random.nextInt(12);
    for (int slot = 0, row = 0; slot < 1_000; row++) {
      final List<RowRecordFixture> object = RowPageReaderConformanceTest.objects(1, random.nextInt(regular) == 0
          ? random.nextInt(12)
          : size - 1);
      final int removed = random.nextInt(4 * regular) == 0
          ? random.nextInt(object.size())
          : -1;
      for (final RowRecordFixture template : object) {
        final RowRecordFixture fixture = RowPageReaderConformanceTest.moved(template, slot);
        model.put(fixture.slot(), new Said(template.slot() == removed
            ? RowRecordFixture.removed(fixture.slot())
            : changed(fixture, row), -1));
      }
      slot += object.size() + (random.nextInt(3 * regular) == 0
          ? random.nextInt(3)
          : 0);
    }
    final List<KeyValueLeafPage> pages = new ArrayList<>();
    pages.add(page(shapes, true, records(model)));
    for (int fragment = random.nextInt(3); fragment > 0; fragment--) {
      final Map<Integer, Said> newer = new TreeMap<>();
      for (int i = 1 + random.nextInt(8); i > 0; i--) {
        final int slot = random.nextInt(1_000);
        final Said said = model.get(slot);
        if (said != null && said.record().kind() != RowRecord.REMOVED) {
          newer.put(slot, new Said(changed(said.record(), 5_000 + slot), -1));
        }
      }
      if (!newer.isEmpty()) {
        model.putAll(newer);
        pages.addFirst(page(shapes, true, records(newer)));
      }
    }
    final KeyValueLeafPage merged = RowLeaf.merge(pages, 9, shapes.table());
    pages.forEach(KeyValueLeafPage::close);
    final RowPage rows = merged.rows();
    final RowRecord reader = new RowRecord();
    int slot = 0;
    for (int step = 0; step < 1_500; step++) {
      final Said said = model.get(slot);
      if (said == null) {
        assertEquals(RowRecord.NO_ROW, reader.moveTo(rows, slot), "slot " + slot);
      } else {
        RowPageReaderPropertyTest.requireRecord(rows, reader, said.record(), 0);
      }
      slot = switch (random.nextInt(8)) {
        case 0 -> random.nextInt(1_024);
        case 1 -> slot + 1024 - 1 - random.nextInt(20);
        case 2, 3 -> slot + 1;
        case 4 -> slot + random.nextInt(3 * size);
        default -> slot + size;
      } % 1_024;
    }
    merged.close();
  }

  /** The record with revisions and a value of its own. */
  private static RowRecordFixture changed(final RowRecordFixture fixture, final int row) {
    return new RowRecordFixture(fixture.slot(), fixture.kind(), fixture.links(), fixture.children(),
        fixture.descendants(),
        fixture.name(), fixture.path(), row, row + 1, fixture.value() == null
            ? null
            : RowRecordFixture.number(2, 1_000L * row + fixture.slot()));
  }

  private static RowRecordFixture[] records(final Map<Integer, Said> model) {
    return model.values().stream().map(Said::record).toArray(RowRecordFixture[]::new);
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
      requireLabel(said, merged, slot);
      if (rows == null) {
        continue;
      }
      final boolean inRest = rest != null && rest.hasSlot(slot);
      assertEquals(said != null && said.record() != null, rows.covers(slot) || inRest);
      assertFalse(rows.covers(slot) && inRest);
      if (inRest) {
        assertArrayEquals(said.record().image(firstKey), rest.getSlotAsByteArray(slot));
        RowPageReaderPropertyTest.requireLabel(said.record(), rest.getDeweyIdAsByteArray(slot));
      } else if (rows.covers(slot)) {
        RowPageReaderPropertyTest.requireRecord(rows, reader, said.record(), firstKey);
      }
    }
  }

  private static void requireLabel(final @Nullable Said said, final KeyValueLeafPage merged, final int slot) {
    final byte[] label = merged.getDeweyIdAsByteArray(slot);
    assertArrayEquals(said == null
        ? new byte[0]
        : RowRecordFixture.removed(slot).withLabel(said.label()).labelBytes(), label == null
            ? new byte[0]
            : label, "the label of slot " + slot);
  }

  private static void requireSlots(final KeyValueLeafPage merged, final Map<Integer, Said> model) {
    final long firstKey = merged.getPageKey() << 10;
    for (int slot = 0; slot < 1_024; slot++) {
      final Said said = model.get(slot);
      final byte[] expected = said == null || said.record() == null
          ? null
          : said.record().image(firstKey);
      assertArrayEquals(expected, merged.getSlotAsByteArray(slot), "slot " + slot);
      requireLabel(said, merged, slot);
    }
    assertEquals(model.size(), merged.size());
  }

  /**
   * The table of whoever wrote the shapes, or one as each transaction can have it that reads the store: it takes shapes when they are asked
   * for, so a shape stands at another place in each (FMT-267).
   */
  private static ShapeTable table(final Random random, final ShapeAppender shapes) {
    if (!shapes.hasNewShapes() || random.nextInt(3) == 0) {
      return shapes.table();
    }
    final ShapeTable stored = ShapeFixture.stored(shapes);
    for (int asked = random.nextInt(4); asked > 0; asked--) {
      stored.records(random.nextInt(stored.size()));
    }
    return stored;
  }

  private static KeyValueLeafPage page(final ShapeAppender shapes, final boolean rows, final RowRecordFixture... records) {
    final KeyValueLeafPage slotted = RowPageFixture.page(0, 1, List.of(records));
    if (!rows) {
      return slotted;
    }
    final byte[] image = RowPageRoundTrip.encode(slotted, shapes);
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

  /** What a page notes behind its slots, here that it only keeps slot 0, is no slot of the merged page. */
  @Test
  void slotsThatAFragmentOnlyKeepsAreNotMerged() {
    final ShapeAppender shapes = new ShapeAppender(ShapeTable.EMPTY);
    final KeyValueLeafPage slots = page(shapes, false, object(3, 6), object(1_023, 7));
    PageLayout.markSlotPreserved(slots.getSlottedPage(), 0);
    final KeyValueLeafPage newer = page(shapes, true, object(5, 4));
    final KeyValueLeafPage merged = RowLeaf.merge(List.of(newer, slots), 3, shapes.table());
    assertEquals(3, merged.size());
    assertNull(merged.getSlotAsByteArray(0));
    assertArrayEquals(object(3, 6).image(0), merged.getSlotAsByteArray(3));
    assertArrayEquals(object(5, 4).image(0), merged.getSlotAsByteArray(5));
    assertArrayEquals(object(1_023, 7).image(0), merged.getSlotAsByteArray(1_023));
    for (final KeyValueLeafPage page : List.of(slots, newer, merged)) {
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
