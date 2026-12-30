/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page;

import io.sirix.node.Bytes;
import io.sirix.node.NodeKind;
import io.sirix.page.row.RowPage;
import io.sirix.page.row.RowRecord;
import io.sirix.page.row.RowRecordFixture;
import io.sirix.page.row.ShapeAppender;
import io.sirix.page.row.ShapeEntry;
import io.sirix.page.row.ShapeTable;
import io.sirix.spec.Verifies;
import net.jqwik.api.ForAll;
import net.jqwik.api.Property;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.List;
import java.util.Objects;
import java.util.Random;
import java.util.Set;
import java.util.TreeSet;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** FMT-278 for arbitrary columns: the form that the specification says, and every value byte for byte. */
@Verifies("FMT-278")
@Verifies("FMT-272")
final class PackedColumnPropertyTest {

  @Property(tries = 2_000)
  void everyColumnComesBackInTheFormOfTheSpecification(@ForAll final long seed) {
    requireSame(new Random(seed), new TreeSet<>());
  }

  /** The property is worth nothing if its pages do not have every form. */
  @Test
  void theArbitraryPagesHaveEveryForm() {
    final Set<String> forms = new TreeSet<>();
    for (int seed = 0; seed < 300; seed++) {
      requireSame(new Random(seed), forms);
    }
    assertTrue(forms.containsAll(Set.of("own", "dictionary", "numbers", "numbers in a dictionary", "letters",
        "letters in a dictionary", "own of decimals", "dictionary of decimals", "numbers of decimals",
        "numbers in a dictionary of decimals")), forms::toString);
  }

  private static void requireSame(final Random random, final Set<String> forms) {
    final long pageKey = random.nextInt(3) * 70_000L;
    final List<RowRecordFixture> records = PackedColumnFixture.random(random);
    final KeyValueLeafPage slotted = RowPageFixture.page(pageKey, 7, records);
    try {
      final ShapeAppender shapes = new ShapeAppender(ShapeTable.EMPTY);
      final byte[] image = RowPageRoundTrip.encode(RowPageFixture.CONFIG, slotted, shapes);
      new RowPageRoundTrip().requireSame(slotted, image, shapes.table());
      forms.addAll(RowPagePropertyTest.requireAsSpecified(image, shapes.table(), pageKey, records).sections);
      final KeyValueLeafPage page = RowPageReaderPropertyTest.open(image, shapes.table());
      try {
        requireValues(page, records, random);
        requireTextsInAnyOrder(page, records, random);
        RowPageReaderPropertyTest.requireSlots(slotted, page);
      } finally {
        page.close();
      }
    } finally {
      slotted.close();
    }
  }

  /**
   * One reader goes through a column row by row, along the rows, and to and fro. It must not say of one record what it
   * found for another.
   */
  private static void requireTextsInAnyOrder(final KeyValueLeafPage page, final List<RowRecordFixture> records,
      final Random random) {
    final RowPage rows = page.rows();
    assertNotNull(rows);
    final List<RowRecordFixture> byColumn = new ArrayList<>(records);
    byColumn.sort(Comparator.comparingInt((final RowRecordFixture fixture) -> fixture.name())
                            .thenComparingInt(RowRecordFixture::slot));
    final List<RowRecordFixture> shuffled = new ArrayList<>(records);
    Collections.shuffle(shuffled, random);
    final RowRecord reader = new RowRecord();
    final byte[] target = new byte[64];
    for (final List<RowRecordFixture> order : List.of(byColumn, records, shuffled)) {
      for (final RowRecordFixture fixture : order) {
        assertEquals(fixture.kind(), reader.moveTo(rows, fixture.slot()));
        assertEquals((page.getPageKey() << 10) + fixture.slot(), reader.nodeKey());
        final byte[] stored = fixture.value();
        if (stored != null && fixture.kind() == PackedColumnFixture.TEXT) {
          final byte[] text = RowRecordFixture.textOf(stored);
          assertEquals(fixture.name(), reader.nameKey());
          // Once on the first question for the place of the texts, and once after it.
          for (int i = 0; i < 2; i++) {
            assertArrayEquals(text, reader.text());
            assertTrue(reader.isText(text));
            final int length = reader.copyText(target);
            assertEquals(text.length <= target.length
                ? text.length
                : -1 - text.length, length);
            assertArrayEquals(text, length < 0
                ? text
                : Arrays.copyOf(target, length));
          }
        }
      }
    }
  }

  private static void requireValues(final KeyValueLeafPage page, final List<RowRecordFixture> records,
      final Random random) {
    final RowPage rows = page.rows();
    final RowRecord reader = new RowRecord();
    byte[] before = {};
    for (final RowRecordFixture fixture : records) {
      RowPageReaderPropertyTest.requireRecord(rows, reader, fixture, page.getPageKey() << 10);
      final byte[] stored = fixture.value();
      if (stored == null) {
        continue;
      }
      final long reference = reader.valueReference();
      if (fixture.kind() == PackedColumnFixture.NUMBER) {
        if (stored[0] == 5) {
          final BigDecimal expected = (BigDecimal) NodeKind.deserializeNumber(Bytes.wrapForRead(stored));
          assertEquals(expected, rows.numberValue(reference));
        }
        continue;
      }
      final byte[] text = RowRecordFixture.textOf(stored);
      // Texts that nearly are the one: another byte anywhere, one of the front or of the end missing, one more.
      for (int i = 0; i < 4 && text.length > 0; i++) {
        final byte[] other = text.clone();
        other[random.nextInt(text.length)] ^= (byte) (1 << random.nextInt(8));
        assertFalse(rows.isText(reference, other));
      }
      if (text.length > 0) {
        assertFalse(rows.isText(reference, Arrays.copyOf(text, text.length - 1)));
        assertFalse(rows.isText(reference, Arrays.copyOfRange(text, 1, text.length)));
      }
      assertEquals(Arrays.equals(before, text), rows.isText(reference, before));
      before = text;
    }
  }

  /** Who reads one field of all rows asks once what the shape says of it: of the same record in another row only the kind is read. */
  @Test
  void theSameFieldOfAnotherRowNeedsOnlyItsKindFromTheShape() {
    final String[] texts = {"1000", "2000", "3500", "7000", "7500"};
    final List<RowRecordFixture> records = PackedColumnFixture.rows(PackedColumnFixture.TEXT,
        PackedColumnFixture.texts(texts), PackedColumnFixture.texts("a", "bc", "", "d", "e"));
    final long pageKey = 3;
    final ShapeAppender shapes = new ShapeAppender(ShapeTable.EMPTY);
    final byte[] image = RowPageReaderConformanceTest.image(pageKey, records, shapes);
    final ShapeTable table = shapes.table();
    final KeyValueLeafPage page = RowPageReaderPropertyTest.open(image, table);
    try {
      final RowPage rows = Objects.requireNonNull(page.rows());
      final RowRecord reader = new RowRecord();
      final int second = 2 * 3 + 1; // a record and two fields: the first field of the third row
      assertEquals(PackedColumnFixture.TEXT, reader.moveTo(rows, second));
      final long[] entries = table.entries();
      final long[] kept = entries.clone();
      for (int i = 0; i < entries.length; i++) {
        if (i % ShapeEntry.LONGS != 0) {
          entries[i] = 0;
        }
      }
      try {
        for (final int row : new int[] {3, 4, 0, 1, 2}) {
          assertEquals(PackedColumnFixture.TEXT, reader.moveTo(rows, row * 3 + 1));
          assertEquals((pageKey << 10) + row * 3 + 1, reader.nodeKey());
          assertEquals(texts[row], new String(reader.text(), StandardCharsets.US_ASCII));
        }
      } finally {
        System.arraycopy(kept, 0, entries, 0, kept.length);
      }
    } finally {
      page.close();
    }
  }
}
