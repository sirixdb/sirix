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
import io.sirix.page.row.ShapeTable;
import io.sirix.spec.Verifies;
import net.jqwik.api.ForAll;
import net.jqwik.api.Property;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.util.Arrays;
import java.util.List;
import java.util.Random;
import java.util.Set;
import java.util.TreeSet;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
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
        RowPageReaderPropertyTest.requireSlots(slotted, page);
      } finally {
        page.close();
      }
    } finally {
      slotted.close();
    }
  }

  private static void requireValues(final KeyValueLeafPage page, final List<RowRecordFixture> records,
      final Random random) {
    final RowPage rows = page.rows();
    final RowRecord reader = new RowRecord();
    byte[] before = {};
    for (final RowRecordFixture record : records) {
      RowPageReaderPropertyTest.requireRecord(rows, reader, record, page.getPageKey() << 10);
      final byte[] stored = record.value();
      if (stored == null) {
        continue;
      }
      final long reference = reader.valueReference();
      if (record.kind() == PackedColumnFixture.NUMBER) {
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
}
