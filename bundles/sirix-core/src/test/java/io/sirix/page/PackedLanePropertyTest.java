/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page;

import io.sirix.node.Bytes;
import io.sirix.node.NodeKind;
import io.sirix.page.row.PackedLane;
import io.sirix.page.row.RowPage;
import io.sirix.page.row.RowRecord;
import io.sirix.page.row.RowRecordFixture;
import io.sirix.page.row.ShapeAppender;
import io.sirix.page.row.ShapeTable;
import io.sirix.spec.Verifies;
import net.jqwik.api.ForAll;
import net.jqwik.api.Property;
import org.junit.jupiter.api.Test;

import java.lang.foreign.ValueLayout;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.TreeMap;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** FMT-278: a scan of a packed column gives what each of its values says, and finds the rows with a text. */
@Verifies("FMT-278")
final class PackedLanePropertyTest {

  /** The row of a value is in the last bits of its reference. */
  private static final long ROW = 1023;
  private static final String[] OTHER_TEXTS = {"", "-", "0", "-0", "00", "007", "+5", "1", "-1", "9223372036854775807",
      "9223372036854775808", "-9223372036854775808", "-9223372036854775809", "18446744073709551616",
      "18446744073709551615", "99999999999999999999", "12a", "1.0", "abcdefgh", "ABCDEFGH"};

  @Property(tries = 1_000)
  void aLaneSaysWhatItsValuesSay(@ForAll final long seed) {
    requireSame(new Random(seed), new HashSet<>());
  }

  @Test
  void theArbitraryLanesHaveEveryForm() {
    final Set<String> forms = new HashSet<>();
    for (int seed = 0; seed < 300; seed++) {
      requireSame(new Random(seed), forms);
    }
    assertEquals(Set.of("letters", "letters by place", "numbers", "numbers by place", "decimals", "decimals by place"),
        forms);
  }

  private static void requireSame(final Random random, final Set<String> forms) {
    final List<RowRecordFixture> records = PackedColumnFixture.random(random);
    final KeyValueLeafPage slotted = RowPageFixture.page(0, 7, records);
    final ShapeAppender shapes = new ShapeAppender(ShapeTable.EMPTY);
    final KeyValueLeafPage page = RowPageReaderPropertyTest.open(
        RowPageRoundTrip.encode(RowPageFixture.CONFIG, slotted, shapes), shapes.table());
    final RowPage rows = page.rows();
    assertNotNull(rows);
    final RowRecord reader = new RowRecord();
    final Map<Long, List<byte[]>> columns = new TreeMap<>();
    for (final RowRecordFixture record : records) {
      final byte[] value = record.value();
      if (value != null && (record.kind() == PackedColumnFixture.TEXT || record.kind() == PackedColumnFixture.NUMBER)) {
        reader.moveTo(rows, record.slot());
        final long reference = reader.valueReference();
        final List<byte[]> column = columns.computeIfAbsent(reference & ~ROW, key -> new ArrayList<>());
        assertEquals(column.size(), reference & ROW);
        column.add(value);
      }
    }
    final PackedLane lane = new PackedLane();
    columns.forEach((reference, values) -> {
      if (lane.open(rows, reference)) {
        final String form = values.getFirst()[0] == 5 && lane.different() >= 0 && isDecimal(lane)
            ? requireDecimals(lane, values)
            : requireTexts(lane, values, random);
        forms.add(form + (lane.different() == 0
            ? ""
            : " by place"));
      } else {
        assertThrows(IllegalStateException.class, lane::different);
      }
    });
    page.close();
    slotted.close();
  }

  private static boolean isDecimal(final PackedLane lane) {
    try {
      lane.textOfRow(0);
      return false;
    } catch (final IllegalStateException e) {
      return true;
    }
  }

  private static String requireDecimals(final PackedLane lane, final List<byte[]> values) {
    final long[] numbers = new long[values.size()];
    final int[] scales = new int[values.size()];
    lane.decimals(values.size(), numbers, scales);
    for (int row = 0; row < numbers.length; row++) {
      final BigDecimal expected = (BigDecimal) NodeKind.deserializeNumber(Bytes.wrapForRead(values.get(row)));
      assertEquals(expected, BigDecimal.valueOf(numbers[row], scales[row]));
    }
    assertThrows(IllegalStateException.class, () -> lane.numbers(1, numbers));
    return "decimals";
  }

  private static byte[] bytes(final PackedLane lane, final long found) {
    return lane.memory().asSlice(found & 0xFFFF_FFFFL, found >>> 32).toArray(ValueLayout.JAVA_BYTE);
  }

  private static String requireTexts(final PackedLane lane, final List<byte[]> values, final Random random) {
    final List<byte[]> texts = values.stream().map(RowRecordFixture::textOf).toList();
    for (int row = 0; row < texts.size(); row++) {
      assertArrayEquals(texts.get(row), bytes(lane, lane.textOfRow(row)));
    }
    final Set<String> different = new HashSet<>();
    for (int place = 0; place < lane.different(); place++) {
      assertTrue(different.add(new String(bytes(lane, lane.textOfPlace(place)), StandardCharsets.ISO_8859_1)));
    }
    assertThrows(IndexOutOfBoundsException.class, () -> lane.textOfPlace(lane.different()));
    if (!lane.hasLetters()) {
      final long[] numbers = new long[texts.size()];
      lane.numbers(numbers.length, numbers);
      for (int row = 0; row < numbers.length; row++) {
        assertEquals(new String(texts.get(row), StandardCharsets.US_ASCII), Long.toString(numbers[row]));
      }
    }
    for (final String other : OTHER_TEXTS) {
      requireSelection(lane, texts, other.getBytes(StandardCharsets.US_ASCII));
    }
    for (int i = 0; i < 8; i++) {
      final byte[] text = texts.get(random.nextInt(texts.size()));
      requireSelection(lane, texts, text);
      final byte[] nearly = text.clone();
      nearly[random.nextInt(text.length)] ^= (byte) (1 << random.nextInt(4));
      requireSelection(lane, texts, nearly);
      requireSelection(lane, texts, Arrays.copyOf(text, text.length - 1));
      requireSelection(lane, texts, Arrays.copyOf(text, text.length + 1));
    }
    return lane.hasLetters()
        ? "letters"
        : "numbers";
  }

  private static void requireSelection(final PackedLane lane, final List<byte[]> texts, final byte[] text) {
    final long[] expected = new long[17];
    // What stood in the target before does not count, and what is behind the rows is left alone.
    final long[] selected = new long[17];
    Arrays.fill(selected, -1);
    Arrays.fill(expected, texts.size() + 63 >>> 6, expected.length, -1);
    boolean any = false;
    for (int row = 0; row < texts.size(); row++) {
      if (Arrays.equals(text, texts.get(row))) {
        expected[row >>> 6] |= 1L << row;
        any = true;
      }
    }
    lane.selectText(texts.size(), text, selected);
    assertArrayEquals(expected, selected, () -> new String(text, StandardCharsets.ISO_8859_1));
    if (any) {
      assertFalse(lane.find(text) == PackedLane.NO_ROW);
    }
  }
}
