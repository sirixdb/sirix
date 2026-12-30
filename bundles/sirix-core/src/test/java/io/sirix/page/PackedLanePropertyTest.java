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
import org.junit.jupiter.api.function.Executable;

import java.lang.foreign.ValueLayout;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.TreeMap;
import java.util.function.BiConsumer;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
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
    for (final RowRecordFixture fixture : records) {
      final byte[] value = fixture.value();
      if (value != null && (fixture.kind() == PackedColumnFixture.TEXT
          || fixture.kind() == PackedColumnFixture.NUMBER)) {
        reader.moveTo(rows, fixture.slot());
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
    } catch (final IllegalStateException _) {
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
    final int found = lane.find(text);
    if (any) {
      assertNotEquals(PackedLane.NO_ROW, found);
    }
    if (lane.different() != 0) {
      // The dictionary of a column can have texts of other shapes too.
      assertNotEquals(PackedLane.BY_TEXT, found);
      if (found == PackedLane.BY_CODE) {
        assertArrayEquals(text, bytes(lane, lane.textOfPlace((int) lane.code())));
      }
    } else if (found == PackedLane.BY_CODE) {
      requireCode(lane, texts, text);
    }
  }

  /** Codes are as far from each other as the numbers, or that many times less as all numbers can be divided by. */
  private static void requireCode(final PackedLane lane, final List<byte[]> texts, final byte[] text) {
    final BigInteger number = number(text);
    final BigInteger code = codeOf(lane, text);
    BigInteger divisor = null;
    for (final byte[] row : texts) {
      final BigInteger distance = number(row).subtract(number);
      final BigInteger codes = codeOf(lane, row).subtract(code);
      assertEquals(distance.signum(), codes.signum());
      if (distance.signum() != 0) {
        final BigInteger[] times = distance.divideAndRemainder(codes);
        assertEquals(BigInteger.ZERO, times[1]);
        assertEquals(divisor == null
            ? times[0]
            : divisor, times[0]);
        divisor = times[0];
      }
    }
  }

  private static BigInteger number(final byte[] text) {
    return new BigInteger(new String(text, StandardCharsets.US_ASCII));
  }

  private static BigInteger codeOf(final PackedLane lane, final byte[] text) {
    assertEquals(PackedLane.BY_CODE, lane.find(text));
    return new BigInteger(Long.toUnsignedString(lane.code()));
  }

  private static void withPage(final List<RowRecordFixture> records, final BiConsumer<RowPage, RowRecord> body) {
    final ShapeAppender shapes = new ShapeAppender(ShapeTable.EMPTY);
    final KeyValueLeafPage page =
        RowPageReaderPropertyTest.open(RowPageReaderConformanceTest.image(0, records, shapes), shapes.table());
    try {
      body.accept(page.rows(), new RowRecord());
    } finally {
      page.close();
    }
  }

  private static long reference(final RowPage rows, final RowRecord reader, final int slot) {
    reader.moveTo(rows, slot);
    return reader.valueReference();
  }

  /** 19 digits can be more than the largest number, and are not the smallest one then. */
  @Test
  void aTextAboveTheRangeOfANumberIsInNoRow() {
    final List<byte[]> texts = Stream.of("-9223372036854775808", "0", "9223372036854775807", "17")
                                     .map(text -> text.getBytes(StandardCharsets.US_ASCII))
                                     .toList();
    withPage(PackedColumnFixture.rows(PackedColumnFixture.TEXT, new ArrayList<>(texts)), (rows, reader) -> {
      final PackedLane lane = new PackedLane();
      assertTrue(lane.open(rows, reference(rows, reader, 1)));
      for (final String other : OTHER_TEXTS) {
        requireSelection(lane, texts, other.getBytes(StandardCharsets.US_ASCII));
      }
      texts.forEach(text -> requireSelection(lane, texts, text));
    });
  }

  /** The dictionary of the next column begins where the one before it ends. */
  @Test
  void aTextOfTheNextColumnIsInNoRowOfThisOne() {
    final List<List<byte[]>> columns = List.of(new ArrayList<>(), new ArrayList<>());
    final String[] different = {"hqzkvowjxmbtnrgypflcaesd", "wmdexhajtyknsvzbcgqoriup", "ybnfoqtluspwjrekmzahvxci",
        "rkgsjzbwpvxoymeqitnhfdla", "eatpcrlguhdmxwfznbyisovk", "xvljhimyfsacgpqedkrztuwn"};
    for (int row = 0; row < 120; row++) {
      columns.get(0).add(different[row % 3].getBytes(StandardCharsets.US_ASCII));
      columns.get(1).add(different[3 + row % 3].getBytes(StandardCharsets.US_ASCII));
    }
    final int[] kinds = {PackedColumnFixture.TEXT, PackedColumnFixture.TEXT};
    withPage(PackedColumnFixture.rows(kinds, new ArrayList<>(columns)), (rows, reader) -> {
      final PackedLane lane = new PackedLane();
      for (int column = 0; column < 2; column++) {
        assertTrue(lane.open(rows, reference(rows, reader, 1 + column)));
        assertEquals(3, lane.different());
        for (final byte[] text : columns.get(1 - column).subList(0, 3)) {
          requireSelection(lane, columns.get(column), text);
        }
      }
    });
  }

  private static void requireRefused(final String message, final Executable question) {
    assertEquals(message, assertThrows(IllegalStateException.class, question).getMessage());
  }

  /** A lane that is not at a packed column has no answer, also if it was at one before. */
  @Test
  void aColumnThatIsNotPackedAnswersNothing() {
    final List<RowRecordFixture> packed =
        PackedColumnFixture.rows(PackedColumnFixture.TEXT, PackedColumnFixture.texts("1000", "2000", "3500", "7000"));
    final List<RowRecordFixture> texts =
        PackedColumnFixture.rows(PackedColumnFixture.TEXT, PackedColumnFixture.texts("a", "bcd", "", "ef gh"));
    final List<RowRecordFixture> numbers = PackedColumnFixture.rows(PackedColumnFixture.NUMBER,
        List.of(PackedColumnFixture.stored(5), PackedColumnFixture.stored(17), PackedColumnFixture.stored(1_000)));
    final byte[] text = "1000".getBytes(StandardCharsets.US_ASCII);
    final PackedLane lane = new PackedLane();
    requireNoAnswer(lane, text);
    for (final List<RowRecordFixture> other : List.of(texts, numbers)) {
      withPage(packed, (rows, reader) -> assertTrue(lane.open(rows, reference(rows, reader, 1))));
      withPage(other, (rows, reader) -> {
        assertFalse(lane.open(rows, reference(rows, reader, 1)));
        requireNoAnswer(lane, text);
      });
    }
  }

  private static void requireNoAnswer(final PackedLane lane, final byte[] text) {
    final String message = "No packed column is open";
    final long[] target = {5};
    requireRefused(message, lane::hasLetters);
    requireRefused(message, lane::different);
    requireRefused(message, lane::memory);
    requireRefused(message, () -> lane.textOfRow(0));
    requireRefused(message, () -> lane.textOfPlace(0));
    requireRefused(message, () -> lane.find(text));
    requireRefused(message, () -> lane.selectText(1, text, target));
    requireRefused(message, () -> lane.numbers(1, target));
    requireRefused(message, () -> lane.decimals(1, target, new int[1]));
    assertArrayEquals(new long[] {5}, target);
  }

  /** Decimal numbers are no texts, and texts are no decimal numbers. */
  @Test
  void aColumnRefusesTheQuestionsOfTheOtherKind() {
    final PackedLane lane = new PackedLane();
    final long[] target = {5};
    withPage(PackedColumnFixture.rows(PackedColumnFixture.NUMBER, PackedColumnFixture.decimals("1.25", "7.5", "1.25",
        "7.5", "1.25", "7.5", "1.25", "7.5", "1.25", "7.5", "1.25", "7.5")), (rows, reader) -> {
          assertTrue(lane.open(rows, reference(rows, reader, 1)));
          final String message = "The column has numbers and no texts";
          final byte[] text = "1.25".getBytes(StandardCharsets.US_ASCII);
          requireRefused(message, () -> lane.textOfRow(0));
          requireRefused(message, () -> lane.textOfPlace(0));
          requireRefused(message, () -> lane.find(text));
          requireRefused(message, () -> lane.selectText(1, text, target));
          requireRefused("The column has no such numbers", () -> lane.numbers(1, target));
        });
    withPage(PackedColumnFixture.rows(PackedColumnFixture.TEXT, PackedColumnFixture.texts("1000", "2000", "3500")),
        (rows, reader) -> {
          assertTrue(lane.open(rows, reference(rows, reader, 1)));
          requireRefused("The column has no such numbers", () -> lane.decimals(1, target, new int[1]));
        });
    assertArrayEquals(new long[] {5}, target);
  }
}
