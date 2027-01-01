/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page;

import io.sirix.exception.SirixIOException;
import io.sirix.page.PackedColumnConformanceTest.Pinned;
import io.sirix.page.row.RowPage;
import io.sirix.page.row.RowPageDecoder;
import io.sirix.page.row.RowRecord;
import io.sirix.page.row.RowRecordFixture;
import io.sirix.page.row.ShapeAppender;
import io.sirix.page.row.ShapeTable;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.List;
import java.util.function.Supplier;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** FMT-278 and FMT-268: a packed column with an impossible field is refused before a value is returned. */
@Verifies("FMT-278")
@Verifies("FMT-268")
final class PackedColumnDamageConformanceTest {

  /** The bytes in front of the body: page kind, version, flags, page key and revision, one byte each. */
  private static final int ENVELOPE = 5;

  static List<Pinned> pages() {
    return PackedColumnConformanceTest.pages();
  }

  private static Pinned page(final String name) {
    return pages().stream().filter(page -> page.name().equals(name)).findFirst().orElseThrow();
  }

  private static byte[] change(final byte[] image, final String from, final String to) {
    final String all = HexFormat.of().formatHex(image);
    final String old = from.replace(" ", "");
    final int at = all.lastIndexOf(old);
    assertTrue(at >= 0 && at % 2 == 0, () -> old + " in " + all);
    return HexFormat.of().parseHex(all.substring(0, at) + to.replace(" ", "") + all.substring(at + old.length()));
  }

  private static String message(final Runnable reading) {
    final String message = String.valueOf(assertThrows(SirixIOException.class, reading::run).getMessage());
    assertTrue(message.startsWith("Damaged row page 0: "), message);
    return message;
  }

  @ParameterizedTest
  @CsvSource(delimiter = '|', textBlock = """
      numbers            | 020364       | 420364       | a text column has an unknown form
      numbers            | 020364       | 060364       | a text column has an unknown form
      numbers            | 020364       | 028364       | a text column has an unknown form
      numbers            | 020364       | 030364       | symbol table
      numbers            | 020364       | 023964       | a packed column has an impossible width
      numbers            | 020364       | 023f64       | a packed column has an impossible width
      numbers            | 020364       | 024164       | a packed column has an impossible width
      numbers            | 020364       | 0a036400000000 | a packed column has an impossible divisor
      numbers            | f800         | f802         | a bit behind the last value of its value words is set
      divisor            | e8030000     | 00000000     | a packed column has an impossible divisor
      divisor            | e8030000     | 01000000     | a packed column has an impossible divisor
      divisor            | e8030000     | 00000004     | a packed column has an impossible divisor
      divisor            | 1a03         | 9a03         | a text column has an unknown form
      number dictionary  | 82280200     | 82280100     | a dictionary of a packed column has an impossible size
      number dictionary  | 82280200     | 82280000     | a dictionary of a packed column has an impossible size
      number dictionary  | 82280200     | 82280800     | a dictionary of a packed column has an impossible size
      number dictionary  | 82280200     | 82390200     | a packed column has an impossible width
      number dictionary  | 0000000000   | 00000000     | it ends in its dictionaries
      letters            | 4002         | 4802         | a text column has an unknown form
      letters            | 4002         | 5002         | a text column has an unknown form
      letters            | 4002         | 4400         | a text column has an unknown form
      letters            | 4002         | 4000         | a packed column has an impossible width
      letters            | 4002         | 4007         | a packed column has an impossible width
      letters            | 0d0201083000 | 070201083000 | packed texts have an impossible length
      letters            | 0d0201083000 | 810201083000 | packed texts have an impossible length
      letters            | 0d0201083000 | 0a0201083000 | packed texts have an impossible length
      letters            | 0d0201083000 | 0d0501083000 | packed texts have an impossible length
      letters            | 0d0201083000 | 0dff01083000 | packed texts have an impossible length
      letters            | 0d0201083000 | 0d0200083000 | packed texts have an impossible part in common
      letters            | 0d0201083000 | 0d0204083000 | packed texts have an impossible part in common
      letters            | 0d0201083000 | 0d0201073000 | packed texts have an impossible part in common
      letters            | 0d0201083000 | 0d0201013000 | packed texts have an impossible part in common
      letters            | 0d0201083000 | 0d0201003000 | packed texts have an impossible part in common
      letters            | 0d0201083000 | 0d0201087d00 | packed texts have letters that are none
      letters            | 0d0201083000 | 0d020108ff00 | packed texts have letters that are none
      letters            | 0d0201083000 | 0d0201083005 | packed texts have letters in too many runs
      letters            | e413e9       | e413         | it ends in its letters
      letters and a rest | e41301       | e41305       | a bit behind the last value of its letters is set
      letters and a rest | e41301       | e41381       | a bit behind the last value of its letters is set
      steps              | 020703270404 | 000703270404 | the runs of the letters of packed texts do not ascend
      steps              | 020703270404 | 020702270404 | the runs of the letters of packed texts do not ascend
      steps              | 020703270404 | 020701270404 | the runs of the letters of packed texts do not ascend
      steps              | 020703270404 | 020003270404 | the runs of the letters of packed texts do not ascend
      steps              | 020703270404 | 020703000404 | the runs of the letters of packed texts do not ascend
      steps              | 020703270404 | 020703270804 | packed texts have letters that are none
      steps              | 020703270404 | 02070327041b | packed texts have letters that are none
      steps              | 020703270404 | 0207032704ff | packed texts have letters that are none
      letter dictionary  | c0020200     | c0020100     | a dictionary of a packed column has an impossible size
      letter dictionary  | c0020200     | c0020a00     | a dictionary of a packed column has an impossible size
      letter dictionary  | c0020200     | c202         | a text column has an unknown form
      decimals           | 020b020207   | 020b400207   | a column of decimal numbers has an impossible scale
      decimals           | 020b020207   | 020bff0207   | a column of decimal numbers has an impossible scale
      decimals           | 020b020207   | 020b020307   | a column of decimal numbers has an impossible scale
      decimals           | 020b020207   | 0201020207   | a column of decimal numbers has an impossible scale
      decimals           | 020b020207   | 0a0b020207   | a text column has an unknown form
      decimals           | 020b020207   | 400b020207   | a text column has an unknown form
      decimal dictionary | 0201f1       | 4001f1       | a column of decimal numbers has an impossible scale
      decimal dictionary | 0201f1       | 0203f1       | a column of decimal numbers has an impossible scale
      decimal dictionary | 5a6202       | 5a6206       | a bit behind the last value of its dictionaries is set
      decimal dictionary | 5a6202       | 5a6282       | a bit behind the last value of its dictionaries is set
      """)
  void openingAPageRefusesAFieldOutOfItsRange(final String name, final String from, final String to,
      final String reason) {
    final ShapeAppender shapes = new ShapeAppender(ShapeTable.EMPTY);
    final byte[] damaged = change(PackedColumnConformanceTest.image(page(name).records(), shapes), from, to);
    final byte[] body = Arrays.copyOfRange(damaged, ENVELOPE, damaged.length);
    final String message = message(() -> RowPageDecoder.current().decode(body, body.length, 0, shapes.table()));
    assertTrue(message.contains(reason), message);
    // The reader of a held page says the same, and before it has given a value.
    final KeyValueLeafPage page = RowPageReaderPropertyTest.read(damaged);
    try {
      assertEquals(message, message(() -> page.openRows(shapes.table())));
    } finally {
      page.close();
    }
  }

  /** Three different values take two bits, and the fourth place has none. */
  @ParameterizedTest
  @ValueSource(strings = {"1000000000000 -5 77", "0123012301230123 3210321032103210 2222222233333333"})
  void aPlaceBehindTheDictionaryIsRefused(final String texts) {
    final String[] different = texts.split(" ", -1);
    final String[] values = new String[8];
    for (int i = 0; i < values.length; i++) {
      values[i] = different[i % different.length];
    }
    final List<RowRecordFixture> records =
        PackedColumnFixture.rows(PackedColumnFixture.TEXT, PackedColumnFixture.texts(values));
    final ShapeAppender shapes = new ShapeAppender(ShapeTable.EMPTY);
    // The places 0, 1, 2 and 0, then 1, 2, 0 and 1.
    final byte[] damaged = change(PackedColumnConformanceTest.image(records, shapes), "2449", "2749");
    final String message = message(() -> readAll(damaged, shapes.table(), records));
    assertTrue(message.contains("a value names text 3 of 3"), message);
    final byte[] body = Arrays.copyOfRange(damaged, ENVELOPE, damaged.length);
    assertEquals(message, message(() -> {
      final RowPageDecoder decoder = RowPageDecoder.current();
      decoder.decode(body, body.length, 0, shapes.table());
      decoder.writeRecord(1, new byte[decoder.maxBytes(1)]);
    }));
  }

  /** A scale of 3 bits can take more away than the largest scale has. */
  @Test
  void aScaleBelowZeroIsRefused() {
    final List<RowRecordFixture> records =
        PackedColumnFixture.rows(PackedColumnFixture.NUMBER, PackedColumnFixture.decimals("1", "0.00001", "0.1"));
    final ShapeAppender shapes = new ShapeAppender(ShapeTable.EMPTY);
    // Largest scale 5 and only scales, three bits each: 5, 0 and 4 are taken away.
    final byte[] damaged = change(PackedColumnConformanceTest.image(records, shapes), "0501", "0601");
    final String message = message(() -> readAll(damaged, shapes.table(), records));
    assertTrue(message.contains("a decimal number has scale -1"), message);
  }

  @Test
  void aNumberThatTheDivisorTakesOutOfItsRangeIsRefused() {
    final List<RowRecordFixture> records = PackedColumnFixture.rows(PackedColumnFixture.TEXT,
        PackedColumnFixture.texts("0", "9223372036854774000",
            "9223372036854771000", "6000", "9000", "9223372036854768000"));
    final ShapeAppender shapes = new ShapeAppender(ShapeTable.EMPTY);
    // Codes of 52 bits, base 0 and divisor 3000. The products have 78 bits; what is left of them in 64 bits can have
    // either sign, and is refused with both.
    final byte[] image = PackedColumnConformanceTest.image(records, shapes);
    for (int divisor = (1 << 26) - 1; divisor > 1 << 25; divisor -= 1_000_003) {
      final byte[] damaged =
          change(image, "0a34 00 b80b0000", "0a34 00 %08x".formatted(Integer.reverseBytes(divisor)));
      final String message = message(() -> readAll(damaged, shapes.table(), records));
      assertTrue(message.contains("a number is larger than a number can be"), message);
      assertEquals(message, message(() -> RowPageCheck.check(damaged, shapes.table())));
    }
  }

  /** The smallest number is 6 below the largest that there is, and the last code, 4, becomes 7. */
  @ParameterizedTest
  @ValueSource(ints = {PackedColumnFixture.TEXT, PackedColumnFixture.NUMBER})
  void aCodeThatLeavesTheRangeOfANumberIsRefused(final int kind) {
    final List<RowRecordFixture> records = PackedColumnFixture.rows(kind, kind == PackedColumnFixture.TEXT
        ? PackedColumnFixture.texts("9223372036854775801", "9223372036854775803", "9223372036854775805")
        : PackedColumnFixture.decimals("922337203685477580.1", "922337203685477580.3", "922337203685477580.5"));
    final ShapeAppender shapes = new ShapeAppender(ShapeTable.EMPTY);
    final byte[] image = PackedColumnConformanceTest.image(records, shapes);
    RowPageCheck.check(change(image, "1001", "9001"), shapes.table()); // 6 is the largest number itself
    final byte[] damaged = change(image, "1001", "d001");
    final String message = message(() -> readAll(damaged, shapes.table(), records));
    assertTrue(message.contains("a number is larger than a number can be"), message);
    assertEquals(message, message(() -> RowPageCheck.check(damaged, shapes.table())));
  }

  /** Every byte of a body with every value: an undamaged page or a named error, never another exception. */
  @ParameterizedTest
  @MethodSource("pages")
  void everyValueOfEveryByteIsAPageOrANamedError(final Pinned page) {
    final ShapeAppender shapes = new ShapeAppender(ShapeTable.EMPTY);
    final byte[] image = PackedColumnConformanceTest.image(page.records(), shapes);
    int refused = 0;
    for (int at = ENVELOPE; at < image.length; at++) {
      for (int value = 0; value < 256; value++) {
        final byte[] changed = image.clone();
        changed[at] = (byte) value;
        String reading = "";
        try {
          readAll(changed, shapes.table(), page.records());
        } catch (final SirixIOException e) {
          reading = String.valueOf(e.getMessage());
          assertTrue(reading.startsWith("Damaged row page 0: "), reading);
          refused++;
        }
        if (!reading.isEmpty()) {
          // What a reader refuses the check of a page refuses too.
          message(() -> RowPageCheck.check(changed, shapes.table()));
        } else {
          try {
            RowPageCheck.check(changed, shapes.table());
          } catch (final SirixIOException e) {
            assertTrue(String.valueOf(e.getMessage()).startsWith("Damaged row page 0: "), e::getMessage);
          }
        }
      }
    }
    assertTrue(refused > 1_000, "refused " + refused);
  }

  /**
   * Opening a page does not read its values. So each way to read a time checks the number itself, and says the same as the
   * others, whatever byte of the body is another one.
   */
  @ParameterizedTest
  @ValueSource(strings = {"2024-02-29", "2024-02-29T10:11:12", "2024-02-29 10:11:12", "2024-02-29T10:11:12Z",
      "2024-02-29T10:11:12.345Z"})
  void everyWayToReadATimeRefusesTheSameNumbers(final String form) {
    final String[] times = {form.replace("2024-02-29", "0001-01-01"), form, form.replace("2024-02-29", "9999-12-31")};
    final List<RowRecordFixture> records =
        PackedColumnFixture.rows(PackedColumnFixture.TEXT, PackedColumnFixture.texts(times));
    final ShapeAppender shapes = new ShapeAppender(ShapeTable.EMPTY);
    final byte[] image = PackedColumnConformanceTest.image(records, shapes);
    final ShapeTable table = shapes.table();
    int impossible = 0;
    for (int at = ENVELOPE; at < image.length; at++) {
      for (int value = 0; value < 256; value++) {
        final byte[] changed = image.clone();
        changed[at] = (byte) value;
        final KeyValueLeafPage page = RowPageReaderPropertyTest.read(changed);
        try {
          page.openRows(table);
          impossible += impossibleTimes(page.rows(), records, form.length());
        } catch (final SirixIOException e) {
          assertTrue(String.valueOf(e.getMessage()).startsWith("Damaged row page 0: "), e::getMessage);
        } finally {
          page.close();
        }
      }
    }
    assertTrue(impossible > 100, "impossible numbers: " + impossible);
  }

  /** The times of a page that are refused, after every way to read them gave the same answer. */
  private static int impossibleTimes(final RowPage rows, final List<RowRecordFixture> records, final int length) {
    final RowRecord reader = new RowRecord();
    int impossible = 0;
    for (final RowRecordFixture fixture : records) {
      if (fixture.value() == null || !rows.covers(fixture.slot())
          || reader.moveTo(rows, fixture.slot()) != fixture.kind()) {
        continue;
      }
      final long reference = reader.valueReference();
      final byte[] target = new byte[length];
      final String answer = answer(() -> new String(rows.text(reference), StandardCharsets.UTF_8));
      assertEquals(answer, answer(reader::textAsString));
      assertEquals(answer, answer(() -> new String(target, 0, rows.copyText(reference, target), StandardCharsets.UTF_8)));
      if (answer.startsWith("Damaged")) {
        assertEquals(answer, answer(() -> String.valueOf(rows.isText(reference, target))));
        assertArrayEquals(new byte[length], target, "a part of a time was written");
        if (answer.contains("is not one of class")) {
          impossible++;
        }
      } else {
        assertTrue(rows.isText(reference, target), answer);
        assertEquals(-1 - length, rows.copyText(reference, new byte[length - 1]));
      }
    }
    return impossible;
  }

  private static String answer(final Supplier<String> way) {
    try {
      return String.valueOf(way.get());
    } catch (final SirixIOException e) {
      return String.valueOf(e.getMessage());
    }
  }

  /** Open a page and read every value of its rows in every way. */
  private static void readAll(final byte[] image, final ShapeTable table, final List<RowRecordFixture> records) {
    final KeyValueLeafPage page = RowPageReaderPropertyTest.read(image);
    try {
      page.openRows(table);
      final RowPage rows = page.rows();
      final RowRecord reader = new RowRecord();
      final byte[] target = new byte[256];
      for (final RowRecordFixture fixture : records) {
        if (fixture.value() == null || !rows.covers(fixture.slot())
            || reader.moveTo(rows, fixture.slot()) != fixture.kind()) {
          continue;
        }
        final long reference = reader.valueReference();
        if (fixture.kind() == PackedColumnFixture.NUMBER) {
          rows.numberValue(reference);
        } else {
          final byte[] text = rows.text(reference);
          assertEquals(text.length, rows.copyText(reference, target));
          assertArrayEquals(text, Arrays.copyOf(target, text.length));
          assertTrue(rows.isText(reference, text));
          assertEquals(new String(text, StandardCharsets.UTF_8), reader.textAsString());
        }
      }
    } finally {
      page.close();
    }
  }
}
