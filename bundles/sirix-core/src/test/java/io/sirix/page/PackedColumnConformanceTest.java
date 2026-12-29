/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page;

import io.sirix.page.row.RowRecord;
import io.sirix.page.row.RowRecordFixture;
import io.sirix.page.row.ShapeAppender;
import io.sirix.page.row.ShapeTable;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.jspecify.annotations.Nullable;

import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.Objects;
import java.util.Random;
import java.util.Set;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** FMT-278: the bytes of each form, worked out by hand from the tables, and the limits of each. */
@Verifies("FMT-278")
final class PackedColumnConformanceTest {

  private static final Set<String> FORMS = Set.of("own", "dictionary", "numbers", "numbers in a dictionary", "letters",
      "letters in a dictionary", "own of decimals", "dictionary of decimals", "numbers of decimals",
      "numbers in a dictionary of decimals");

  /** A page of rows with one field; its descriptor, and what stands behind the links. */
  record Pinned(String name, List<RowRecordFixture> records, String descriptor, String end) {}

  static List<Pinned> pages() {
    return List.of(
        // Base 100; 0, 7 and 3 in three bits each.
        text("numbers", "0203 64", "f800", "100", "107", "103"),
        // Base 5000 in two bytes, divisor 1000; 0 to 7 in three bits each.
        text("divisor", "1a03 8813 e8030000", "88c6fa", "5000", "6000", "7000", "8000", "9000", "10000", "11000",
            "12000"),
        // Places in one bit; base -5; 10^12 + 5 and 0 in 40 bits each.
        text("number dictionary", "8228 0200", "b2 fb 0510a5d4e8 0000000000", "1000000000000", "-5", "1000000000000",
            "1000000000000", "-5", "-5", "1000000000000", "-5"),
        text("64 bits", "3240 0000000000000080", "0000000000000000 ffffffffffffffff", "-9223372036854775808",
            "9223372036854775807"),
        // Length 13, 2 in front, 1 between, 8 in the middle, first letter 0, no step; three letters of 2 bits each.
        text("letters", "4002", "0d 02 01 08 30 00 6162 2d2d2d2d2d2d2d2d e413e9", "ab0--------12", "ab3--------30",
            "ab1--------01", "ab2--------23"),
        // The same with three texts: 18 bits, and six without a value.
        text("letters and a rest", "4002", "0d 02 01 08 30 00 6162 2d2d2d2d2d2d2d2d e41301", "ab0--------12", "ab3--------30",
            "ab1--------01"),
        // The letters 0, 1, 9, a and f, and to fill three bits g, h and i: from code 2 on 7 more, from 3 on 39, from 4 on 4.
        text("steps", "4003", "08 00 00 00 30 03 0207 0327 0404 884644d48209013585", "019af019", "f9a10a90", "10f9a91f"),
        text("letter dictionary", "c002 0200", "1603 10 00 00 00 30 00 e4e4e4e4 1b1b1b1b", "0123012301230123",
            "3210321032103210", "3210321032103210", "0123012301230123", "3210321032103210", "0123012301230123",
            "0123012301230123", "0123012301230123", "3210321032103210", "3210321032103210"),
        // Largest scale 2, two bits of scale, base 7; 118 with 1, 318 with 0, 0 with 2.
        decimal("decimals", "020b 02 02 07", "d9c1a70000", "12.5", "3.25", "7"),
        // Largest scale 2, one bit of scale, base -15; 0 with 1, 10000040 with 0.
        decimal("decimal dictionary", "8219 0200", "b2 02 01 f1 010000a05a6202", "-1.5", "100000.25", "-1.5", "-1.5",
            "100000.25", "100000.25", "-1.5", "100000.25"));
  }

  private static Pinned text(final String name, final String descriptor, final String end, final String... texts) {
    return new Pinned(name, PackedColumnFixture.rows(PackedColumnFixture.TEXT, PackedColumnFixture.texts(texts)),
        descriptor, end);
  }

  private static Pinned decimal(final String name, final String descriptor, final String end, final String... numbers) {
    return new Pinned(name, PackedColumnFixture.rows(PackedColumnFixture.NUMBER, PackedColumnFixture.decimals(numbers)),
        descriptor, end);
  }

  static byte[] image(final List<RowRecordFixture> records, final ShapeAppender shapes) {
    return RowPageReaderConformanceTest.image(0, records, shapes);
  }

  @ParameterizedTest
  @MethodSource("pages")
  void theBytesAreThoseOfTheTables(final Pinned page) {
    final String image = HexFormat.of().formatHex(image(page.records, new ShapeAppender(ShapeTable.EMPTY)));
    final String end = page.end.replace(" ", "");
    assertEquals(end, image.substring(image.length() - end.length()));
    final String descriptor = page.descriptor.replace(" ", "");
    assertTrue(image.substring(0, image.length() - end.length()).contains(descriptor), image);
    form(page.records);
  }

  /** The form of the only value column, after the page as stored and as held has been compared with the model. */
  private static String form(final List<RowRecordFixture> records) {
    final ShapeAppender shapes = new ShapeAppender(ShapeTable.EMPTY);
    final byte[] image = image(records, shapes);
    final Set<String> sections = RowPagePropertyTest.requireAsSpecified(image, shapes.table(), 0, records).sections;
    final KeyValueLeafPage page = RowPageReaderPropertyTest.open(image, shapes.table());
    try {
      final RowRecord reader = new RowRecord();
      for (final RowRecordFixture record : records) {
        RowPageReaderPropertyTest.requireRecord(Objects.requireNonNull(page.rows()), reader, record, 0);
      }
    } finally {
      page.close();
    }
    return sections.stream().filter(FORMS::contains).findFirst().orElseThrow();
  }

  private static List<byte @Nullable []> column(final int values, final Text text) {
    final List<byte @Nullable []> column = new ArrayList<>();
    for (int i = 0; i < values; i++) {
      column.addAll(PackedColumnFixture.texts(text.of(i)));
    }
    return column;
  }

  private interface Text {
    String of(int i);
  }

  /** 64 different texts of a length, of two letters that go through every place. */
  private static Arguments ofLength(final int length, final String form) {
    return Arguments.of("texts of " + length + " bytes", column(64, i -> {
      final StringBuilder text = new StringBuilder();
      for (int at = 0; at < length; at++) {
        text.append((char) ('x' + (Integer.bitCount(i * 31 & at * 7 + 1) & 1)));
      }
      return text.toString();
    }), form);
  }

  /** 64 different texts of 16 letters, which are these. */
  private static Arguments ofLetters(final String name, final String letters, final String form) {
    final Random random = new Random(3);
    return Arguments.of(name, column(64, _ -> {
      final StringBuilder text = new StringBuilder();
      for (int at = 0; at < 16; at++) {
        text.append(letters.charAt(random.nextInt(letters.length())));
      }
      return text.toString();
    }), form);
  }

  private static String letters(final int from, final int count) {
    final StringBuilder letters = new StringBuilder();
    for (int letter = from; letter < from + count; letter++) {
      letters.append((char) letter);
    }
    return letters.toString();
  }

  static Stream<Arguments> limits() {
    return Stream.of(ofLength(7, "own"), ofLength(8, "letters"), ofLength(128, "letters"), ofLength(129, "own"),
        ofLetters("64 letters", letters(40, 64), "letters"), ofLetters("65 letters", letters(40, 65), "own"),
        ofLetters("the largest letter", letters(64, 64), "letters"), ofLetters("the smallest", letters(0, 64), "letters"),
        // Sixteen codes, and gaps that are too large to be filled.
        ofLetters("4 steps", letters(20, 4) + letters(40, 4) + letters(60, 4) + letters(80, 2) + letters(100, 2), "letters"),
        ofLetters("5 steps", letters(20, 4) + letters(40, 4) + letters(60, 3) + letters(80, 2) + letters(100, 2) + "~",
            "own"),
        Arguments.of("one text only", column(64, _ -> "abcdefgh"), "dictionary"),
        Arguments.of("a text of its own length", column(64, i -> i == 63
            ? "abc"
            : "abcdef" + letters(97 + i % 8, 2) + letters(97 + i / 8, 2)), "own"),
        Arguments.of("an empty text among numbers", column(20, i -> i == 7
            ? ""
            : Integer.toString(1_000 + i)), "own"),
        Arguments.of("a zero in front", column(20, i -> i == 7
            ? "01007"
            : Integer.toString(1_000 + i)), "own"),
        Arguments.of("numbers of one length are not letters", column(40, i -> i % 2 == 0
            ? "1000000000000000000"
            : "1111111111111111111"), "numbers in a dictionary"),
        // The largest number has the largest code that the divisor leaves in the range of a number.
        Arguments.of("the largest number of a divisor", column(8, i -> i == 0
            ? "0"
            : Long.toString((1L << 53) - i << 10)), "numbers"),
        Arguments.of("one number", column(1, _ -> "123456"), "numbers"),
        Arguments.of("one number again and again", column(300, _ -> "123456"), "numbers"));
  }

  @ParameterizedTest(name = "{0}")
  @MethodSource("limits")
  void aLimitDecidesTheForm(final String name, final List<byte @Nullable []> values, final String form) {
    assertEquals(form, form(PackedColumnFixture.rows(PackedColumnFixture.TEXT, values)), name);
  }

  @Test
  void aScaleGoesUpTo63() {
    final List<byte @Nullable []> values = PackedColumnFixture.decimals("1.23E-61", "1E-60", "7.25E-61");
    assertEquals("numbers of decimals", form(PackedColumnFixture.rows(PackedColumnFixture.NUMBER, values)));
    values.addAll(PackedColumnFixture.decimals("1E-64"));
    assertEquals("own of decimals", form(PackedColumnFixture.rows(PackedColumnFixture.NUMBER, values)));
  }

  /** The part in the middle is longer or it is none, and the longest one is taken, the first of equal ones. */
  @Test
  void theSecondPartHasAtLeast8Bytes() {
    for (final int part : new int[] {7, 8, 9}) {
      final String same = "=".repeat(part);
      final List<RowRecordFixture> records = PackedColumnFixture.rows(PackedColumnFixture.TEXT, column(40, i -> i % 4 + same
          + i / 4 % 4 + "-".repeat(8) + i / 16 % 4 + "+".repeat(part)));
      final String image = HexFormat.of().formatHex(image(records, new ShapeAppender(ShapeTable.EMPTY)));
      final int length = 3 + 2 * part + 8;
      final String head = switch (part) {
        case 7 -> "%02x000908".formatted(length);
        case 8 -> "%02x000108".formatted(length);
        default -> "%02x000109".formatted(length);
      };
      assertTrue(image.contains(head), image);
      assertTrue(form(records).startsWith("letters"));
    }
  }
}
