package io.sirix.service.validtime;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;

import io.sirix.index.interval.ValidTimeIntervalIndexWriter;
import io.sirix.spec.Verifies;
import java.time.DateTimeException;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.regex.Pattern;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

/** The strict reading of an instant (VTP-102) and the canonical text of a new edge (VTP-103). */
@Verifies("VTP-102")
@Verifies("VTP-103")
final class ValidTimeBoundsTest {

  /** What VTP-102 demands of the text beyond being an instant; written apart from the parser. */
  private static final Pattern FORM =
      Pattern.compile("\\d{4}-\\d\\d-\\d\\dT\\d\\d:\\d\\d:[0-5]\\d(\\.\\d{1,9})?(Z|[+-]\\d\\d:\\d\\d)", Pattern.DOTALL);

  /** The instant that VTP-102 gives {@code text}, by the JDK's parser, or {@code null} if refused. */
  static @Nullable Instant expected(final String text) {
    if (!FORM.matcher(text).matches() || text.endsWith("-00:00")) {
      return null;
    }
    final Instant instant;
    try {
      instant = Instant.parse(text);
    } catch (final DateTimeException e) {
      return null;
    }
    final int year = instant.atOffset(ZoneOffset.UTC).getYear();
    return year < 1 || year > 9999 || instant.getNano() % 1_000 != 0
        ? null
        : instant;
  }

  private static long micros(final Instant instant) {
    return Math.addExact(Math.multiplyExact(instant.getEpochSecond(), 1_000_000L), instant.getNano() / 1_000);
  }

  static void assertReadsAsSpecified(final String text) {
    final Instant expected = expected(text);
    assertEquals(expected == null
        ? ValidTimeBounds.NOT_AN_INSTANT
        : micros(expected), ValidTimeBounds.parse(text), text);
  }

  @ParameterizedTest
  @CsvSource({"1970-01-01T00:00:00Z, 0", "1970-01-01T00:00:00.000001Z, 1", "1969-12-31T23:59:59.999999Z, -1",
      "1970-01-01T00:00:00.5Z, 500000", "1970-01-01T00:00:00.1234560Z, 123456",
      "1970-01-01T00:00:00.123456000Z, 123456", "1970-01-01T00:00:00+00:00, 0", "1970-01-01T01:30:00+01:30, 0",
      "1969-12-31T18:15:00-05:45, 0", "1970-01-01T18:00:00+18:00, 0", "1969-12-31T06:00:00-18:00, 0",
      "1970-01-01T05:59:00+05:59, 0", "1969-12-31T18:01:00-05:59, 0", "1969-12-31T24:00:00Z, 0",
      "2000-02-29T00:00:00Z, 951782400000000", "2026-03-01T00:00:00Z, 1772323200000000",
      "0001-01-01T00:00:00Z, -62135596800000000", "0000-12-31T23:00:00-01:00, -62135596800000000",
      "9999-12-31T23:59:59.999999Z, 253402300799999999", "9999-12-31T23:59:59+00:01, 253402300739000000"})
  void acceptsAnInstantWithAnExplicitOffset(final String text, final long micros) {
    assertEquals(micros, ValidTimeBounds.parse(text));
    assertReadsAsSpecified(text);
  }

  @ParameterizedTest
  @ValueSource(strings = {"", "soon", "2026", "2026-03-01", "2026-03-01T00:00:00", "2026-03-01T00:00Z",
      "20260301T000000Z", "2026-03-01T00:00:00.Z", "2026-03-01T00:00:00,5Z", "2026-03-01t00:00:00Z",
      "2026-03-01T00:00:00z", " 2026-03-01T00:00:00Z", "2026-03-01T00:00:00Z ", "2026-03-01 00:00:00Z",
      // leap second, also where one was inserted
      "2016-12-31T23:59:60Z", "2026-03-01T00:00:60Z",
      // more than microseconds: refused, never rounded
      "2026-03-01T00:00:00.0000001Z", "2026-03-01T00:00:00.123456789Z", "2026-03-01T00:00:00.1234560001Z",
      // calendar and clock
      "2026-02-29T00:00:00Z", "1900-02-29T00:00:00Z", "2026-00-01T00:00:00Z", "2026-13-01T00:00:00Z",
      "2026-04-31T00:00:00Z", "2026-03-00T00:00:00Z", "2026-03-01T24:00:01Z", "2026-03-01T24:01:00Z",
      "2026-03-01T24:00:00.1Z", "2026-03-01T25:00:00Z", "2026-03-01T00:60:00Z",
      // offsets
      "2026-03-01T00:00:00-00:00", "2026-03-01T00:00:00+02", "2026-03-01T00:00:00+0200", "2026-03-01T00:00:00+18:01",
      "2026-03-01T00:00:00-18:01", "2026-03-01T00:00:00+19:00", "2026-03-01T00:00:00+02:60",
      "2026-03-01T00:00:00+02:00:00", "2026-03-01T00:00:00Z+02:00", "2026-03-01T00:00:00[UTC]",
      // years outside 0001 to 9999, before or after conversion to UTC
      "0000-12-31T23:59:59Z", "0001-01-01T00:00:00+00:01", "9999-12-31T23:59:59-00:01", "9999-12-31T24:00:00Z",
      "+2026-03-01T00:00:00Z", "-2026-03-01T00:00:00Z", "10000-01-01T00:00:00Z",
      // digits outside ASCII
      "\u0662\u0660\u0662\u0666-03-01T00:00:00Z"})
  void refusesEverythingElse(final String text) {
    assertEquals(ValidTimeBounds.NOT_AN_INSTANT, ValidTimeBounds.parse(text), text);
    assertReadsAsSpecified(text);
  }

  @Test
  @DisplayName("Every one-character change of a valid text is read or refused as VTP-102 says")
  void everyOneCharacterChange() {
    final String alphabet = "0123456789-+.,:TtZz /\u0000\u0661";
    for (final String valid : new String[] {"2024-02-29T23:59:59Z", "2023-01-31T00:09:10.123456Z",
        "2026-11-30T19:00:00.000001000+18:00", "0001-01-01T00:00:00.000001-01:30", "9999-12-31T24:00:00+00:01"}) {
      assertNotEquals(ValidTimeBounds.NOT_AN_INSTANT, ValidTimeBounds.parse(valid), valid);
      for (int i = 0; i <= valid.length(); i++) {
        for (int c = 0; c < alphabet.length(); c++) {
          assertReadsAsSpecified(valid.substring(0, i) + alphabet.charAt(c) + valid.substring(i));
          if (i < valid.length()) {
            assertReadsAsSpecified(valid.substring(0, i) + alphabet.charAt(c) + valid.substring(i + 1));
          }
        }
        if (i < valid.length()) {
          assertReadsAsSpecified(valid.substring(0, i) + valid.substring(i + 1));
        }
      }
    }
  }

  @Test
  @DisplayName("A bound that the split accepts is the same instant in the existing reads")
  void acceptedTextMeansTheSameToReads() {
    for (final String text : new String[] {"2026-03-01T00:00:00.123456000+02:00", "1969-12-31T24:00:00Z",
        "0000-12-31T23:00:00-01:00", "9999-12-31T23:59:59.999999Z"}) {
      final Instant read = ValidTimeIntervalIndexWriter.parseInstant(text);
      assertNotEquals(null, read, text);
      assertEquals(micros(read), ValidTimeBounds.parse(text), text);
    }
  }

  @ParameterizedTest
  @CsvSource({"2026-03-01T00:00:00Z, 2026-03-01T00:00:00Z", "2026-03-01T00:00:00.000Z, 2026-03-01T00:00:00Z",
      "2026-03-01T00:00:00.100Z, 2026-03-01T00:00:00.1Z", "2026-03-01T00:00:00.120000Z, 2026-03-01T00:00:00.12Z",
      "2026-03-01T00:00:00.000001Z, 2026-03-01T00:00:00.000001Z", "2026-03-01T00:00:00.010Z, 2026-03-01T00:00:00.01Z",
      "2026-03-01T10:20:30Z, 2026-03-01T10:20:30Z", "2026-03-01T10:20:00Z, 2026-03-01T10:20:00Z",
      "2026-03-01T01:30:00+02:00, 2026-02-28T23:30:00Z", "2026-02-28T24:00:00Z, 2026-03-01T00:00:00Z",
      "1969-12-31T23:59:59.9Z, 1969-12-31T23:59:59.9Z", "0001-01-01T00:00:00Z, 0001-01-01T00:00:00Z",
      "0987-06-05T04:03:02Z, 0987-06-05T04:03:02Z", "9999-12-31T23:59:59.999999Z, 9999-12-31T23:59:59.999999Z"})
  void aNewEdgeHasOneCanonicalText(final String read, final String written) {
    assertEquals(written, ValidTimeBounds.format(ValidTimeBounds.parse(read)));
    assertEquals(ValidTimeBounds.parse(read), ValidTimeBounds.parse(written), "the text keeps the instant");
  }

  @Test
  void convertsAnInstantWithoutRounding() {
    for (final String text : new String[] {"1970-01-01T00:00:00Z", "1969-12-31T23:59:59.999999Z",
        "0001-01-01T00:00:00Z", "9999-12-31T23:59:59.999999Z", "2026-03-01T00:00:00.123456Z"}) {
      assertEquals(micros(Instant.parse(text)), ValidTimeBounds.fromInstant(Instant.parse(text)), text);
    }
    for (final Instant refused : new Instant[] {Instant.parse("2026-03-01T00:00:00.000000001Z"),
        Instant.parse("2026-03-01T00:00:00.123456789Z"), Instant.parse("0000-12-31T23:59:59.999999Z"),
        Instant.parse("+10000-01-01T00:00:00Z"), Instant.MIN, Instant.MAX}) {
      assertEquals(ValidTimeBounds.NOT_AN_INSTANT, ValidTimeBounds.fromInstant(refused), refused.toString());
    }
  }
}
