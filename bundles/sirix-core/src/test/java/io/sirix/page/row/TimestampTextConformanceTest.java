/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page.row;

import io.sirix.spec.Verifies;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.io.InputStream;
import java.lang.foreign.MemorySegment;
import java.nio.charset.StandardCharsets;
import java.time.DateTimeException;
import java.time.LocalDate;
import java.time.LocalTime;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.Arrays;
import java.util.List;
import java.util.Properties;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** FMT-263: which texts are stored as numbers, which numbers, and the way back, against java.time. FMT-279, rule 5: bounds. */
@Verifies("FMT-263")
@Verifies("FMT-279")
final class TimestampTextConformanceTest {

  private static final LocalDate FIRST = LocalDate.of(1, 1, 1);
  private static final LocalDate LAST = LocalDate.of(9999, 12, 31);
  private static final LocalDate FIRST_OF_MARCH = LocalDate.of(0, 3, 1);
  private static final int[] TIME_CLASSES = {ValueClass.DATE, ValueClass.TIME_T, ValueClass.TIME_SPACE,
      ValueClass.TIME_Z, ValueClass.TIME_MILLIS};
  private static final DateTimeFormatter MILLIS = DateTimeFormatter.ofPattern("HH:mm:ss.SSS");
  private static final DateTimeFormatter SECONDS = DateTimeFormatter.ofPattern("HH:mm:ss");
  private static final Pattern FORMS =
      Pattern.compile("([0-9]{4}-[0-9]{2}-[0-9]{2})(?:([T ])([0-9]{2}:[0-9]{2}:[0-9]{2})(\\.[0-9]{3}Z|Z)?)?");

  @Test
  @DisplayName("every day of the years 1 to 9999 in all five forms has the number of java.time and comes back")
  void everyDay() {
    final byte[] written = new byte[TimestampText.MAX_LENGTH];
    long days = 0;
    for (LocalDate date = FIRST; !date.isAfter(LAST); date = date.plusDays(1)) {
      // Each day at another second and millisecond, midnight and the last ones of the day included.
      final int second = (int) (days % 86_400);
      final int millis = (int) (days % 1_000);
      final String day = date.toString();
      final LocalTime time = LocalTime.ofSecondOfDay(second);
      final String clock = SECONDS.format(time);
      final long epochDay = date.toEpochDay();
      final long epochSecond = epochDay * 86_400 + second;
      assertNumber(day, ValueClass.DATE, epochDay, written);
      assertNumber(day + 'T' + clock, ValueClass.TIME_T, epochSecond, written);
      assertNumber(day + ' ' + clock, ValueClass.TIME_SPACE, epochSecond, written);
      assertNumber(day + 'T' + clock + 'Z', ValueClass.TIME_Z, epochSecond, written);
      assertNumber(day + 'T' + MILLIS.format(time.plusNanos(millis * 1_000_000L)) + 'Z', ValueClass.TIME_MILLIS,
          (epochDay - FIRST_OF_MARCH.toEpochDay()) << 27 | second * 1_000L + millis, written);
      days++;
    }
    assertEquals(3_652_059, days, "the days of the years 1 to 9999");
  }

  @Test
  @DisplayName("the first and the last moment of every day come back, and no other text is taken for them")
  void bothEndsOfEveryDay() {
    final byte[] written = new byte[TimestampText.MAX_LENGTH];
    for (LocalDate date = FIRST; !date.isAfter(LAST); date = date.plusDays(1)) {
      final long epochDay = date.toEpochDay();
      final String day = date.toString();
      assertNumber(day + "T00:00:00", ValueClass.TIME_T, epochDay * 86_400, written);
      assertNumber(day + " 23:59:59", ValueClass.TIME_SPACE, epochDay * 86_400 + 86_399, written);
      assertNumber(day + "T23:59:59Z", ValueClass.TIME_Z, epochDay * 86_400 + 86_399, written);
      assertNumber(day + "T23:59:59.999Z", ValueClass.TIME_MILLIS,
          (epochDay - FIRST_OF_MARCH.toEpochDay()) << 27 | 86_399_999, written);
    }
  }

  @Test
  @DisplayName("the five classes of times are the only ones whose numbers are texts of times")
  void theClassesOfTimes() {
    for (int valueClass = 0; valueClass < Integer.SIZE; valueClass++) {
      final int asked = valueClass;
      assertEquals(Arrays.stream(TIME_CLASSES).anyMatch(time -> time == asked), ValueClass.isTime(valueClass), "class " + valueClass);
    }
  }

  @Test
  @DisplayName("a text of another length, or without a hyphen behind the year, is told to be no time before its bytes are read")
  void theTextsThatMayBeTimes() {
    final Set<Integer> lengths = Set.of("2024-02-29".length(), "2024-02-29T10:11:12".length(), "2024-02-29T10:11:12Z".length(),
        "2024-02-29T10:11:12.345Z".length());
    for (int length = 0; length <= 40; length++) {
      for (int behindYear = Byte.MIN_VALUE; behindYear <= Byte.MAX_VALUE; behindYear++) {
        assertEquals(lengths.contains(length) && behindYear == '-', TimestampText.mayBeTime(length, (byte) behindYear),
            "length " + length + ", byte " + behindYear);
      }
    }
  }

  @ParameterizedTest
  @ValueSource(strings = {"0001-01-01", "1969-12-31", "1970-01-01", "2024-02-29", "9999-12-31"})
  @DisplayName("every second of a day and every millisecond of a second comes back")
  void everySecondAndMillisecond(final String day) {
    final byte[] written = new byte[TimestampText.MAX_LENGTH];
    final long epochDay = LocalDate.parse(day).toEpochDay();
    for (int second = 0; second < 86_400; second++) {
      final String clock = SECONDS.format(LocalTime.ofSecondOfDay(second));
      assertNumber(day + 'T' + clock, ValueClass.TIME_T, epochDay * 86_400 + second, written);
      assertNumber(day + ' ' + clock, ValueClass.TIME_SPACE, epochDay * 86_400 + second, written);
      assertNumber(day + 'T' + clock + 'Z', ValueClass.TIME_Z, epochDay * 86_400 + second, written);
    }
    for (int milli = 0; milli < 86_400_000; milli += milli < 2_000 || milli >= 86_398_000
        ? 1
        : 997) {
      final String clock = MILLIS.format(LocalTime.ofNanoOfDay(milli * 1_000_000L));
      assertNumber(day + 'T' + clock + 'Z', ValueClass.TIME_MILLIS,
          (epochDay - FIRST_OF_MARCH.toEpochDay()) << 27 | milli, written);
    }
  }

  @Test
  @DisplayName("a text with one byte changed is a time exactly when java.time says so, and then comes back")
  void everyByteOfEveryFormReplaced() {
    for (final String text : new String[] {"2023-02-28", "2024-12-31", "0001-01-01", "2023-02-28T19:59:59",
        "2000-02-29 09:00:00", "1999-10-30T23:05:10Z", "2023-02-28T19:59:59.999Z", "0010-01-10T00:00:00.000Z"}) {
      final byte[] bytes = text.getBytes(StandardCharsets.ISO_8859_1);
      for (int at = 0; at < bytes.length; at++) {
        final byte before = bytes[at];
        for (int value = 0; value < 256; value++) {
          bytes[at] = (byte) value;
          assertAsJavaTimeSays(bytes);
        }
        bytes[at] = before;
      }
    }
  }

  @Test
  @DisplayName("every number in a field, two digits each, is a time exactly when java.time says so")
  void everyNumberInEveryField() {
    for (int number = 0; number < 100; number++) {
      final String two = String.format("%02d", number);
      for (final String text : new String[] {two + "23-02-28", "19" + two + "-02-29", "20" + two + "-02-29",
          "2023-" + two + "-31", "2023-" + two + "-30", "2023-02-" + two, "2024-02-" + two, "1900-02-" + two,
          "2000-02-" + two, "2023-04-" + two, "2023-12-" + two, "2023-01-01T" + two + ":00:00",
          "2023-01-01 " + two + ":59:59", "2023-01-01T23:" + two + ":00Z", "2023-01-01T23:59:" + two,
          "2023-01-01T23:59:" + two + ".000Z", "2023-01-01T23:59:59.0" + two + "Z", "00" + two + "-01-01"}) {
        assertAsJavaTimeSays(text.getBytes(StandardCharsets.ISO_8859_1));
      }
    }
  }

  @ParameterizedTest
  @ValueSource(strings = {"", "2", "2023", "2023-1-1", "2023-01-1", "2023-01-011", "20230101", "+2023-01-01",
      "-2023-01-01", " 2023-01-01", "2023-01-01 ", "2023-01-01T", "2023-01-01T00:00", "2023-01-01T00:00Z",
      "2023-01-01T00:00:0", "2023-01-01T00:00:00z", "2023-01-01t00:00:00", "2023-01-01 00:00:00Z",
      "2023-01-01 00:00:00.000Z", "2023-01-01T00:00:00.0Z", "2023-01-01T00:00:00.00Z", "2023-01-01T00:00:00.0000Z",
      "2023-01-01T00:00:00.000000Z", "2023-01-01T00:00:00.000", "2023-01-01T00:00:00,000Z",
      "2023-01-01T00:00:00+00:00", "2023-01-01T00:00:00+01", "2023-01-01T00:00:00-0000", "2023-01-01T24:00:00",
      "2016-12-31T23:59:60Z", "2016-12-31T23:59:60.000Z", "0000-01-01", "0000-12-31T00:00:00Z",
      "0000-03-01T00:00:00.000Z", "10000-01-01", "2023-02-29", "2100-02-29", "2023-06-31", "2023-13-01", "2023-00-01",
      "2023-01-00", "2023/01/01", "01-01-2023", "٢٠٢٣٠", "2023-0１-0", "aaaa-bb-cc"})
  @DisplayName("a text that is close to a time stays a text")
  void nearMisses(final String text) {
    final byte[] bytes = text.getBytes(StandardCharsets.UTF_8);
    assertFalse(isStoredAsNumber(bytes), text);
  }

  @Test
  @DisplayName("a valid text cut or lengthened at either end is another form or stays a text")
  void everyLength() {
    for (final String text : new String[] {"2023-02-28", "2023-02-28T19:59:59", "2023-02-28 19:59:59",
        "2023-02-28T19:59:59Z", "2023-02-28T19:59:59.999Z"}) {
      for (int length = 0; length < text.length(); length++) {
        assertAsJavaTimeSays(text.substring(0, length).getBytes(StandardCharsets.ISO_8859_1));
        assertAsJavaTimeSays(text.substring(text.length() - length).getBytes(StandardCharsets.ISO_8859_1));
      }
      for (final char more : new char[] {'0', ' ', 'Z', 'T', '\0'}) {
        assertAsJavaTimeSays((text + more).getBytes(StandardCharsets.ISO_8859_1));
        assertAsJavaTimeSays((more + text).getBytes(StandardCharsets.ISO_8859_1));
      }
    }
  }

  @Test
  @DisplayName("the numbers at both ends of each class are written, the next ones are refused")
  void numbersOutsideTheRange() {
    final long first = FIRST.toEpochDay();
    final long last = LAST.toEpochDay();
    final long march = FIRST_OF_MARCH.toEpochDay();
    assertRange(ValueClass.DATE, first, "0001-01-01", last, "9999-12-31");
    assertRange(ValueClass.TIME_T, first * 86_400, "0001-01-01T00:00:00", last * 86_400 + 86_399,
        "9999-12-31T23:59:59");
    assertRange(ValueClass.TIME_SPACE, first * 86_400, "0001-01-01 00:00:00", last * 86_400 + 86_399,
        "9999-12-31 23:59:59");
    assertRange(ValueClass.TIME_Z, first * 86_400, "0001-01-01T00:00:00Z", last * 86_400 + 86_399,
        "9999-12-31T23:59:59Z");
    assertRange(ValueClass.TIME_MILLIS, (first - march) << 27, "0001-01-01T00:00:00.000Z",
        (last - march) << 27 | 86_399_999, "9999-12-31T23:59:59.999Z");
    for (final long day : new long[] {first - march, 738_000, last - march}) {
      assertRefused(day << 27 | 86_400_000, ValueClass.TIME_MILLIS);
      assertRefused(day << 27 | (1 << 27) - 1, ValueClass.TIME_MILLIS);
    }
  }

  @Test
  @DisplayName("a target without room is refused before a byte is written")
  void targetWithoutRoom() {
    for (final int timeClass : TIME_CLASSES) {
      final long number = timeClass == ValueClass.TIME_MILLIS
          ? 700_000L << 27
          : 0;
      final int length = TimestampText.length(timeClass);
      final byte[] exact = new byte[length + 3];
      assertEquals(length, TimestampText.write(number, timeClass, exact, 3));
      final byte[] tooShort = new byte[length + 2];
      assertThrows(IndexOutOfBoundsException.class, () -> TimestampText.write(number, timeClass, tooShort, 3));
      assertArrayEquals(new byte[length + 2], tooShort);
      assertThrows(IndexOutOfBoundsException.class, () -> TimestampText.write(number, timeClass, exact, -1));
    }
  }

  @Test
  @DisplayName("a class that is no time has no length and writes nothing")
  void otherClasses() {
    final byte[] target = new byte[TimestampText.MAX_LENGTH];
    for (final int other : new int[] {ValueClass.NONE, ValueClass.INTEGER, ValueClass.TEXT, ValueClass.DOUBLE,
        ValueClass.OVERFLOW_NUMBER, 14, 15}) {
      assertThrows(IllegalArgumentException.class, () -> TimestampText.length(other));
      assertThrows(IllegalArgumentException.class, () -> TimestampText.write(0, other, target, 0));
    }
  }

  @Test
  @DisplayName("a native image builds the table of months while the image is built")
  void theTableBelongsIntoTheImage() throws IOException {
    final Properties properties = new Properties();
    try (InputStream file = TimestampText.class.getResourceAsStream(
        "/META-INF/native-image/io.sirix/sirix-core/native-image.properties")) {
      properties.load(file);
    }
    final Matcher buildTime =
        Pattern.compile("--initialize-at-build-time=(\\S+)").matcher(properties.getProperty("Args"));
    assertTrue(buildTime.find());
    assertTrue(List.of(buildTime.group(1).split(",")).contains(MonthTable.class.getName()));
  }

  private static void assertRange(final int timeClass, final long first, final String firstText, final long last,
      final String lastText) {
    final byte[] written = new byte[TimestampText.MAX_LENGTH];
    assertNumber(firstText, timeClass, first, written);
    assertNumber(lastText, timeClass, last, written);
    for (final long outside : new long[] {first - 1, last + 1, Long.MIN_VALUE, Long.MIN_VALUE + 1, Long.MAX_VALUE,
        Long.MAX_VALUE - 1_000_000}) {
      assertRefused(outside, timeClass);
    }
  }

  private static void assertRefused(final long number, final int timeClass) {
    assertFalse(TimestampText.isTime(number, timeClass));
    final byte[] target = new byte[TimestampText.MAX_LENGTH];
    final IllegalStateException refusal =
        assertThrows(IllegalStateException.class, () -> TimestampText.write(number, timeClass, target, 0));
    assertTrue(String.valueOf(refusal.getMessage()).contains(Long.toString(number)), refusal.toString());
    assertArrayEquals(new byte[TimestampText.MAX_LENGTH], target);
  }

  private static void assertNumber(final String text, final int timeClass, final long number, final byte[] written) {
    final byte[] bytes = text.getBytes(StandardCharsets.ISO_8859_1);
    final MemorySegment source = MemorySegment.ofArray(bytes);
    if (TimestampText.classOf(source, 0, bytes.length) != timeClass
        || TimestampText.parse(source, 0, timeClass) != number || !TimestampText.isTime(number, timeClass)
        || TimestampText.write(number, timeClass, written, 0) != bytes.length
        || !TimestampText.isText(number, timeClass, bytes) || isAnyOther(number, timeClass, bytes)
        || !Arrays.equals(bytes, 0, bytes.length, written, 0, bytes.length)) {
      assertEquals(timeClass, TimestampText.classOf(source, 0, bytes.length), text);
      assertEquals(number, TimestampText.parse(source, 0, timeClass), text);
      assertEquals(text, new String(written, 0, bytes.length, StandardCharsets.ISO_8859_1));
      throw new AssertionError(text + " is refused as a number, has another length or is compared wrongly");
    }
  }

  /** Whether the number is taken for the text with one byte changed. The text is as before afterwards. */
  private static boolean isAnyOther(final long number, final int timeClass, final byte[] text) {
    boolean any = false;
    for (int at = 0; at < text.length; at++) {
      text[at] ^= 1;
      any |= TimestampText.isText(number, timeClass, text);
      text[at] ^= 1;
    }
    return any;
  }

  private static boolean isStoredAsNumber(final byte[] bytes) {
    // The text stands between other bytes, as it does on a page.
    final byte[] page = new byte[bytes.length + 40];
    Arrays.fill(page, (byte) '7');
    System.arraycopy(bytes, 0, page, 13, bytes.length);
    final MemorySegment source = MemorySegment.ofArray(page);
    final int timeClass = TimestampText.classOf(source, 13, bytes.length);
    return timeClass != ValueClass.TEXT && TimestampText.parse(source, 13, timeClass) != TimestampText.NOT_A_TIME;
  }

  private static void assertAsJavaTimeSays(final byte[] bytes) {
    final String text = new String(bytes, StandardCharsets.ISO_8859_1);
    final boolean expected = isTimeForJava(text);
    if (expected != isStoredAsNumber(bytes)) {
      throw new AssertionError("'" + text + "' is a time: " + expected);
    }
    if (expected) {
      final MemorySegment source = MemorySegment.ofArray(bytes);
      final int timeClass = TimestampText.classOf(source, 0, bytes.length);
      final byte[] written = new byte[bytes.length];
      TimestampText.write(TimestampText.parse(source, 0, timeClass), timeClass, written, 0);
      assertArrayEquals(bytes, written, text);
    }
  }

  private static boolean isTimeForJava(final String text) {
    final Matcher form = FORMS.matcher(text);
    if (!form.matches() || (" ".equals(form.group(2)) && form.group(4) != null)) {
      return false;
    }
    try {
      final LocalDate date = LocalDate.parse(form.group(1));
      if (form.group(3) != null) {
        assertTrue(LocalTime.parse(form.group(3)).atDate(date).atOffset(ZoneOffset.UTC).toEpochSecond() != 1L << 62);
      }
      return date.getYear() >= 1;
    } catch (final DateTimeException _) {
      return false;
    }
  }

  /** A text above every time has the place behind the largest time of its class. */
  @Test
  void theBoundOfATextAboveAllTimesIsOneMoreThanTheLargest() {
    for (final int timeClass : TIME_CLASSES) {
      final long largest = TimestampText.time(TimestampText.times(timeClass) - 1, timeClass);
      final byte[] text = new byte[TimestampText.MAX_LENGTH];
      TimestampText.write(largest, timeClass, text, 0);
      final byte[] time = Arrays.copyOf(text, TimestampText.length(timeClass));
      assertTrue(new String(time, StandardCharsets.US_ASCII).startsWith("9999-12-31"));
      assertEquals(largest, TimeBounds.firstFrom(time, timeClass, true));
      assertEquals(largest + 1, TimeBounds.firstFrom(time, timeClass, false));
      assertEquals(largest + 1, TimeBounds.firstFrom(new byte[] {'~'}, timeClass, true));
    }
  }
}
