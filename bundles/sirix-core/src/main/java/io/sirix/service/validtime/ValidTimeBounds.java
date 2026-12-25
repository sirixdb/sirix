package io.sirix.service.validtime;

import io.sirix.utils.UtcTimestampParser;
import java.time.Instant;

/**
 * The strict text form of a finite bound (VTP-102, VTP-103), as microseconds since 1970 in UTC.
 * Every text accepted here is the same instant to the existing reads, which accept more.
 */
final class ValidTimeBounds {

  /**
   * Not a bound. No instant of the years 0001 to 9999 has this value, and it never means an open end.
   */
  static final long NOT_AN_INSTANT = Long.MIN_VALUE;

  private static final long MICROS_PER_SECOND = 1_000_000L;
  private static final int NANOS_PER_MICRO = 1_000;
  private static final long FIRST_SECOND = -62_135_596_800L; // 0001-01-01T00:00:00Z
  private static final long LAST_SECOND = 253_402_300_799L; // 9999-12-31T23:59:59Z
  private static final int MAX_OFFSET_MINUTES = 18 * 60;
  private static final int NO_OFFSET = Integer.MAX_VALUE;

  /** Length of {@code YYYY-MM-DDThh:mm:ss}. */
  private static final int SECONDS_END = 19;
  private static final int MAX_FRACTION_DIGITS = 9;

  private ValidTimeBounds() {}

  /**
   * Reads {@code YYYY-MM-DDThh:mm:ss[.fraction](Z|+hh:mm|-hh:mm)} without allocating. The fraction
   * has one to nine digits, of which those after the sixth must be zero. {@code 24:00:00} is the end
   * of its day. A leap second is refused, and so is the offset {@code -00:00}, which ISO 8601
   * excludes.
   *
   * @return the instant in microseconds, or {@link #NOT_AN_INSTANT}
   */
  static long parse(final String text) {
    final int length = text.length();
    if (length <= SECONDS_END || text.charAt(4) != '-' || text.charAt(7) != '-' || text.charAt(10) != 'T'
        || text.charAt(13) != ':' || text.charAt(16) != ':') {
      return NOT_AN_INSTANT;
    }
    final int year = digits(text, 0, 4);
    final int month = digits(text, 5, 7);
    final int day = digits(text, 8, 10);
    final int secondOfDay = secondOfDay(digits(text, 11, 13), digits(text, 14, 16), digits(text, 17, 19));
    if (secondOfDay < 0 || !UtcTimestampParser.validCivil(year, month, day)) {
      return NOT_AN_INSTANT;
    }
    int offsetStart = SECONDS_END;
    int nanos = 0;
    if (text.charAt(SECONDS_END) == '.') {
      offsetStart = digitsEnd(text, SECONDS_END + 1);
      nanos = nanos(text, SECONDS_END + 1, offsetStart);
    }
    final int offsetMinutes = offsetMinutes(text, offsetStart);
    if (offsetMinutes == NO_OFFSET || (secondOfDay == 86_400 && nanos != 0)) {
      return NOT_AN_INSTANT;
    }
    final long second =
        UtcTimestampParser.daysFromCivil(year, month, day) * 86_400L + secondOfDay - offsetMinutes * 60L;
    return micros(second, nanos);
  }

  /** @return the instant in microseconds, or {@link #NOT_AN_INSTANT} if VTP-102 refuses it */
  static long fromInstant(final Instant instant) {
    return micros(instant.getEpochSecond(), instant.getNano());
  }

  /**
   * The canonical text of a new edge: UTC, with a fraction only if it is not zero, without spare
   * zeros.
   */
  static String format(final long micros) {
    final Instant instant = toInstant(micros);
    final String text = instant.toString();
    if (instant.getNano() == 0) {
      return text;
    }
    int end = text.length() - 1; // Instant writes the fraction in groups of three digits
    while (text.charAt(end - 1) == '0') {
      end--;
    }
    return text.substring(0, end) + 'Z';
  }

  static Instant toInstant(final long micros) {
    return Instant.ofEpochSecond(Math.floorDiv(micros, MICROS_PER_SECOND),
        Math.floorMod(micros, MICROS_PER_SECOND) * NANOS_PER_MICRO);
  }

  private static long micros(final long second, final int nanos) {
    return second < FIRST_SECOND || second > LAST_SECOND || nanos % NANOS_PER_MICRO != 0
        ? NOT_AN_INSTANT
        : second * MICROS_PER_SECOND + nanos / NANOS_PER_MICRO;
  }

  /**
   * @return the second of the day, 86,400 for {@code 24:00:00}, or a negative number; an hour of -1
   *         gives one
   */
  private static int secondOfDay(final int hour, final int minute, final int second) {
    if (minute < 0 || minute > 59 || second < 0 || second > 59) {
      return -1;
    }
    final int secondOfDay = hour * 3_600 + minute * 60 + second;
    return secondOfDay > 86_400
        ? -1
        : secondOfDay;
  }

  /**
   * @return the fraction in nanoseconds, or -1, which is no microsecond, if it does not have one to
   *         nine digits
   */
  private static int nanos(final String text, final int start, final int end) {
    final int count = end - start;
    if (count < 1 || count > MAX_FRACTION_DIGITS) {
      return -1;
    }
    int nanos = digits(text, start, end);
    for (int i = count; i < MAX_FRACTION_DIGITS; i++) {
      nanos *= 10;
    }
    return nanos;
  }

  /** @return the offset that ends {@code text}, or {@link #NO_OFFSET} */
  private static int offsetMinutes(final String text, final int start) {
    final int remaining = text.length() - start;
    if (remaining == 1 && text.charAt(start) == 'Z') {
      return 0;
    }
    if (remaining != 6 || text.charAt(start + 3) != ':') {
      return NO_OFFSET;
    }
    final int hours = digits(text, start + 1, start + 3);
    final int minutes = digits(text, start + 4, start + 6);
    final int offset = hours * 60 + minutes;
    if (hours < 0 || minutes < 0 || minutes > 59 || offset > MAX_OFFSET_MINUTES) {
      return NO_OFFSET;
    }
    final char sign = text.charAt(start);
    if (sign == '+') {
      return offset;
    }
    return sign == '-' && offset != 0
        ? -offset
        : NO_OFFSET;
  }

  /**
   * @return the number in {@code [start, end)}, at most nine digits, or -1 if one is not an ASCII
   *         digit
   */
  private static int digits(final String text, final int start, final int end) {
    int number = 0;
    for (int i = start; i < end; i++) {
      final int digit = text.charAt(i) - '0';
      if (digit < 0 || digit > 9) {
        return -1;
      }
      number = number * 10 + digit;
    }
    return number;
  }

  /** @return the first index from {@code start} that holds no ASCII digit, or the length */
  private static int digitsEnd(final String text, final int start) {
    int end = start;
    while (end < text.length() && text.charAt(end) >= '0' && text.charAt(end) <= '9') {
      end++;
    }
    return end;
  }
}
