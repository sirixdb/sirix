/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page.row;

import io.sirix.node.SegmentAccess;

import java.lang.foreign.MemorySegment;
import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;
import java.nio.ByteOrder;
import java.util.Objects;

/**
 * Dates and times of a text as numbers, and the way back (FMT-263). A text becomes a number only when
 * the number gives the same bytes back; every other text stays a text. Both directions allocate
 * nothing.
 */
public final class TimestampText {

  /** The answer of {@link #parse} for a text that is no date or time of the class. */
  public static final long NOT_A_TIME = Long.MIN_VALUE;

  /** The longest text of a time. */
  public static final int MAX_LENGTH = 24;

  /** The byte behind the year of every form. */
  public static final int BEHIND_YEAR = 4;

  private static final int DATE_LENGTH = 10;
  private static final int SECONDS_LENGTH = 19;
  private static final int SECONDS_Z_LENGTH = 20;

  private static final int SEPARATOR = 10;
  private static final int SECONDS_PER_DAY = 86_400;
  private static final int MILLIS_PER_DAY = SECONDS_PER_DAY * 1_000;

  /** Days from 0000-03-01, where the table of months starts, to 1970-01-01. */
  private static final long EPOCH_DAY = 719_468L;
  /** 0001-01-01 and 9999-12-31 as days since 0000-03-01. */
  private static final long FIRST_DAY = 306L;
  private static final long LAST_DAY = 3_652_364L;
  private static final long DAYS = LAST_DAY - FIRST_DAY + 1;

  /** A time with milliseconds has the millisecond of its day in the low bits and its day above. */
  private static final int MILLIS_BITS = 27;
  private static final int MILLIS_MASK = (1 << MILLIS_BITS) - 1;

  private static final VarHandle LONG_LE = MethodHandles.byteArrayViewVarHandle(long[].class, ByteOrder.LITTLE_ENDIAN);
  private static final VarHandle INT_LE = MethodHandles.byteArrayViewVarHandle(int[].class, ByteOrder.LITTLE_ENDIAN);

  private static final long TWO_BYTES = 0xFFFFL;

  /**
   * A day has 675 times 128 seconds, and this is {@code 2^41 / 675} rounded up: the product gives the day of every
   * second up to the end of the year 9999 and stays below {@code 2^63}.
   */
  private static final long DAYS_PER_128_SECONDS = 3_257_812_231L;
  private static final int DAYS_SHIFT = 41;

  /** {@code 2^23 / 60} rounded up, which gives the minute of every second of a day and the hour of every minute. */
  private static final long SIXTIETH = 139_811L;
  private static final int SIXTIETH_SHIFT = 23;

  /** {@code 2^37 / 1000} rounded up, which gives the second of every millisecond of a day. */
  private static final long THOUSANDTH = 137_438_954L;
  private static final int THOUSANDTH_SHIFT = 37;

  private TimestampText() {}

  /**
   * The class that a text of this length and with these separators could have. Only {@link #parse}
   * says whether it has it.
   *
   * @param source the memory with the text
   * @param offset where the text starts
   * @param length its bytes
   * @return a time class, or {@link ValueClass#TEXT}
   */
  public static int classOf(final MemorySegment source, final long offset, final int length) {
    return switch (length) {
      case DATE_LENGTH -> ValueClass.DATE;
      case SECONDS_LENGTH -> switch (SegmentAccess.getByte(source, offset + SEPARATOR)) {
        case 'T' -> ValueClass.TIME_T;
        case ' ' -> ValueClass.TIME_SPACE;
        default -> ValueClass.TEXT;
      };
      case SECONDS_Z_LENGTH -> endsInZ(source, offset, length)
          ? ValueClass.TIME_Z
          : ValueClass.TEXT;
      case MAX_LENGTH -> endsInZ(source, offset, length) && SegmentAccess.getByte(source, offset + 19) == '.'
          ? ValueClass.TIME_MILLIS
          : ValueClass.TEXT;
      default -> ValueClass.TEXT;
    };
  }

  /**
   * Whether a text could have a time class, told from its length and the byte behind the year. A text for which
   * this says no has none.
   */
  public static boolean mayBeTime(final int length, final byte behindYear) {
    return behindYear == '-' && (length == DATE_LENGTH || length == SECONDS_LENGTH || length == SECONDS_Z_LENGTH
        || length == MAX_LENGTH);
  }

  private static boolean endsInZ(final MemorySegment source, final long offset, final int length) {
    return SegmentAccess.getByte(source, offset + SEPARATOR) == 'T'
        && SegmentAccess.getByte(source, offset + length - 1) == 'Z';
  }

  /**
   * The number of a text.
   *
   * @param source the memory with the text
   * @param offset where the text starts
   * @param timeClass what {@link #classOf} said of it, a time class
   * @return the number, or {@link #NOT_A_TIME} when writing no number gives this text back
   */
  public static long parse(final MemorySegment source, final long offset, final int timeClass) {
    final int century = twoDigits(source, offset);
    final int yearOfCentury = twoDigits(source, offset + 2);
    final int month = twoDigits(source, offset + 5);
    final int day = twoDigits(source, offset + 8);
    final int year = 100 * century + yearOfCentury;
    // The first condition is true for a century or year that is no number, -1, and for the year 0.
    if ((century | yearOfCentury) <= 0 || month < 1 || month > 12 || day < 1
        || day > MonthTable.daysOfMonth(year, month) || SegmentAccess.getByte(source, offset + 4) != '-'
        || SegmentAccess.getByte(source, offset + 7) != '-') {
      return NOT_A_TIME;
    }
    final long epochDay = epochDay(year, month, day);
    if (timeClass == ValueClass.DATE) {
      return epochDay;
    }
    final int secondOfDay = secondOfDay(source, offset + SEPARATOR + 1);
    if (secondOfDay < 0) {
      return NOT_A_TIME;
    }
    if (timeClass != ValueClass.TIME_MILLIS) {
      return epochDay * SECONDS_PER_DAY + secondOfDay;
    }
    final int tenths = SegmentAccess.getByte(source, offset + 20) - '0';
    final int thousandths = twoDigits(source, offset + 21);
    if (tenths < 0 || tenths > 9 || thousandths < 0) {
      return NOT_A_TIME;
    }
    return epochDay + EPOCH_DAY << MILLIS_BITS | secondOfDay * 1_000L + tenths * 100L + thousandths;
  }

  /** The second of the day of {@code hh:mm:ss}, or a negative number. */
  private static int secondOfDay(final MemorySegment source, final long offset) {
    final int hour = twoDigits(source, offset);
    final int minute = twoDigits(source, offset + 3);
    final int second = twoDigits(source, offset + 6);
    if ((hour | minute | second) < 0 || hour > 23 || minute > 59 || second > 59
        || SegmentAccess.getByte(source, offset + 2) != ':' || SegmentAccess.getByte(source, offset + 5) != ':') {
      return -1;
    }
    return hour * 3_600 + minute * 60 + second;
  }

  /** The number of two ASCII digits, or -1. */
  private static int twoDigits(final MemorySegment source, final long offset) {
    final int tens = SegmentAccess.getByte(source, offset) - '0';
    final int ones = SegmentAccess.getByte(source, offset + 1) - '0';
    return tens < 0 || tens > 9 || ones < 0 || ones > 9
        ? -1
        : 10 * tens + ones;
  }

  /** Days since 1970-01-01, for a year from 1 on. */
  private static long epochDay(final int year, final int month, final int day) {
    // Years that start in March have their leap day at the end.
    final int marchYear = month <= 2
        ? year - 1
        : year;
    final int monthFromMarch = month <= 2
        ? month + 9
        : month - 3;
    final int dayOfYear = (153 * monthFromMarch + 2) / 5 + day - 1;
    return marchYear * 365L + marchYear / 4 - marchYear / 100 + marchYear / 400 + dayOfYear - EPOCH_DAY;
  }

  /**
   * Whether some text of the class has this number.
   *
   * @param number the number as stored
   * @param timeClass a time class
   */
  public static boolean isTime(final long number, final int timeClass) {
    return switch (timeClass) {
      case ValueClass.DATE -> isDay(number + EPOCH_DAY);
      case ValueClass.TIME_MILLIS -> isDay(number >> MILLIS_BITS) && ((int) number & MILLIS_MASK) < MILLIS_PER_DAY;
      default -> isSecond(number + EPOCH_DAY * SECONDS_PER_DAY);
    };
  }

  /** How many texts a class has. */
  static long times(final int timeClass) {
    return switch (timeClass) {
      case ValueClass.DATE -> DAYS;
      case ValueClass.TIME_MILLIS -> DAYS * MILLIS_PER_DAY;
      default -> DAYS * SECONDS_PER_DAY;
    };
  }

  /** The number of a text of a class, counted from 0 in their order. */
  static long time(final long index, final int timeClass) {
    return switch (timeClass) {
      case ValueClass.DATE -> index + FIRST_DAY - EPOCH_DAY;
      case ValueClass.TIME_MILLIS -> index / MILLIS_PER_DAY + FIRST_DAY << MILLIS_BITS | index % MILLIS_PER_DAY;
      default -> index + (FIRST_DAY - EPOCH_DAY) * SECONDS_PER_DAY;
    };
  }

  private static boolean isDay(final long day) {
    return Long.compareUnsigned(day - FIRST_DAY, DAYS) < 0;
  }

  /** Whether a second since 0000-03-01 belongs to the years 1 to 9999. */
  private static boolean isSecond(final long second) {
    return Long.compareUnsigned(second - FIRST_DAY * SECONDS_PER_DAY, DAYS * SECONDS_PER_DAY) < 0;
  }

  /** The bytes of a text of the class. */
  public static int length(final int timeClass) {
    return switch (timeClass) {
      case ValueClass.DATE -> DATE_LENGTH;
      case ValueClass.TIME_T, ValueClass.TIME_SPACE -> SECONDS_LENGTH;
      case ValueClass.TIME_Z -> SECONDS_Z_LENGTH;
      case ValueClass.TIME_MILLIS -> MAX_LENGTH;
      default -> throw noTime(timeClass);
    };
  }

  /**
   * Write the text of a number.
   *
   * @param number the number as stored
   * @param timeClass a time class
   * @param target where to write to
   * @param offset where the text starts there
   * @return its bytes
   * @throws IllegalStateException if no text of the class has this number, which only a damaged page
   *         can hold
   * @throws IndexOutOfBoundsException if the target has no room; nothing is written then
   */
  public static int write(final long number, final int timeClass, final byte[] target, final int offset) {
    Objects.checkFromIndexSize(offset, length(timeClass), target.length);
    final int length = writeIfTime(number, timeClass, target, offset);
    if (length == 0) {
      throw new IllegalStateException("The number " + number + " is no time of value class " + timeClass);
    }
    return length;
  }

  /**
   * {@link #write} into an array that has room for the text, for reads: which class it is, is asked once for the check
   * of the number, the text and its length.
   *
   * @return the bytes of the text, or 0 if no text of the class has this number, and then nothing is written
   */
  static int writeIfTime(final long number, final int timeClass, final byte[] target, final int offset) {
    return switch (timeClass) {
      case ValueClass.DATE -> writeDate(number + EPOCH_DAY, target, offset);
      case ValueClass.TIME_MILLIS -> writeMillis(number, target, offset);
      case ValueClass.TIME_T, ValueClass.TIME_SPACE, ValueClass.TIME_Z ->
          writeSeconds(number + EPOCH_DAY * SECONDS_PER_DAY, timeClass, target, offset);
      default -> throw noTime(timeClass);
    };
  }

  /**
   * Whether the text of a number is this one. The bytes are compared as they are made, so there is no array for them.
   *
   * @param number a number that {@link #isTime}
   * @param expected as many bytes as the texts of the class have
   */
  static boolean isText(final long number, final int timeClass, final byte[] expected) {
    return switch (timeClass) {
      case ValueClass.DATE -> {
        final long date = MonthTable.digitsOfDay(number + EPOCH_DAY);
        yield has(expected, 0, yearAndMonth(date)) && has(expected, 2, endOfDate(date));
      }
      case ValueClass.TIME_MILLIS -> {
        final long date = MonthTable.digitsOfDay(number >>> MILLIS_BITS);
        final long millisOfDay = number & MILLIS_MASK;
        final long secondOfDay = secondOfMillis(millisOfDay);
        final long millis = millisOfDay - secondOfDay * 1_000;
        final long hundredths = hundredths(millis);
        final long time = MonthTable.digits(clock(secondOfDay) | hundredths << 48);
        yield has(expected, 0, yearAndMonth(date)) && has(expected, 8, dayToMinute(date, time, 'T'))
            && has(expected, 16, secondToZ(time, millis - 10 * hundredths));
      }
      default -> {
        final long second = number + EPOCH_DAY * SECONDS_PER_DAY;
        final long day = dayOfSecond(second);
        final long date = MonthTable.digitsOfDay(day);
        final long time = MonthTable.digits(clock(second - day * SECONDS_PER_DAY));
        yield has(expected, 0, yearAndMonth(date)) && has(expected, 8, dayToMinute(date, time, separator(timeClass)))
            && (timeClass == ValueClass.TIME_Z
                ? (int) INT_LE.get(expected, 16) == secondZ(time)
                : (int) INT_LE.get(expected, 15) == minuteToSecond(time));
      }
    };
  }

  private static boolean has(final byte[] text, final int at, final long eight) {
    return (long) LONG_LE.get(text, at) == eight;
  }

  private static IllegalArgumentException noTime(final int valueClass) {
    return new IllegalArgumentException("Value class " + valueClass + " is no time");
  }

  /** @param day since 0000-03-01 */
  private static int writeDate(final long day, final byte[] target, final int offset) {
    if (!isDay(day)) {
      return 0;
    }
    final long date = MonthTable.digitsOfDay(day);
    LONG_LE.set(target, offset + 2, endOfDate(date));
    LONG_LE.set(target, offset, yearAndMonth(date));
    return DATE_LENGTH;
  }

  /**
   * The three forms with seconds differ in two bytes. They are one method, so that there is less for the compiler to put
   * where a time is read.
   *
   * @param second since 0000-03-01
   */
  private static int writeSeconds(final long second, final int timeClass, final byte[] target, final int offset) {
    if (!isSecond(second)) {
      return 0;
    }
    final long day = dayOfSecond(second);
    final long date = MonthTable.digitsOfDay(day);
    final long time = MonthTable.digits(clock(second - day * SECONDS_PER_DAY));
    LONG_LE.set(target, offset, yearAndMonth(date));
    LONG_LE.set(target, offset + 8, dayToMinute(date, time, separator(timeClass)));
    final int length;
    final int end;
    if (timeClass == ValueClass.TIME_Z) {
      length = SECONDS_Z_LENGTH;
      end = secondZ(time);
    } else {
      length = SECONDS_LENGTH;
      end = minuteToSecond(time);
    }
    INT_LE.set(target, offset + length - Integer.BYTES, end);
    return length;
  }

  private static char separator(final int timeClass) {
    return timeClass == ValueClass.TIME_SPACE
        ? ' '
        : 'T';
  }

  private static int writeMillis(final long number, final byte[] target, final int offset) {
    final long day = number >> MILLIS_BITS;
    final long millisOfDay = number & MILLIS_MASK;
    if (!isDay(day) || millisOfDay >= MILLIS_PER_DAY) {
      return 0;
    }
    final long date = MonthTable.digitsOfDay(day);
    final long secondOfDay = secondOfMillis(millisOfDay);
    final long millis = millisOfDay - secondOfDay * 1_000;
    final long hundredths = hundredths(millis);
    final long time = MonthTable.digits(clock(secondOfDay) | hundredths << 48);
    LONG_LE.set(target, offset + 16, secondToZ(time, millis - 10 * hundredths));
    LONG_LE.set(target, offset + 8, dayToMinute(date, time, 'T'));
    LONG_LE.set(target, offset, yearAndMonth(date));
    return MAX_LENGTH;
  }

  private static long dayOfSecond(final long second) {
    return (second >>> 7) * DAYS_PER_128_SECONDS >>> DAYS_SHIFT;
  }

  private static long secondOfMillis(final long millisOfDay) {
    return millisOfDay * THOUSANDTH >>> THOUSANDTH_SHIFT;
  }

  private static long hundredths(final long millis) {
    return millis * 6_554 >>> 16; // a tenth of a number below 1,000
  }

  /** Hour, minute and second, 16 bits each. */
  private static long clock(final long secondOfDay) {
    final long minuteOfDay = secondOfDay * SIXTIETH >>> SIXTIETH_SHIFT;
    final long hour = minuteOfDay * SIXTIETH >>> SIXTIETH_SHIFT;
    return hour | minuteOfDay - 60 * hour << 16 | secondOfDay - 60 * minuteOfDay << 32;
  }

  /** {@code "YYYY-MM-"} */
  private static long yearAndMonth(final long date) {
    return date & 0xFFFF_FFFFL | (long) '-' << 32 | (date >>> 32 & TWO_BYTES) << 40 | (long) '-' << 56;
  }

  /** {@code "YY-MM-DD"}, the last eight bytes of a date. */
  private static long endOfDate(final long date) {
    return date >>> 16 & TWO_BYTES | (long) '-' << 16 | (date >>> 32 & TWO_BYTES) << 24 | (long) '-' << 40
        | date >>> 48 << 48;
  }

  /** {@code "DDThh:mm"} */
  private static long dayToMinute(final long date, final long time, final char separator) {
    return date >>> 48 | (long) separator << 16 | (time & TWO_BYTES) << 24 | (long) ':' << 40
        | (time >>> 16 & TWO_BYTES) << 48;
  }

  /** {@code ":ssZ"} */
  private static int secondZ(final long time) {
    return (int) (':' | (time >>> 32 & TWO_BYTES) << 8 | (long) 'Z' << 24);
  }

  /** {@code "m:ss"}: the last digit of the minute once more, so that the four bytes end with the text. */
  private static int minuteToSecond(final long time) {
    return (int) (time >>> 24 & 0xFF | (long) ':' << 8 | (time >>> 32 & TWO_BYTES) << 16);
  }

  /** {@code ":ss.fffZ"}, whose first two digits behind the point are the last ones of {@code time}. */
  private static long secondToZ(final long time, final long thousandths) {
    return ':' | (time >>> 32 & TWO_BYTES) << 8 | (long) '.' << 24 | time >>> 48 << 32
        | ('0' + thousandths) << 48 | (long) 'Z' << 56;
  }
}
