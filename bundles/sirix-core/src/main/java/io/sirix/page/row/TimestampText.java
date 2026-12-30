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
      default -> number >= (FIRST_DAY - EPOCH_DAY) * SECONDS_PER_DAY
          && number < (LAST_DAY + 1 - EPOCH_DAY) * SECONDS_PER_DAY;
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

  /** The bytes of a text of the class. */
  public static int length(final int timeClass) {
    return switch (timeClass) {
      case ValueClass.DATE -> DATE_LENGTH;
      case ValueClass.TIME_T, ValueClass.TIME_SPACE -> SECONDS_LENGTH;
      case ValueClass.TIME_Z -> SECONDS_Z_LENGTH;
      case ValueClass.TIME_MILLIS -> MAX_LENGTH;
      default -> throw new IllegalArgumentException("Value class " + timeClass + " is no time");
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
    final int length = length(timeClass);
    if (!isTime(number, timeClass)) {
      throw new IllegalStateException("The number " + number + " is no time of value class " + timeClass);
    }
    Objects.checkFromIndexSize(offset, length, target.length);
    return writeChecked(number, timeClass, target, offset);
  }

  /** {@link #write} of a number that {@link #isTime} into an array that has room for its text. */
  static int writeChecked(final long number, final int timeClass, final byte[] target, final int offset) {
    switch (timeClass) {
      case ValueClass.DATE -> writeDate(number, target, offset);
      case ValueClass.TIME_MILLIS -> writeMillis(number, target, offset);
      default -> writeSeconds(number, timeClass, target, offset);
    }
    return length(timeClass);
  }

  private static void writeDate(final long number, final byte[] target, final int offset) {
    final long date = MonthTable.digitsOfDay(number + EPOCH_DAY);
    LONG_LE.set(target, offset, yearAndMonth(date));
    LONG_LE.set(target, offset + 2, date >>> 16 & TWO_BYTES | (long) '-' << 16 | (date >>> 32 & TWO_BYTES) << 24
        | (long) '-' << 40 | date >>> 48 << 48);
  }

  private static void writeSeconds(final long number, final int timeClass, final byte[] target, final int offset) {
    final long seconds = number + EPOCH_DAY * SECONDS_PER_DAY;
    final long day = seconds / SECONDS_PER_DAY;
    final long date = MonthTable.digitsOfDay(day);
    final long time = MonthTable.digits(clock((int) (seconds - day * SECONDS_PER_DAY)));
    LONG_LE.set(target, offset, yearAndMonth(date));
    LONG_LE.set(target, offset + 8, dayToMinute(date, time, timeClass == ValueClass.TIME_SPACE
        ? ' '
        : 'T'));
    if (timeClass == ValueClass.TIME_Z) {
      INT_LE.set(target, offset + 16, (int) (':' | (time >>> 32 & TWO_BYTES) << 8 | (long) 'Z' << 24));
    } else {
      // The last digit of the minute once more, so that the four bytes end with the text.
      INT_LE.set(target, offset + 15, (int) (time >>> 24 & 0xFF | (long) ':' << 8 | (time >>> 32 & TWO_BYTES) << 16));
    }
  }

  private static void writeMillis(final long number, final byte[] target, final int offset) {
    final long date = MonthTable.digitsOfDay(number >>> MILLIS_BITS);
    final int millisOfDay = (int) number & MILLIS_MASK;
    final int secondOfDay = millisOfDay / 1_000;
    final int millis = millisOfDay - secondOfDay * 1_000;
    final int hundredths = millis / 10;
    final long time = MonthTable.digits(clock(secondOfDay) | (long) hundredths << 48);
    LONG_LE.set(target, offset, yearAndMonth(date));
    LONG_LE.set(target, offset + 8, dayToMinute(date, time, 'T'));
    LONG_LE.set(target, offset + 16, ':' | (time >>> 32 & TWO_BYTES) << 8 | (long) '.' << 24 | time >>> 48 << 32
        | (long) ('0' + millis - 10 * hundredths) << 48 | (long) 'Z' << 56);
  }

  /** Hour, minute and second, 16 bits each. */
  private static long clock(final int secondOfDay) {
    final int minuteOfDay = secondOfDay / 60;
    final int hour = minuteOfDay / 60;
    return hour | (long) (minuteOfDay - 60 * hour) << 16 | (long) (secondOfDay - 60 * minuteOfDay) << 32;
  }

  /** {@code "YYYY-MM-"} */
  private static long yearAndMonth(final long date) {
    return date & 0xFFFF_FFFFL | (long) '-' << 32 | (date >>> 32 & TWO_BYTES) << 40 | (long) '-' << 56;
  }

  /** {@code "DDThh:mm"} */
  private static long dayToMinute(final long date, final long time, final char separator) {
    return date >>> 48 | (long) separator << 16 | (time & TWO_BYTES) << 24 | (long) ':' << 40
        | (time >>> 16 & TWO_BYTES) << 48;
  }
}
