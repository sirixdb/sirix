/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page.row;

/**
 * The table of months (FMT-263): every month from March of the year 0 on, one word each, with its
 * digits and its first day. A day finds its month with one multiplication and one comparison instead
 * of the divisions of the calendar. The table takes 1 MB for the process and 96 bytes for each year in
 * use in the cache; it costs no byte in a store.
 *
 * <p>
 * This class is initialized while a native image is built ({@code native-image.properties}), so that
 * no read of an image pays for it. It must therefore depend on nothing that a process configures.
 */
final class MonthTable {

  private static final int MONTHS = 120_000;
  /**
   * The table has room for every number of these bits and for the one behind it, so that the compiler sees that a month that
   * is taken with the mask, and the next one, are in the table, and checks neither. The mask changes no month.
   */
  private static final int MONTH_MASK = (1 << 17) - 1;
  private static final int LONGEST_MONTH = 31;

  /** The digits {@code YYYYMM} in the low six bytes and the low 16 bits of the first day above them. */
  private static final long[] MONTH = new long[MONTH_MASK + 2];

  /** The day of the month, counted from 0, as two digits in the highest two bytes. */
  private static final long[] DAY = new long[LONGEST_MONTH + 1];

  /**
   * 4,800 months have 146,097 days, which this factor divides by: {@code 4800 * 2^32 / 146097}.
   * {@link #LATE} days are taken off first, so that the result is the month of the day or the one
   * before it, for every day up to the end of the year 9999.
   */
  private static final long MONTHS_PER_DAY = 141_110_653L;
  private static final int LATE = 5;

  private static final long SIX_BYTES = 0xFFFF_FFFF_FFFFL;
  private static final long HIGHEST_TWO_BYTES = 0xFFFFL << 48;

  static {
    long first = 0;
    for (int i = 0; i < MONTHS; i++) {
      final int month = (i + 2) % 12 + 1;
      final int year = (i + 2) / 12;
      MONTH[i] = digits(year / 100 | (long) (year % 100) << 16 | (long) month << 32) & SIX_BYTES | first << 48;
      first += daysOfMonth(year, month);
    }
    for (int day = 0; day <= LONGEST_MONTH; day++) {
      DAY[day] = digits((long) (day + 1) << 48) & HIGHEST_TWO_BYTES;
    }
  }

  private MonthTable() {}

  /** The days of a month in the proleptic Gregorian calendar. */
  static int daysOfMonth(final int year, final int month) {
    if (month == 2) {
      return (year & 3) == 0 && (year % 100 != 0 || year % 400 == 0)
          ? 29
          : 28;
    }
    return 30 + ((month ^ (month >> 3)) & 1); // odd months up to July are long, even ones from August on
  }

  /**
   * Four numbers below 100, 16 bits each, as eight ASCII digits. The first number stands in the lowest
   * two bytes, its tens first.
   */
  static long digits(final long numbers) {
    final long tens = numbers * 103 >>> 10 & 0x000F_000F_000F_000FL; // n * 103 >> 10 is n / 10 below 100
    return (numbers << 8) - tens * 2559 + 0x3030_3030_3030_3030L; // tens + 256 * (n - 10 * tens), per number
  }

  /**
   * The eight digits {@code YYYYMMDD} of a day, the first in the lowest byte.
   *
   * @param day days since 0000-03-01, from 306 (0001-01-01) to 3,652,364 (9999-12-31)
   */
  static long digitsOfDay(final long day) {
    final int month = (int) ((day - LATE) * MONTHS_PER_DAY >>> 32) & MONTH_MASK;
    final long early = MONTH[month];
    final long late = MONTH[month + 1];
    // Of the days only 16 bits are compared: the day is less than 100 days from both months.
    final long lateHasNotBegun = (short) (day - (late >>> 48)) >> 31;
    final long found = late ^ (early ^ late) & lateHasNotBegun;
    return found & SIX_BYTES | DAY[(int) (day - (found >>> 48)) & LONGEST_MONTH];
  }
}
