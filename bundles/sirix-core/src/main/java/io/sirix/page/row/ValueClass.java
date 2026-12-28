/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page.row;

import io.sirix.page.FormatReservations;

/**
 * The value classes of a record in a shape (FMT-263). A class says how a value is stored in a row
 * page; it is one byte of a shape and appears nowhere on the page.
 */
public final class ValueClass {

  /** The record has no value. Never stored: a kind says by itself whether it has one. */
  public static final int NONE = 0;
  /** A number of tag {@code Integer}. */
  public static final int INTEGER = 1;
  /** A boolean, 0 or 1. */
  public static final int BOOLEAN = 2;
  /** A text, as its bytes. */
  public static final int TEXT = 3;
  /** The text {@code YYYY-MM-DD}, as days since 1970-01-01. */
  public static final int DATE = 4;
  /** The text {@code YYYY-MM-DDThh:mm:ss}, as seconds since 1970-01-01T00:00:00. */
  public static final int TIME_T = 5;
  /** The text {@code YYYY-MM-DD hh:mm:ss}, as seconds since 1970-01-01T00:00:00. */
  public static final int TIME_SPACE = 6;
  /** The text {@code YYYY-MM-DDThh:mm:ssZ}, as seconds since 1970-01-01T00:00:00. */
  public static final int TIME_Z = 7;
  /** A number of tag {@code Long}. */
  public static final int LONG = 8;
  /** Any other number, as its tag and body. */
  public static final int NUMBER_BYTES = 9;
  /** A text that is in the overflow page of its record. */
  public static final int OVERFLOW_TEXT = 10;
  /** A number of tag {@code Double}, as its eight bytes. */
  public static final int DOUBLE = 11;
  /** The text {@code YYYY-MM-DDThh:mm:ss.fffZ}, as a day and a millisecond of the day. */
  public static final int TIME_MILLIS = 12;
  /** A number that is in the overflow page of its record. */
  public static final int OVERFLOW_NUMBER = 13;

  /** The largest class of this version. */
  static final int LAST = OVERFLOW_NUMBER;

  private static final int TEXT_COLUMNS = 1 << TEXT | 1 << NUMBER_BYTES;
  private static final int OVERFLOWS = 1 << OVERFLOW_TEXT | 1 << OVERFLOW_NUMBER;
  private static final int TIMES = 1 << DATE | 1 << TIME_T | 1 << TIME_SPACE | 1 << TIME_Z | 1 << TIME_MILLIS;

  private ValueClass() {}

  /** Whether the values are byte sequences: a text column. */
  public static boolean isBytes(final int valueClass) {
    return (TEXT_COLUMNS >>> valueClass & 1) != 0;
  }

  /** Whether the value is in an overflow page, so that the row page has no column for it. */
  public static boolean isOverflow(final int valueClass) {
    return (OVERFLOWS >>> valueClass & 1) != 0;
  }

  /** Whether the value is a text that is stored as a number. */
  public static boolean isTime(final int valueClass) {
    return (TIMES >>> valueClass & 1) != 0;
  }

  /**
   * Refuse a class that this version does not know.
   *
   * @param valueClass the class as read, unsigned
   * @return the class
   * @throws IllegalStateException naming the reservation of the class, if it has one
   */
  static int requireKnown(final int valueClass) {
    if (valueClass < INTEGER || valueClass > LAST) {
      throw new IllegalStateException(FormatReservations.refusedValueClassMessage(valueClass));
    }
    return valueClass;
  }
}
