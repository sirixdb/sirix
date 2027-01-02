/*
 * Copyright (c) 2027, SirixDB. All rights reserved.
 */
package io.sirix.index.projection;

import java.nio.charset.StandardCharsets;

/**
 * Reads the number of an untyped XML text from its UTF-8 bytes (TXN-916, item 4). The common short
 * forms need neither a string nor an exception; only a text with many digits or a large exponent
 * goes through {@link Double#parseDouble}. An instance belongs to one thread and is used again for
 * every cell.
 */
final class XmlNumberText {

  /** Digits that a double always gives back. */
  private static final int EXACT_DIGITS = 15;

  /** Largest magnitude up to which every integer is a double. */
  static final double MAX_EXACT_INTEGER = 0x1p53;

  /** Powers of ten that are exact doubles; one division or multiplication by them rounds once. */
  private static final double[] POWERS_OF_TEN = {1e0, 1e1, 1e2, 1e3, 1e4, 1e5, 1e6, 1e7, 1e8, 1e9, 1e10, 1e11, 1e12,
      1e13, 1e14, 1e15, 1e16, 1e17, 1e18, 1e19, 1e20, 1e21, 1e22};

  /** Any exponent beyond this is past the range of a double, whatever the digits. */
  private static final int EXPONENT_LIMIT = 1 << 20;

  private double value;
  private boolean exactInteger;
  private boolean plainInteger;
  private boolean plainDouble;

  /** The {@code xs:double} that the last text casts to. */
  double value() {
    return value;
  }

  /** Whether the last text is exactly the decimal digits of its integral value. */
  boolean isPlainInteger() {
    return plainInteger;
  }

  /** Whether the last text can be rebuilt from the double alone (FMT-312). */
  boolean isPlainDouble() {
    return plainDouble;
  }

  /**
   * Whether the number of the last text is an integer that a long column may hold. It is the number
   * that the digits denote, not the double next to it: {@code 9007199254740993} is above the limit
   * although it casts to the limit.
   */
  boolean isExactInteger() {
    return exactInteger;
  }

  /**
   * Negative zero is equal to zero but is neither ordered nor printed like it, so no column holds it.
   */
  boolean isNegativeZero() {
    return value == 0 && 1 / value < 0;
  }

  /**
   * Read a number.
   *
   * @return {@code false} when the text is not a number or not a finite one
   */
  boolean read(final byte[] utf8, final int length) {
    int start = 0;
    int end = length;
    while (start < end && isSpace(utf8[start])) {
      start++;
    }
    while (end > start && isSpace(utf8[end - 1])) {
      end--;
    }
    int at = start;
    final boolean signed = at < end && (utf8[at] == '-' || utf8[at] == '+');
    final boolean negative = signed && utf8[at] == '-';
    if (signed) {
      at++;
    }
    final int firstDigit = at;
    long mantissa = 0;
    int significant = 0;
    int zerosAtEnd = 0;
    int lastNonZero = 0;
    while (at < end && isDigit(utf8[at])) {
      final int digit = utf8[at++] - '0';
      if (digit != 0) {
        lastNonZero = digit;
        zerosAtEnd = 0;
      } else {
        zerosAtEnd++;
      }
      if (significant != 0 || digit != 0) {
        significant++;
      }
      if (significant <= EXACT_DIGITS) {
        mantissa = mantissa * 10 + digit;
      }
    }
    final int integerDigits = at - firstDigit;
    int fractionDigits = 0;
    final boolean point = at < end && utf8[at] == '.';
    if (point) {
      at++;
      while (at < end && isDigit(utf8[at])) {
        final int digit = utf8[at++] - '0';
        fractionDigits++;
        if (digit != 0) {
          lastNonZero = digit;
          zerosAtEnd = 0;
        } else {
          zerosAtEnd++;
        }
        if (significant != 0 || digit != 0) {
          significant++;
        }
        if (significant <= EXACT_DIGITS) {
          mantissa = mantissa * 10 + digit;
        }
      }
    }
    if (integerDigits + fractionDigits == 0) {
      return false;
    }
    final int lastDigit = at - 1;
    int exponent = 0;
    final boolean scaled = at < end && (utf8[at] == 'e' || utf8[at] == 'E');
    if (scaled) {
      at++;
      final boolean smaller = at < end && utf8[at] == '-';
      if (at < end && (utf8[at] == '-' || utf8[at] == '+')) {
        at++;
      }
      final int firstExponentDigit = at;
      while (at < end && isDigit(utf8[at])) {
        exponent = Math.min(EXPONENT_LIMIT, exponent * 10 + utf8[at++] - '0');
      }
      if (at == firstExponentDigit) {
        return false;
      }
      if (smaller) {
        exponent = -exponent;
      }
    }
    if (at != end) {
      return false;
    }
    final int power = exponent - fractionDigits;
    if (significant == 0) {
      value = negative
          ? -0.0
          : 0.0;
    } else if (significant <= EXACT_DIGITS && Math.abs(power) < POWERS_OF_TEN.length) {
      final double magnitude = power < 0
          ? mantissa / POWERS_OF_TEN[-power]
          : mantissa * POWERS_OF_TEN[power];
      value = negative
          ? -magnitude
          : magnitude;
    } else {
      value = Double.parseDouble(new String(utf8, start, end - start, StandardCharsets.US_ASCII));
      if (!Double.isFinite(value)) {
        return false;
      }
    }
    exactInteger = significant == 0
        ? !negative
        : exponent > -EXPONENT_LIMIT && power + zerosAtEnd >= 0 && isWithinExactIntegers(lastNonZero);
    final boolean plain = start == 0 && end == length && !scaled && (negative || !signed) && integerDigits > 0
        && (integerDigits == 1 || utf8[firstDigit] != '0') && !(negative && significant == 0);
    plainInteger = plain && !point;
    plainDouble = plain && significant <= EXACT_DIGITS && (!point || fractionDigits > 0 && utf8[lastDigit] != '0');
    return true;
  }

  /**
   * Whether an integer, the last one read, is at most 2^53 in magnitude. Two integers round to 2^53:
   * itself, whose last digit that is not zero is 2, and the next one, where it is 3.
   */
  private boolean isWithinExactIntegers(final int lastNonZero) {
    final double magnitude = Math.abs(value);
    return magnitude < MAX_EXACT_INTEGER || magnitude == MAX_EXACT_INTEGER && lastNonZero == 2;
  }

  private static boolean isDigit(final byte character) {
    return character >= '0' && character <= '9';
  }

  private static boolean isSpace(final byte character) {
    return character == ' ' || character == '\n' || character == '\t' || character == '\r';
  }
}
