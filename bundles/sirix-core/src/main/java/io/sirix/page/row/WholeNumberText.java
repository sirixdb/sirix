/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page.row;

import java.lang.foreign.MemorySegment;
import java.lang.foreign.ValueLayout;
import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;
import java.nio.ByteOrder;

/**
 * Whole numbers of 64 bits as texts in their only spelling that a row page keeps as a number (FMT-262): digits
 * without a zero in front, a minus sign for a negative one, and no other sign.
 */
final class WholeNumberText {

  /** The longest text, that of the smallest number. */
  static final int MOST_LENGTH = 20;

  private static final VarHandle LONG = MethodHandles.byteArrayViewVarHandle(long[].class, ByteOrder.LITTLE_ENDIAN);
  private static final long EIGHT_DIGITS = 100_000_000;
  private static final long ZEROS = 0x3030_3030_3030_3030L;
  /** 10 to the power of the index. */
  private static final long[] POWERS = new long[19];

  static {
    long power = 1;
    for (int i = 0; i < POWERS.length; i++, power *= 10) {
      POWERS[i] = power;
    }
  }

  private WholeNumberText() {}

  /** Whether these bytes are the text of a number. */
  static boolean isNumber(final MemorySegment texts, final long at, final int length) {
    if (length == 0 || length > MOST_LENGTH) {
      return false;
    }
    final byte front = texts.get(ValueLayout.JAVA_BYTE, at);
    final int sign = front == '-'
        ? 1
        : 0;
    final int digits = length - sign;
    if (digits == 0 || digits > POWERS.length) {
      return false;
    }
    for (int i = sign; i < length; i++) {
      final int digit = texts.get(ValueLayout.JAVA_BYTE, at + i) - '0';
      if (digit < 0 || digit > 9) {
        return false;
      }
    }
    if (texts.get(ValueLayout.JAVA_BYTE, at + sign) == '0') {
      return length == 1; // neither 007 nor -0
    }
    // Nineteen digits are below 2^64, and the smallest number has no positive one beside it.
    return digits < POWERS.length || Long.compareUnsigned(magnitude(texts, at + sign, digits), Long.MAX_VALUE) <= 0
        || sign == 1 && magnitude(texts, at + sign, digits) == Long.MIN_VALUE;
  }

  /** The number of a text that {@link #isNumber}. */
  static long parse(final MemorySegment texts, final long at, final int length) {
    return texts.get(ValueLayout.JAVA_BYTE, at) == '-'
        ? -magnitude(texts, at + 1, length - 1)
        : magnitude(texts, at, length);
  }

  private static long magnitude(final MemorySegment texts, final long at, final int digits) {
    long number = 0;
    for (int i = 0; i < digits; i++) {
      number = number * 10 + texts.get(ValueLayout.JAVA_BYTE, at + i) - '0';
    }
    return number;
  }

  /** Whether this is the text of a number. */
  static boolean isNumber(final byte[] text) {
    final int length = text.length;
    final int sign = length != 0 && text[0] == '-'
        ? 1
        : 0;
    final int digits = length - sign;
    if (digits == 0 || digits > POWERS.length) {
      return false;
    }
    for (int i = sign; i < length; i++) {
      if (text[i] < '0' || text[i] > '9') {
        return false;
      }
    }
    if (text[sign] == '0') {
      return length == 1;
    }
    final long number = parse(text);
    // Nineteen digits are below 2^64, and only the smallest number is its own opposite.
    return digits < POWERS.length || (sign == 0
        ? number >= 0
        : number < 0);
  }

  /** The number of a text that {@link #isNumber(byte[])}. */
  static long parse(final byte[] text) {
    final int sign = text[0] == '-'
        ? 1
        : 0;
    long number = 0;
    for (int i = sign; i < text.length; i++) {
      number = number * 10 + text[i] - '0';
    }
    return sign == 0
        ? number
        : -number;
  }

  /** How many bytes the text of a number has. */
  static int length(final long number) {
    final long magnitude = Math.abs(number); // that of the smallest number is right if read as unsigned
    final int sign = (int) (number >>> 63);
    if (magnitude < 0) {
      return MOST_LENGTH;
    }
    // 1233 / 4096 is the logarithm of 2: this is the number of digits or one less.
    final int digits = (Long.SIZE - Long.numberOfLeadingZeros(magnitude | 1)) * 1233 >>> 12;
    return sign + digits + (digits < POWERS.length && magnitude >= POWERS[digits]
        ? 1
        : 0) + (magnitude == 0
            ? 1
            : 0);
  }

  /**
   * Write the text of a number.
   *
   * @param length from {@link #length}
   * @param target has at least so many bytes behind {@code from}
   */
  static void write(final long number, final int length, final byte[] target, final int from) {
    long left = Math.abs(number);
    final int first = from + (int) (number >>> 63);
    int at = from + length;
    while (at - first >= Long.BYTES) {
      final long next = Long.divideUnsigned(left, EIGHT_DIGITS);
      at -= Long.BYTES;
      LONG.set(target, at, digits(left - next * EIGHT_DIGITS));
      left = next;
    }
    if (at > first) {
      long rest = digits(left);
      while (at > first) {
        target[--at] = (byte) (rest >>> 56);
        rest <<= Byte.SIZE;
      }
    }
    if (number < 0) {
      target[from] = '-';
    }
  }

  /** The eight digits of a number below 100,000,000, the first of them in the lowest byte. */
  private static long digits(final long number) {
    final long upper = number / 10_000;
    long digits = upper | number - upper * 10_000 << 32;
    // 10,486 / 2^20 is a hundredth for numbers below 10,000, and 103 / 2^10 a tenth for numbers below 100.
    long tens = (digits * 10_486 >>> 20) & 0x0000_007F_0000_007FL;
    digits = tens | digits - tens * 100 << 16;
    tens = (digits * 103 >>> 10) & 0x000F_000F_000F_000FL;
    return (tens | digits - tens * 10 << 8) + ZEROS;
  }
}
