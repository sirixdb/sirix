/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page.row;

import java.lang.foreign.MemorySegment;
import java.lang.foreign.ValueLayout;
import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;
import java.math.BigDecimal;
import java.nio.ByteOrder;
import java.util.Arrays;

/**
 * Reads of one value from a column in the forms of {@link GapColumn}, written as a read of the product would be: from
 * the memory of the page, one pass, straight into the array that the caller gets. {@link GapCosts} counts them.
 */
final class GapReads {

  static final ValueLayout.OfLong WORD = ValueLayout.JAVA_LONG_UNALIGNED.withOrder(ByteOrder.LITTLE_ENDIAN);
  private static final VarHandle LONG = MethodHandles.byteArrayViewVarHandle(long[].class, ByteOrder.LITTLE_ENDIAN);
  private static final long BYTES = 0x0101_0101_0101_0101L;
  private static final long HIGH = 0x8080_8080_8080_8080L;
  private GapReads() {}

  /** Up to 56 bits. */
  static long bits(final MemorySegment page, final long bit, final int width) {
    return page.get(WORD, bit >>> 3) >>> (bit & 7) & (1L << width) - 1;
  }

  /**
   * An alphabet as the runs of its letters: code {@code c} is the letter {@code c + first}, and at each start of a
   * further run the distance grows by a step. Base32 has two runs, base64 has five.
   */
  static final class Letters {
    final int width;
    private final long halves;
    private final long quarters;
    private final long eighths;
    final long first;
    final int runs;
    final long[] start = new long[7];
    final long[] step = new long[7];

    Letters(final byte[] letters) {
      width = GapColumn.width(letters.length - 1L);
      halves = (1L << 4 * width) - 1;
      quarters = 0x0000_0001_0000_0001L * ((1L << 2 * width) - 1);
      eighths = 0x0001_0001_0001_0001L * ((1L << width) - 1);
      first = BYTES * letters[0];
      int count = 0;
      for (int i = 1; i < letters.length; i++) {
        if (letters[i] != letters[i - 1] + 1) {
          if (count == start.length) {
            throw new IllegalArgumentException("more runs than a read adds up");
          }
          // A code is below 64, so the high bit of its byte is set exactly from this code on.
          start[count] = BYTES * (0x80 - i);
          step[count++] = letters[i] - letters[i - 1] - 1;
        }
      }
      runs = count;
    }

    /** Eight letters for eight codes. */
    long of(final long packed) {
      // Three steps of halves spread the codes over the bytes on every processor; Long.expand is one on some.
      long codes = packed & halves | (packed >>> 4 * width & halves) << 32;
      codes = codes & quarters | (codes >>> 2 * width & quarters) << 16;
      codes = codes & eighths | (codes >>> width & eighths) << 8;
      long letters = codes + first;
      for (int run = 0; run < runs; run++) {
        // The bytes that are behind this start have 1, and a step is below 128, so nothing leaves a byte.
        letters += ((codes + start[run] & HIGH) >>> 7) * step[run];
      }
      return letters;
    }
  }

  /** The letters from {@code bit} on into {@code target[from, to)}. */
  static void letters(final MemorySegment page, final long bit, final Letters letters, final byte[] target,
      final int from, final int to) {
    final int perEight = letters.width << 3;
    long at = bit;
    int out = from;
    if (letters.runs <= 1) {
      // Digits, hexadecimal numbers and base32: all fields in registers.
      final int half = perEight >>> 1;
      final int quarter = half >>> 1;
      final int width = quarter >>> 1;
      final long halves = letters.halves;
      final long quarters = letters.quarters;
      final long eighths = letters.eighths;
      final long start = letters.start[0];
      final long step = letters.step[0];
      final long first = letters.first;
      for (; out <= to - Long.BYTES; out += Long.BYTES, at += perEight) {
        final long packed = page.get(WORD, at >>> 3) >>> (at & 7);
        long codes = packed & halves | (packed >>> half & halves) << 32;
        codes = codes & quarters | (codes >>> quarter & quarters) << 16;
        codes = codes & eighths | (codes >>> width & eighths) << 8;
        LONG.set(target, out, codes + first + ((codes + start & HIGH) >>> 7) * step);
      }
    }
    for (; out + Long.BYTES <= to; out += Long.BYTES, at += perEight) {
      LONG.set(target, out, letters.of(page.get(WORD, at >>> 3) >>> (at & 7)));
    }
    if (out < to) {
      long rest = letters.of(bits(page, at, letters.width * (to - out)));
      for (; out < to; rest >>>= Byte.SIZE) {
        target[out++] = (byte) rest;
      }
    }
  }

  /** A text of a column whose texts have one length, a common start and letters behind it. */
  static byte[] ofOneLength(final MemorySegment page, final long lane, final int rank, final Letters letters,
      final byte[] common, final int length) {
    final byte[] text = new byte[length];
    System.arraycopy(common, 0, text, 0, common.length);
    final int packed = length - common.length;
    letters(page, lane + (long) rank * packed * letters.width, letters, text, common.length, length);
    return text;
  }

  /** Whether that text is the one whose coded letters are {@code expected}; nothing is decoded. */
  static boolean isCoded(final MemorySegment page, final long lane, final int rank, final long[] expected,
      final int bits) {
    long at = lane + (long) rank * bits;
    int left = bits;
    for (int i = 0; left > 0; i++, at += 56, left -= 56) {
      if (bits(page, at, Math.min(56, left)) != expected[i]) {
        return false;
      }
    }
    return true;
  }

  /** The digits of a whole number, as they are written. */
  static byte[] digits(final long number) {
    if (number == Long.MIN_VALUE) {
      return Arrays.copyOf(new byte[] {'-', '9', '2', '2', '3', '3', '7', '2', '0', '3', '6', '8', '5', '4', '7', '7',
          '5', '8', '0', '8'}, 20);
    }
    final int sign = (int) (number >>> 63);
    long left = Math.abs(number);
    final int guess = (Long.SIZE - Long.numberOfLeadingZeros(left | 1)) * 1233 >>> 12;
    final int digits = Math.max(1, guess + (guess < POWERS.length && left >= POWERS[guess] ? 1 : 0));
    final byte[] text = new byte[sign + digits];
    int at = text.length;
    while (at - sign >= Long.BYTES) {
      final long next = left / 100_000_000;
      at -= Long.BYTES;
      LONG.set(text, at, eightDigits(left - next * 100_000_000));
      left = next;
    }
    if (at > sign) {
      long rest = eightDigits(left);
      for (int i = at - 1; i >= sign; i--, rest <<= Byte.SIZE) {
        text[i] = (byte) (rest >>> 56);
      }
    }
    if (sign != 0) {
      text[0] = '-';
    }
    return text;
  }

  /** The digits of a number below 100,000,000, the first of them in the lowest byte. */
  private static long eightDigits(final long number) {
    final long four = number / 10_000;
    long digits = four | number - four * 10_000 << 32;
    // 10,486 / 2^20 is a hundredth for numbers below 10,000, and 103 / 2^10 a tenth for numbers below 100.
    long tens = (digits * 10_486 >>> 20) & 0x0000_007F_0000_007FL;
    digits = tens | digits - tens * 100 << 16;
    tens = (digits * 103 >>> 10) & 0x000F_000F_000F_000FL;
    return (tens | digits - tens * 10 << 8) + 0x3030_3030_3030_3030L;
  }

  private static final long[] POWERS = new long[19];

  static {
    long power = 1;
    for (int i = 0; i < POWERS.length; i++, power *= 10) {
      POWERS[i] = power;
    }
  }

  /** A decimal of a column with one scale. */
  static BigDecimal decimal(final MemorySegment page, final long lane, final int rank, final int width,
      final long smallest, final int scale) {
    return BigDecimal.valueOf(smallest + bits(page, lane + (long) rank * width, width), scale);
  }

  /**
   * A text of symbols. Its decoded length stands in front of it in the lane of the starts.
   *
   * @param length the length of the text
   */
  static byte[] ofSymbols(final MemorySegment page, final long from, final int coded, final int length,
      final long[] symbols, final byte[] lengths) {
    final byte[] text = new byte[length];
    long in = from;
    final long end = from + coded;
    int out = 0;
    final int last = length - Long.BYTES;
    // Eight codes with one read of the page as long as none of them is an escape and all symbols fit, and then four.
    while (in + Long.BYTES <= end && out <= length - 32) {
      long codes = page.get(WORD, in);
      if ((~codes - BYTES & codes & HIGH) != 0) {
        break;
      }
      final int pairs = out <= length - 64
          ? 4
          : 2;
      for (int i = 0; i < pairs; i++, codes >>>= 16) {
        final int one = (int) codes & 0xFF;
        LONG.set(text, out, symbols[one]);
        out += lengths[one];
        final int two = (int) (codes >>> 8) & 0xFF;
        LONG.set(text, out, symbols[two]);
        out += lengths[two];
      }
      in += 2L * pairs;
    }
    while (in < end && out <= last) {
      final int code = page.get(ValueLayout.JAVA_BYTE, in++) & 0xFF;
      if (code == 255) {
        text[out++] = page.get(ValueLayout.JAVA_BYTE, in++);
      } else {
        LONG.set(text, out, symbols[code]);
        out += lengths[code];
      }
    }
    while (in < end) {
      final int code = page.get(ValueLayout.JAVA_BYTE, in++) & 0xFF;
      if (code == 255) {
        text[out++] = page.get(ValueLayout.JAVA_BYTE, in++);
      } else {
        long symbol = symbols[code];
        for (int i = lengths[code]; i > 0; i--, symbol >>>= Byte.SIZE) {
          text[out++] = (byte) symbol;
        }
      }
    }
    if (out != length) {
      throw new IllegalStateException("Damaged page: a coded text has " + out + " bytes instead of " + length);
    }
    return text;
  }
}
