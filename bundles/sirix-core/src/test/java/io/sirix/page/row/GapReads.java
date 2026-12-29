/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page.row;

import jdk.incubator.vector.ByteVector;
import jdk.incubator.vector.LongVector;
import jdk.incubator.vector.ShortVector;
import jdk.incubator.vector.VectorOperators;
import jdk.incubator.vector.VectorSpecies;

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
  // 128 bits on every machine, so the same instructions run everywhere.
  private static final VectorSpecies<Byte> BYTE_16 = ByteVector.SPECIES_128;
  private static final VectorSpecies<Short> SHORT_8 = ShortVector.SPECIES_128;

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
    // For sixteen letters at a time: the two bytes that hold a code, and the factor that brings it to their upper end.
    private final byte[] even = new byte[16];
    private final byte[] odd = new byte[16];
    private final short[] evenUp = new short[8];
    private final short[] oddUp = new short[8];

    Letters(final byte[] letters) {
      width = Math.max(1, GapColumn.width(letters.length - 1L));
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
      for (int i = 0; i < 8; i++) {
        lane(2 * i * width, i, even, evenUp);
        lane((2 * i + 1) * width, i, odd, oddUp);
      }
    }

    private void lane(final int bit, final int lane, final byte[] bytes, final short[] up) {
      bytes[2 * lane] = (byte) (bit >>> 3);
      bytes[2 * lane + 1] = (byte) ((bit >>> 3) + 1);
      up[lane] = (short) (1 << 16 - width - (bit & 7));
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

  /** The bytes that so many letters take; each text starts at a whole byte, and so do every eight of its letters. */
  static int packedBytes(final int letters, final int width) {
    return letters * width + 7 >>> 3;
  }

  /**
   * The same text as {@link #ofOneLength}, sixteen letters at a time and straight from the page into the result.
   *
   * <p>
   * The memory of the page is readable for sixteen bytes behind the lane, and the text has eight bytes or more.
   */
  static byte[] ofOneLengthWide(final MemorySegment page, final long lane, final int rank, final Letters letters,
      final byte[] common, final int length) {
    final byte[] text = new byte[length];
    final int width = letters.width;
    final int from = common.length;
    long in = lane + (long) rank * packedBytes(length - from, width);
    final ByteVector even = ByteVector.fromArray(BYTE_16, letters.even, 0);
    final ByteVector odd = ByteVector.fromArray(BYTE_16, letters.odd, 0);
    final ShortVector evenUp = ShortVector.fromArray(SHORT_8, letters.evenUp, 0);
    final ShortVector oddUp = ShortVector.fromArray(SHORT_8, letters.oddUp, 0);
    final int down = 16 - width;
    final byte first = (byte) letters.first;
    final byte start = letters.runs == 0 ? 127 : (byte) (0x80 - (letters.start[0] & 0xFF));
    final byte step = (byte) letters.step[0];
    int out = from;
    while (out < length) {
      final ByteVector packed = ByteVector.fromMemorySegment(BYTE_16, page, in, ByteOrder.LITTLE_ENDIAN);
      final ShortVector evens =
          even.selectFrom(packed).reinterpretAsShorts().mul(evenUp).lanewise(VectorOperators.LSHR, down);
      final ShortVector odds = odd.selectFrom(packed)
                                  .reinterpretAsShorts()
                                  .mul(oddUp)
                                  .lanewise(VectorOperators.LSHR, down)
                                  .lanewise(VectorOperators.LSHL, 8);
      final ByteVector codes = evens.lanewise(VectorOperators.OR, odds).reinterpretAsBytes();
      ByteVector sixteen = codes.add(first);
      sixteen = sixteen.add(step, codes.compare(VectorOperators.GE, start));
      for (int run = 1; run < letters.runs; run++) {
        sixteen = sixteen.add((byte) letters.step[run],
            codes.compare(VectorOperators.GE, (byte) (0x80 - (letters.start[run] & 0xFF))));
      }
      final int left = length - out;
      if (left >= 16) {
        sixteen.intoArray(text, out);
      } else {
        final LongVector two = sixteen.reinterpretAsLongs();
        final long low = two.lane(0);
        if (left > Long.BYTES) {
          LONG.set(text, out, low);
          final int kept = left - Long.BYTES << 3;
          LONG.set(text, length - Long.BYTES, low >>> kept | two.lane(1) << 64 - kept);
        } else {
          final int free = Long.BYTES - left << 3;
          LONG.set(text, length - Long.BYTES, (long) LONG.get(text, length - Long.BYTES) | low << free);
        }
      }
      out += 16;
      in += 2 * width;
    }
    for (int i = 0; i < from; i++) {
      text[i] = common[i];
    }
    return text;
  }

  /**
   * A text of a column whose texts have one length, a common start and letters behind it.
   *
   * <p>
   * The packed letters are copied into the end of the result and unpacked from its front on. Eight letters take at
   * most six bytes, so what is written never reaches what is still to be read, and the memory of the page is read once.
   *
   * @param lane the first byte of the letters of the column
   */
  static byte[] ofOneLength(final MemorySegment page, final long lane, final int rank, final Letters letters,
      final byte[] common, final int length) {
    final byte[] text = new byte[length];
    final int width = letters.width;
    final int from = common.length;
    final int bytes = packedBytes(length - from, width);
    int in = length - bytes;
    MemorySegment.copy(page, ValueLayout.JAVA_BYTE, lane + (long) rank * bytes, text, in, bytes);
    int out = from;
    if (length < Long.BYTES) {
      long packed = 0;
      for (int i = length - 1; i >= in; i--) {
        packed = packed << Byte.SIZE | text[i] & 0xFF;
      }
      put(letters.of(packed), text, out, length);
    } else {
      final int last = length - Long.BYTES;
      if (letters.runs <= 1) {
        // Digits, hexadecimal numbers and base32: all fields in registers.
        final int half = width << 2;
        final int quarter = width << 1;
        final long halves = letters.halves;
        final long quarters = letters.quarters;
        final long eighths = letters.eighths;
        final long start = letters.start[0];
        final long step = letters.step[0];
        final long first = letters.first;
        for (; in <= last; in += width, out += Long.BYTES) {
          final long packed = (long) LONG.get(text, in);
          long codes = packed & halves | (packed >>> half & halves) << 32;
          codes = codes & quarters | (codes >>> quarter & quarters) << 16;
          codes = codes & eighths | (codes >>> width & eighths) << 8;
          LONG.set(text, out, codes + first + ((codes + start & HIGH) >>> 7) * step);
        }
      } else {
        for (; in <= last; in += width, out += Long.BYTES) {
          LONG.set(text, out, letters.of((long) LONG.get(text, in)));
        }
      }
      if (in < length) {
        // The last bytes, before anything is written over them.
        long rest = (long) LONG.get(text, last) >>> (in - last << 3);
        for (; out <= last; out += Long.BYTES, rest >>>= width << 3) {
          LONG.set(text, out, letters.of(rest));
        }
        put(letters.of(rest), text, out, length);
      }
    }
    for (int i = 0; i < from; i++) {
      text[i] = common[i];
    }
    return text;
  }

  private static void put(final long letters, final byte[] text, final int from, final int to) {
    long left = letters;
    for (int i = from; i < to; i++, left >>>= Byte.SIZE) {
      text[i] = (byte) left;
    }
  }

  /** Whether that text is the one whose packed letters are {@code expected}; nothing is decoded. */
  static boolean isCoded(final MemorySegment page, final long lane, final int rank, final long[] expected,
      final int bytes) {
    long at = lane + (long) rank * bytes;
    int left = bytes;
    for (int i = 0; left > 0; i++, at += Long.BYTES, left -= Long.BYTES) {
      final long mask = left >= Long.BYTES
          ? -1L
          : (1L << (left << 3)) - 1;
      if (((page.get(WORD, at) ^ expected[i]) & mask) != 0) {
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
