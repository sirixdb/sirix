/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page.row;

import org.jspecify.annotations.Nullable;

import java.lang.foreign.MemorySegment;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.Map;

import static java.nio.charset.StandardCharsets.ISO_8859_1;

/**
 * One column of one page in exactly the layouts that section 7 of docs/ENCODING_GAP.md proposes: numbers in a text
 * column (7.1) and letters in bits (7.2). The bytes are those of the descriptor, the codes of the values and the
 * lane of the column, one behind the other.
 */
final class GapProposal {

  static final int NUMBERS = 1;
  static final int LETTERS = 2;

  private static final int NUMBER_BIT = 1 << 1;
  private static final int DIVISOR_BIT = 1 << 3;
  private static final int LETTER_BIT = 1 << 6;
  private static final int DICTIONARY_BIT = 1 << 7;
  private static final int MOST_ENTRIES = 1_023;
  private static final byte TAG_DECIMAL = 5;
  private static final int SPARE = 16;

  private GapProposal() {}

  /** The shorter of the forms with and without a page dictionary, or null when the column does not fit. */
  static byte @Nullable [] encode(final byte[][] values, final int kind) {
    final byte[] own = encode(values, null, kind);
    if (own == null) {
      return null;
    }
    final Map<String, Integer> places = new LinkedHashMap<>();
    final int[] codes = new int[values.length];
    for (int i = 0; i < values.length; i++) {
      final String value = new String(values[i], ISO_8859_1);
      final Integer known = places.putIfAbsent(value, places.size());
      codes[i] = known == null
          ? places.size() - 1
          : known;
    }
    if (places.size() == values.length || places.size() > MOST_ENTRIES) {
      return own;
    }
    final byte[][] entries = new byte[places.size()][];
    for (final Map.Entry<String, Integer> place : places.entrySet()) {
      entries[place.getValue()] = place.getKey().getBytes(ISO_8859_1);
    }
    final byte[] shared = encode(entries, codes, kind);
    return shared != null && shared.length < own.length
        ? shared
        : own;
  }

  static byte[][] decode(final byte[] stored, final int count) {
    final GapColumn.Bits in = new GapColumn.Bits(stored);
    final int descriptor = (int) in.get(16);
    final int width = descriptor >>> 8 & 127;
    final boolean dictionary = (descriptor & DICTIONARY_BIT) != 0;
    int entries = count;
    final int[] codes = new int[count];
    if (dictionary) {
      entries = (int) in.get(16);
      final int bits = GapColumn.width(entries - 1L);
      for (int i = 0; i < count; i++) {
        codes[i] = (int) in.get(bits);
      }
      in.align();
    }
    final byte[][] values = (descriptor & NUMBER_BIT) != 0
        ? numbersOf(in, descriptor, width, entries)
        : lettersOf(in, stored, entries);
    if (!dictionary) {
      return values;
    }
    final byte[][] all = new byte[count][];
    for (int i = 0; i < count; i++) {
      all[i] = values[codes[i]];
    }
    return all;
  }

  private static byte @Nullable [] encode(final byte[][] values, final int @Nullable [] codes, final int kind) {
    return kind == NUMBERS
        ? numbers(values, codes)
        : letters(values, codes);
  }

  private static void putCodes(final GapColumn.Bits out, final int @Nullable [] codes, final int entries) {
    if (codes != null) {
      out.put(entries, 16);
      final int bits = GapColumn.width(entries - 1L);
      for (final int code : codes) {
        out.put(code, bits);
      }
      out.align();
    }
  }

  // ---- 7.1

  private static byte @Nullable [] numbers(final byte[][] values, final int @Nullable [] codes) {
    final boolean decimal = values[0].length > 0 && values[0][0] == TAG_DECIMAL;
    final long[] numbers = new long[values.length];
    final int[] scales = new int[values.length];
    int largestScale = 0;
    int smallestScale = 127;
    for (int i = 0; i < values.length; i++) {
      if (decimal) {
        final byte[] value = values[i];
        final int size = value.length < 3 || value[0] != TAG_DECIMAL
            ? 0
            : value[1];
        // One byte of length, up to eight of the number, one of the scale in zigzag form.
        if (size < 1 || size > Long.BYTES || value.length != size + 3 || value[size + 2] < 0 || (value[size + 2] & 1) != 0) {
          return null;
        }
        long number = value[2];
        for (int k = 1; k < size; k++) {
          number = number << 8 | value[2 + k] & 0xFF;
        }
        numbers[i] = number;
        scales[i] = value[size + 2] >>> 1;
        if (!Arrays.equals(decimal(number, scales[i]), value)) {
          return null;
        }
      } else {
        final Long number = GapColumn.wholeNumber(values[i]);
        if (number == null) {
          return null;
        }
        numbers[i] = number;
      }
      largestScale = Math.max(largestScale, scales[i]);
      smallestScale = Math.min(smallestScale, scales[i]);
    }
    long base = Long.MAX_VALUE;
    long most = Long.MIN_VALUE;
    for (final long number : numbers) {
      base = Math.min(base, number);
      most = Math.max(most, number);
    }
    long divisor = 0;
    for (final long number : numbers) {
      divisor = gcd(number - base, divisor);
    }
    final long difference = most - base;
    final boolean divided = difference > 0 && divisor >= 2 && divisor < 1 << 27
        && (long) (GapColumn.width(difference) - GapColumn.width(difference / divisor)) * numbers.length > 40;
    final long by = divided
        ? divisor
        : 1;
    final int scaleBits = GapColumn.width((long) largestScale - smallestScale);
    final int numberBits = GapColumn.width(difference < 0
        ? difference
        : difference / by);
    if (numberBits + scaleBits > Long.SIZE) {
      return null;
    }
    final int width = numberBits + scaleBits;
    final int size = RowPageLayout.sizeCode(base);
    final GapColumn.Bits out = new GapColumn.Bits(new byte[64]);
    out.put(NUMBER_BIT | (divided
        ? DIVISOR_BIT
        : 0) | size << 4 | (codes == null
            ? 0
            : DICTIONARY_BIT) | width << 8 | (decimal
                ? 1 << 15
                : 0),
        16);
    putCodes(out, codes, values.length);
    if (decimal) {
      out.put(largestScale, 8);
      out.put(scaleBits, 8);
    }
    out.put(base, 8 << size);
    if (divided) {
      out.put(divisor, 32);
    }
    for (int i = 0; i < numbers.length; i++) {
      out.put((long) largestScale - scales[i], scaleBits);
      out.put(by == 1
          ? numbers[i] - base
          : (numbers[i] - base) / by, numberBits);
    }
    return out.done();
  }

  /** In the page the class says whether the column has decimals; here the free bit 15 does. */
  private static byte[][] numbersOf(final GapColumn.Bits in, final int descriptor, final int width, final int count) {
    final boolean decimal = descriptor >>> 15 != 0;
    final int largestScale = decimal
        ? (int) in.get(8)
        : 0;
    final int scaleBits = decimal
        ? (int) in.get(8)
        : 0;
    final int bits = 8 << (descriptor >>> 4 & 3);
    final long base = in.get(bits) << Long.SIZE - bits >> Long.SIZE - bits;
    final long by = (descriptor & DIVISOR_BIT) != 0
        ? in.get(32)
        : 1;
    final byte[][] values = new byte[count][];
    for (int i = 0; i < count; i++) {
      final int scale = largestScale - (int) in.get(scaleBits);
      final long number = in.get(width - scaleBits) * by + base;
      values[i] = decimal
          ? decimal(number, scale)
          : Long.toString(number).getBytes(ISO_8859_1);
    }
    return values;
  }

  private static byte[] decimal(final long number, final int scale) {
    int size = Long.BYTES;
    while (size > 1 && number << 8 * (Long.BYTES - size + 1) >> 8 * (Long.BYTES - size + 1) == number) {
      size--;
    }
    final byte[] value = new byte[size + 3];
    value[0] = TAG_DECIMAL;
    value[1] = (byte) size;
    for (int k = 0; k < size; k++) {
      value[2 + k] = (byte) (number >>> 8 * (size - 1 - k));
    }
    value[size + 2] = (byte) (scale << 1);
    return value;
  }

  private static long gcd(final long a, final long b) {
    return b == 0
        ? a
        : gcd(b, Long.remainderUnsigned(a, b));
  }

  // ---- 7.2

  private static byte @Nullable [] letters(final byte[][] texts, final int @Nullable [] codes) {
    final int length = texts[0].length;
    if (length < Long.BYTES || length > 0xFFFF) {
      return null;
    }
    final byte[] all = new byte[length * texts.length + SPARE];
    final int[] starts = new int[texts.length + 1];
    for (int i = 0; i < texts.length; i++) {
      if (texts[i].length != length) {
        return null;
      }
      System.arraycopy(texts[i], 0, all, starts[i], length);
      starts[i + 1] = starts[i] + length;
    }
    final GapWrites writes = new GapWrites();
    if (!writes.fits(all, starts, texts.length) || writes.common > 255) {
      return null;
    }
    final GapColumn.Bits out = new GapColumn.Bits(new byte[64]);
    out.put(LETTER_BIT | (codes == null
        ? 0
        : DICTIONARY_BIT), 16);
    putCodes(out, codes, texts.length);
    out.put(length, 16);
    out.put(writes.common, 8);
    for (int i = 0; i < writes.common; i++) {
      out.put(texts[0][i], 8);
    }
    final int runs = (int) out.at;
    out.put(0, 8);
    int count = 0;
    for (int letter = 0; letter < 128; letter++) {
      if (has(writes, letter) && (letter == 0 || !has(writes, letter - 1))) {
        int last = letter;
        while (last < 127 && has(writes, last + 1)) {
          last++;
        }
        out.put(letter, 8);
        out.put(last, 8);
        count++;
      }
    }
    final int head = (int) (out.at >>> 3);
    final byte[] stored = Arrays.copyOf(out.done(), head + all.length);
    stored[runs >>> 3] = (byte) count;
    final byte[] lane = new byte[all.length];
    final int bytes = writes.pack(all, starts, texts.length, lane);
    System.arraycopy(lane, 0, stored, head, bytes);
    return Arrays.copyOf(stored, head + bytes);
  }

  private static boolean has(final GapWrites writes, final int letter) {
    return ((letter < 64
        ? writes.low
        : writes.high) >>> letter & 1) != 0;
  }

  /** Reads with both kernels that section 4 counts. */
  private static byte[][] lettersOf(final GapColumn.Bits in, final byte[] stored, final int count) {
    final int length = (int) in.get(16);
    final byte[] common = new byte[(int) in.get(8)];
    for (int i = 0; i < common.length; i++) {
      common[i] = (byte) in.get(8);
    }
    final byte[] alphabet = new byte[128];
    int size = 0;
    for (int runs = (int) in.get(8); runs > 0; runs--) {
      final int first = (int) in.get(8);
      final int last = (int) in.get(8);
      for (int letter = first; letter <= last; letter++) {
        alphabet[size++] = (byte) letter;
      }
    }
    final GapReads.Letters letters = new GapReads.Letters(Arrays.copyOf(alphabet, size));
    final MemorySegment page = MemorySegment.ofArray(Arrays.copyOf(stored, stored.length + SPARE));
    final byte[][] texts = new byte[count][];
    for (int i = 0; i < count; i++) {
      texts[i] = GapReads.ofOneLengthWide(page, in.at >>> 3, i, letters, common, length);
      if (!Arrays.equals(texts[i], GapReads.ofOneLength(page, in.at >>> 3, i, letters, common, length))) {
        throw new IllegalStateException("the two kernels read other texts");
      }
    }
    return texts;
  }
}
