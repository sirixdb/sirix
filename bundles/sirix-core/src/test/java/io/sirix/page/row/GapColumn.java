/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page.row;

import org.jspecify.annotations.Nullable;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.util.Arrays;
import java.util.HashMap;
import java.util.Map;

import static java.nio.charset.StandardCharsets.ISO_8859_1;

/**
 * Forms of one column of one page that a read could use in place, for the measurement of
 * docs/ENCODING_GAP.md. Each form is written and read back here. The stored form of a column starts with one byte
 * that names the form, and has everything a reader needs: what the row form keeps in its descriptor, its
 * value words and its dictionaries is all inside.
 */
final class GapColumn {

  /** Texts that are whole numbers as they are written, in as many bits as their distance from the smallest needs. */
  static final int DIGITS = 1;
  /** Texts of few different letters behind a common start and in front of a common end. */
  static final int LETTERS = 2;
  /** Texts of one length whose places have different letters each. */
  static final int TEMPLATE = 3;
  /** Decimals with one scale as whole numbers. */
  static final int DECIMALS = 4;
  /** Decimals with several scales: whole numbers of the largest one, and the scale of each. */
  static final int MIXED_DECIMALS = 5;

  private static final int DICTIONARY = 1 << 7;
  private static final int COMMON_LETTERS = 6;
  private static final String[] LETTERS_OF = {"0123456789", "0123456789abcdef", "0123456789ABCDEF",
      "abcdefghijklmnopqrstuvwxyz234567", "234567abcdefghijklmnopqrstuvwxyz",
      "-0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZ_abcdefghijklmnopqrstuvwxyz"};
  private static final byte TAG_DECIMAL = 5;

  /** Writes and reads numbers of up to 64 bits. */
  static final class Bits {
    byte[] bytes;
    long at;

    Bits(final byte[] bytes) {
      this.bytes = bytes;
    }

    void put(final long value, final int width) {
      final int end = (int) (at + width + 7 >>> 3);
      if (end > bytes.length) {
        bytes = Arrays.copyOf(bytes, Math.max(end, bytes.length << 1));
      }
      for (int i = 0; i < width; i++, at++) {
        bytes[(int) (at >>> 3)] |= (byte) ((value >>> i & 1) << (at & 7));
      }
    }

    long get(final int width) {
      long value = 0;
      for (int i = 0; i < width; i++, at++) {
        value |= (long) (bytes[(int) (at >>> 3)] >>> (at & 7) & 1) << i;
      }
      return value;
    }

    void align() {
      at = at + 7 & ~7L;
    }

    byte[] done() {
      return Arrays.copyOf(bytes, (int) (at + 7 >>> 3));
    }
  }

  private GapColumn() {}

  static int width(final long largest) {
    return Long.SIZE - Long.numberOfLeadingZeros(largest);
  }

  /** The value of a text that is the shortest way to write a whole number of 64 bits, or null. */
  static @Nullable Long wholeNumber(final byte[] text) {
    final int sign = text.length > 1 && text[0] == '-'
        ? 1
        : 0;
    final int digits = text.length - sign;
    if (digits == 0 || digits > 19 || text[sign] == '0' && text.length > 1) {
      return null;
    }
    for (int i = sign; i < text.length; i++) {
      if (text[i] < '0' || text[i] > '9') {
        return null;
      }
    }
    try {
      return Long.parseLong(new String(text, ISO_8859_1));
    } catch (final NumberFormatException tooLarge) {
      return null;
    }
  }

  /** Whole numbers: the smallest in 8 bytes or less, a width, the lane. */
  private static void putNumbers(final Bits out, final long[] numbers) {
    long smallest = Long.MAX_VALUE;
    for (final long number : numbers) {
      smallest = Math.min(smallest, number);
    }
    long largest = 0;
    for (final long number : numbers) {
      largest |= number - smallest;
    }
    final int size = RowPageLayout.sizeCode(smallest);
    final int width = width(largest);
    out.put(size, 2);
    out.put(width & 63, 6);
    out.put(width >>> 6, 1);
    out.align();
    out.put(smallest, 8 << size);
    for (final long number : numbers) {
      out.put(number - smallest, width);
    }
    out.align();
  }

  private static long[] getNumbers(final Bits in, final int count) {
    final int size = (int) in.get(2);
    final int width = (int) in.get(6) | (int) in.get(1) << 6;
    in.align();
    final int free = Long.SIZE - (8 << size);
    final long smallest = in.get(8 << size) << free >> free;
    final long[] numbers = new long[count];
    for (int i = 0; i < count; i++) {
      numbers[i] = smallest + in.get(width);
    }
    in.align();
    return numbers;
  }

  /**
   * Store the values of a column in one form.
   *
   * @return the bytes, or null if the values do not have this form
   */
  static byte @Nullable [] encode(final byte[][] values, final int form) {
    final Map<String, Integer> codes = new HashMap<>();
    final int[] code = new int[values.length];
    final byte[][] different = new byte[values.length][];
    for (int i = 0; i < values.length; i++) {
      final String key = new String(values[i], ISO_8859_1);
      final Integer known = codes.putIfAbsent(key, codes.size());
      code[i] = known == null
          ? codes.size() - 1
          : known;
      different[code[i]] = values[i];
    }
    final byte[] direct = encode(values, form, null, values.length);
    if (direct == null || codes.size() == values.length) {
      return direct;
    }
    final byte[] byCode = encode(Arrays.copyOf(different, codes.size()), form, code, codes.size());
    return byCode != null && byCode.length < direct.length
        ? byCode
        : direct;
  }

  private static byte @Nullable [] encode(final byte[][] values, final int form, final int @Nullable [] code,
      final int different) {
    final Bits out = new Bits(new byte[64]);
    out.put(form | (code == null
        ? 0
        : DICTIONARY), 8);
    if (code != null) {
      out.put(different, 16);
      for (final int one : code) {
        out.put(one, width(different - 1L));
      }
      out.align();
    }
    final boolean fits = switch (form) {
      case DIGITS -> digits(out, values);
      case LETTERS -> letters(out, values);
      case TEMPLATE -> template(out, values);
      case DECIMALS, MIXED_DECIMALS -> decimals(out, values, form == MIXED_DECIMALS);
      default -> throw new IllegalArgumentException("unknown form " + form);
    };
    return fits
        ? out.done()
        : null;
  }

  /** The values of a stored column. */
  static byte[][] decode(final byte[] stored, final int count) {
    final Bits in = new Bits(stored);
    final int head = (int) in.get(8);
    int[] code = null;
    int different = count;
    if ((head & DICTIONARY) != 0) {
      different = (int) in.get(16);
      code = new int[count];
      for (int i = 0; i < count; i++) {
        code[i] = (int) in.get(width(different - 1L));
      }
      in.align();
    }
    final byte[][] values = switch (head & ~DICTIONARY) {
      case DIGITS -> {
        final long[] numbers = getNumbers(in, different);
        final byte[][] texts = new byte[different][];
        for (int i = 0; i < different; i++) {
          texts[i] = Long.toString(numbers[i]).getBytes(ISO_8859_1);
        }
        yield texts;
      }
      case LETTERS -> lettersOf(in, different);
      case TEMPLATE -> templateOf(in, different);
      case DECIMALS -> decimalsOf(in, different, false);
      case MIXED_DECIMALS -> decimalsOf(in, different, true);
      default -> throw new IllegalStateException("Damaged column: form " + head);
    };
    if (code == null) {
      return values;
    }
    final byte[][] all = new byte[count][];
    for (int i = 0; i < count; i++) {
      all[i] = values[code[i]];
    }
    return all;
  }

  private static boolean digits(final Bits out, final byte[][] texts) {
    final long[] numbers = new long[texts.length];
    for (int i = 0; i < texts.length; i++) {
      final Long number = wholeNumber(texts[i]);
      if (number == null) {
        return false;
      }
      numbers[i] = number;
    }
    putNumbers(out, numbers);
    return true;
  }

  // ---- letters

  /** The letters of a set, at most 128 different ones below 0x80; or null. */
  private record Alphabet(int known, long low, long high, int width) {

    static @Nullable Alphabet of(final long low, final long high) {
      final int size = Long.bitCount(low) + Long.bitCount(high);
      final int width = GapColumn.width(size - 1L);
      if (width > 6) {
        return null;
      }
      for (int known = 0; known < COMMON_LETTERS; known++) {
        long l = 0;
        long h = 0;
        for (int i = 0; i < LETTERS_OF[known].length(); i++) {
          final int letter = LETTERS_OF[known].charAt(i);
          l |= letter < 64 ? 1L << letter : 0;
          h |= letter < 64 ? 0 : 1L << letter;
        }
        if ((low & ~l) == 0 && (high & ~h) == 0 && GapColumn.width(LETTERS_OF[known].length() - 1L) == width) {
          return new Alphabet(known, l, h, width);
        }
      }
      return new Alphabet(COMMON_LETTERS, low, high, width);
    }

    void put(final Bits out) {
      out.put(known, 8);
      if (known == COMMON_LETTERS) {
        out.put(low, 64);
        out.put(high, 64);
      }
    }

    static Alphabet get(final Bits in) {
      final int known = (int) in.get(8);
      if (known < COMMON_LETTERS) {
        long l = 0;
        long h = 0;
        for (int i = 0; i < LETTERS_OF[known].length(); i++) {
          final int letter = LETTERS_OF[known].charAt(i);
          l |= letter < 64 ? 1L << letter : 0;
          h |= letter < 64 ? 0 : 1L << letter;
        }
        return new Alphabet(known, l, h, GapColumn.width(LETTERS_OF[known].length() - 1L));
      }
      final long low = in.get(64);
      final long high = in.get(64);
      return new Alphabet(known, low, high, GapColumn.width(Long.bitCount(low) + Long.bitCount(high) - 1L));
    }

    /** The place of a letter among the letters in the order of their bytes. */
    int code(final int letter) {
      return letter < 64
          ? Long.bitCount(low & (1L << letter) - 1)
          : Long.bitCount(low) + Long.bitCount(high & (1L << letter) - 1);
    }

    byte[] letters() {
      final byte[] letters = new byte[Long.bitCount(low) + Long.bitCount(high)];
      int at = 0;
      for (int letter = 0; letter < 128; letter++) {
        if (((letter < 64 ? low : high) >>> letter & 1) != 0) {
          letters[at++] = (byte) letter;
        }
      }
      return letters;
    }
  }

  private static boolean letters(final Bits out, final byte[][] texts) {
    int start = texts[0].length;
    int shortest = Integer.MAX_VALUE;
    int longest = 0;
    for (final byte[] text : texts) {
      shortest = Math.min(shortest, text.length);
      longest = Math.max(longest, text.length);
      final int equal = Arrays.mismatch(text, texts[0]);
      start = equal < 0
          ? start
          : Math.min(start, equal);
    }
    if (longest > 4_095) {
      return false;
    }
    start = Math.min(Math.min(start, shortest), 255);
    int end = Math.min(shortest - start, 255);
    for (final byte[] text : texts) {
      int equal = 0;
      while (equal < end && text[text.length - 1 - equal] == texts[0][texts[0].length - 1 - equal]) {
        equal++;
      }
      end = equal;
    }
    long low = 0;
    long high = 0;
    for (final byte[] text : texts) {
      for (int i = start; i < text.length - end; i++) {
        if (text[i] < 0) {
          return false;
        }
        low |= text[i] < 64 ? 1L << text[i] : 0;
        high |= text[i] < 64 ? 0 : 1L << text[i];
      }
    }
    if ((low | high) == 0) {
      low = 1;
    }
    final Alphabet alphabet = Alphabet.of(low, high);
    if (alphabet == null) {
      return false;
    }
    alphabet.put(out);
    out.put(start, 8);
    out.put(end, 8);
    for (int i = 0; i < start; i++) {
      out.put(texts[0][i], 8);
    }
    for (int i = end; i > 0; i--) {
      out.put(texts[0][texts[0].length - i], 8);
    }
    out.put(shortest, 12);
    final int spread = width((long) longest - shortest);
    out.put(spread, 4);
    // Texts of several lengths need where each of them ends, or a read would add all lengths in front of it.
    long total = 0;
    for (final byte[] text : texts) {
      total += text.length - shortest;
    }
    if (spread > 0) {
      final int width = width(total);
      out.put(width, 8);
      long sum = 0;
      for (final byte[] text : texts) {
        sum += text.length - shortest;
        out.put(sum, width);
      }
      out.align();
    }
    for (final byte[] text : texts) {
      for (int i = start; i < text.length - end; i++) {
        out.put(alphabet.code(text[i]), alphabet.width);
      }
    }
    out.align();
    return true;
  }

  private static byte[][] lettersOf(final Bits in, final int count) {
    final Alphabet alphabet = Alphabet.get(in);
    final byte[] letters = alphabet.letters();
    final int start = (int) in.get(8);
    final int end = (int) in.get(8);
    final byte[] common = new byte[start + end];
    for (int i = 0; i < common.length; i++) {
      common[i] = (byte) in.get(8);
    }
    final int shortest = (int) in.get(12);
    final int spread = (int) in.get(4);
    final long[] ends = new long[count];
    if (spread > 0) {
      final int width = (int) in.get(8);
      for (int i = 0; i < count; i++) {
        ends[i] = in.get(width);
      }
      in.align();
    }
    final byte[][] texts = new byte[count][];
    for (int i = 0; i < count; i++) {
      final byte[] text = new byte[shortest + (int) (ends[i] - (i == 0 ? 0 : ends[i - 1]))];
      System.arraycopy(common, 0, text, 0, start);
      for (int at = start; at < text.length - end; at++) {
        text[at] = letters[(int) in.get(alphabet.width)];
      }
      System.arraycopy(common, start, text, text.length - end, end);
      texts[i] = text;
    }
    in.align();
    return texts;
  }

  // ---- template: runs of places; a run is a constant text, or places with one alphabet

  private static boolean template(final Bits out, final byte[][] texts) {
    final int length = texts[0].length;
    if (length == 0 || length > 255) {
      return false;
    }
    final long[] low = new long[length];
    final long[] high = new long[length];
    for (final byte[] text : texts) {
      if (text.length != length) {
        return false;
      }
      for (int i = 0; i < length; i++) {
        if (text[i] < 0) {
          return false;
        }
        low[i] |= text[i] < 64 ? 1L << text[i] : 0;
        high[i] |= text[i] < 64 ? 0 : 1L << text[i];
      }
    }
    // A place joins the run in front of it when that keeps the width of the run or costs less than a run of its own.
    final int[] runEnd = new int[length];
    int runs = 0;
    int from = 0;
    while (from < length) {
      long l = low[from];
      long h = high[from];
      int to = from + 1;
      if (Long.bitCount(l) + Long.bitCount(h) == 1) {
        while (to < length && Long.bitCount(low[to]) + Long.bitCount(high[to]) == 1) {
          to++;
        }
      } else {
        while (to < length) {
          final int now = width(Long.bitCount(l) + Long.bitCount(h) - 1L);
          final int joined = width(Long.bitCount(l | low[to]) + Long.bitCount(h | high[to]) - 1L);
          final int constant = constantFrom(low, high, to);
          if (constant > 2 || joined > 6 || (joined - now) * (to - from) * (long) texts.length > 40) {
            break;
          }
          l |= low[to];
          h |= high[to++];
        }
      }
      runEnd[runs++] = to;
      from = to;
    }
    out.put(length, 8);
    out.put(runs, 8);
    final Alphabet[] alphabets = new Alphabet[runs];
    from = 0;
    for (int run = 0; run < runs; run++) {
      long l = 0;
      long h = 0;
      for (int i = from; i < runEnd[run]; i++) {
        l |= low[i];
        h |= high[i];
      }
      final boolean constant = Long.bitCount(low[from]) + Long.bitCount(high[from]) == 1
          && constantFrom(low, high, from) >= runEnd[run] - from;
      out.put(runEnd[run] - from, 8);
      if (constant) {
        out.put(255, 8);
        for (int i = from; i < runEnd[run]; i++) {
          out.put(texts[0][i], 8);
        }
      } else {
        alphabets[run] = Alphabet.of(l, h);
        if (alphabets[run] == null) {
          return false;
        }
        alphabets[run].put(out);
      }
      from = runEnd[run];
    }
    for (final byte[] text : texts) {
      from = 0;
      for (int run = 0; run < runs; run++) {
        final Alphabet alphabet = alphabets[run];
        for (int i = from; alphabet != null && i < runEnd[run]; i++) {
          out.put(alphabet.code(text[i]), alphabet.width);
        }
        from = runEnd[run];
      }
    }
    out.align();
    return true;
  }

  private static int constantFrom(final long[] low, final long[] high, final int from) {
    int to = from;
    while (to < low.length && Long.bitCount(low[to]) + Long.bitCount(high[to]) == 1) {
      to++;
    }
    return to - from;
  }

  private static byte[][] templateOf(final Bits in, final int count) {
    final int length = (int) in.get(8);
    final int runs = (int) in.get(8);
    final byte[] common = new byte[length];
    final byte[][] letters = new byte[length][];
    final int[] widths = new int[length];
    int at = 0;
    for (int run = 0; run < runs; run++) {
      final int places = (int) in.get(8);
      if (in.get(8) == 255) {
        for (int i = 0; i < places; i++) {
          common[at++] = (byte) in.get(8);
        }
      } else {
        in.at -= 8;
        final Alphabet alphabet = Alphabet.get(in);
        Arrays.fill(letters, at, at + places, alphabet.letters());
        Arrays.fill(widths, at, at + places, alphabet.width);
        at += places;
      }
    }
    final byte[][] texts = new byte[count][];
    for (int text = 0; text < count; text++) {
      texts[text] = common.clone();
      for (int i = 0; i < length; i++) {
        if (letters[i] != null) {
          texts[text][i] = letters[i][(int) in.get(widths[i])];
        }
      }
    }
    in.align();
    return texts;
  }

  // ---- decimals: the bytes of FMT-219

  private static int varint(final byte[] bytes, final int at) {
    int value = 0;
    for (int i = at, shift = 0;; i++, shift += 7) {
      value |= (bytes[i] & 0x7F) << shift;
      if (bytes[i] >= 0) {
        return value;
      }
    }
  }

  private static int afterVarint(final byte[] bytes, final int from) {
    int at = from;
    while (bytes[at++] < 0) {
      // the next seven bits
    }
    return at;
  }

  /** The number of a decimal of FMT-219, or null for another tag. */
  static @Nullable BigDecimal decimal(final byte[] bytes) {
    if (bytes[0] != TAG_DECIMAL) {
      return null;
    }
    final int length = varint(bytes, 1);
    final int at = afterVarint(bytes, 1);
    final int scale = varint(bytes, at + length);
    return new BigDecimal(new BigInteger(bytes, at, length), scale >>> 1 ^ -(scale & 1));
  }

  static byte[] bytesOf(final BigDecimal decimal) {
    final byte[] unscaled = decimal.unscaledValue().toByteArray();
    if (unscaled.length > 127) {
      throw new IllegalArgumentException("a decimal of " + unscaled.length + " bytes");
    }
    final byte[] bytes = new byte[2 + unscaled.length + 5];
    bytes[0] = TAG_DECIMAL;
    bytes[1] = (byte) unscaled.length;
    System.arraycopy(unscaled, 0, bytes, 2, unscaled.length);
    int at = 2 + unscaled.length;
    int scale = decimal.scale() << 1 ^ decimal.scale() >> 31;
    for (; (scale & ~0x7F) != 0; scale >>>= 7) {
      bytes[at++] = (byte) (scale | 0x80);
    }
    bytes[at++] = (byte) scale;
    return Arrays.copyOf(bytes, at);
  }

  private static boolean decimals(final Bits out, final byte[][] values, final boolean mixed) {
    final BigDecimal[] numbers = new BigDecimal[values.length];
    int least = Integer.MAX_VALUE;
    int most = Integer.MIN_VALUE;
    for (int i = 0; i < values.length; i++) {
      final BigDecimal number = decimal(values[i]);
      if (number == null) {
        return false;
      }
      numbers[i] = number;
      least = Math.min(least, number.scale());
      most = Math.max(most, number.scale());
    }
    if (least < 0 || most > 63 || (least != most) != mixed) {
      return false;
    }
    final long[] whole = new long[values.length];
    for (int i = 0; i < values.length; i++) {
      final BigInteger number = mixed
          ? numbers[i].setScale(most).unscaledValue()
          : numbers[i].unscaledValue();
      if (number.bitLength() > 62) {
        return false;
      }
      whole[i] = number.longValue();
    }
    out.put(most, 8);
    if (mixed) {
      // How many digits each has less than the most.
      final int width = width((long) most - least);
      out.put(width, 8);
      for (final BigDecimal number : numbers) {
        out.put(most - number.scale(), width);
      }
      out.align();
    }
    putNumbers(out, whole);
    return true;
  }

  private static byte[][] decimalsOf(final Bits in, final int count, final boolean mixed) {
    final int scale = (int) in.get(8);
    final int[] fewer = new int[count];
    if (mixed) {
      final int width = (int) in.get(8);
      for (int i = 0; i < count; i++) {
        fewer[i] = (int) in.get(width);
      }
      in.align();
    }
    final long[] whole = getNumbers(in, count);
    final byte[][] values = new byte[count][];
    for (int i = 0; i < count; i++) {
      values[i] = bytesOf(BigDecimal.valueOf(whole[i], scale).setScale(scale - fewer[i]));
    }
    return values;
  }
}
