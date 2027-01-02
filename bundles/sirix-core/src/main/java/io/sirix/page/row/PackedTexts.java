/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page.row;

import io.sirix.node.LE;
import io.sirix.page.KeyValueLeafPage;
import io.sirix.page.pax.DoubleRegion;

import java.lang.foreign.MemorySegment;
import java.lang.foreign.ValueLayout;
import java.math.BigDecimal;

import static io.sirix.page.row.RowPage.BIT_MASK;
import static io.sirix.page.row.RowPage.PLACE_MASK;
import static io.sirix.page.row.RowPage.SEVEN_BITS;
import static io.sirix.page.row.RowPage.SIX_BITS;
import static io.sirix.page.row.RowPage.TEN_BITS;
import static io.sirix.page.row.RowPage.VALUE_STRIDE_SHIFT;
import static io.sirix.page.row.RowPage.VALUE_WIDTH_SHIFT;

/**
 * Reads the values of a packed text column (FMT-278): texts and decimal numbers that are kept as numbers, and texts whose
 * letters are bits. What it needs of a column are the two longs that say where it is in the body.
 *
 * <pre>
 *             first long                                                second long
 * numbers     base                                                      field, 26 bits divisor, or scale and its bits
 * in a dict.  lane, different, width, lg of the base, scale and bits    field, which is the place
 * letters     lane, head, bits of a text, first place or different,     field, which is the place, or none
 *             width
 * </pre>
 *
 * The highest bit of the second long says that a column is packed, the two below it how. Those of a plain column are 0.
 *
 * <p>
 * Decimal numbers are read with these two longs from a held page, too. Texts are not: letters cost several
 * times more to take out of their bits than a text costs to copy. {@link RowPage} has the texts behind the body then, each
 * different one written once when the page was opened, and all of a column with one distance:
 *
 * <pre>
 *             first long                                                second long
 * in a dict.  place of the first, distance, how many different ones,    field, which is the place;
 *             whether the last byte of each says its length             {@link #WRITTEN}
 * of rows     field, place of the first value                           place of the text of row 0, distance, whether
 *                                                                       the last byte says its length; {@link #WRITTEN}
 * </pre>
 *
 * So a text of a row is found with the second long alone. In front of the texts of numbers stand 16 bytes: what the first
 * long is for numbers in the body, and the divisor.
 */
final class PackedTexts {

  /** What a lookup of a plain text answers for a value of a packed column. */
  static final long PACKED = Long.MIN_VALUE;
  static final long LETTERS = 1L << 62;
  static final long DICTIONARY = 1L << 61;
  /** The page has the texts behind its body. No column has this bit in the body, so it is that of the letters. */
  static final long WRITTEN = LETTERS;

  // The first long of texts behind the body.
  private static final int WRITTEN_PLACE_MASK = (1 << 22) - 1;
  private static final int DISTANCE_SHIFT = 22;
  private static final int WRITTEN_DIFFERENT_SHIFT = 30;
  /** Of texts that no dictionary has; behind the field. */
  private static final int FIRST_VALUE_SHIFT = 35;
  /** Texts of several lengths; the sign, so that a test is cheap. */
  private static final long LENGTHS = Long.MIN_VALUE;
  /** What stands in front of the texts of numbers. */
  static final int NUMBERS_BYTES = 2 * Long.BYTES;

  // The second long of texts behind the body that no dictionary has; the lowest 32 bits are the place.
  private static final int ROW_DISTANCE_SHIFT = 32;
  private static final long ROW_LENGTHS = 1L << 40;
  /** What the three highest bits of that long are, as a number with a sign. */
  private static final long OF_ROWS = -2;

  // The second long of numbers without a dictionary.
  private static final int DIVISOR_SHIFT = 35;
  private static final long DIVISOR_MASK = RowPageLayout.MAX_TEXT_DIVISOR;
  private static final int SCALE_SHIFT = 35;
  private static final int SCALE_BITS_SHIFT = 41;
  private static final int THREE_BITS = 7;
  private static final int BYTE_MASK = 0xFF;

  // The first long of numbers in a dictionary, behind the place of the lane.
  private static final int NUMBERS_DIFFERENT_SHIFT = 18;
  private static final int NUMBERS_WIDTH_SHIFT = 28;
  private static final int NUMBERS_BASE_SHIFT = 35;
  private static final int NUMBERS_SCALE_SHIFT = 37;
  private static final int NUMBERS_SCALE_BITS_SHIFT = 43;

  // The first long of letters, behind the place of the lane.
  private static final int HEAD_SHIFT = 18;
  private static final int BITS_SHIFT = 36;
  private static final int PLACE_SHIFT = 46;
  private static final int LETTER_WIDTH_SHIFT = 56;

  private PackedTexts() {}

  static long number(final long field, final long divisor) {
    return PACKED | field | (divisor == 1
        ? 0
        : divisor << DIVISOR_SHIFT);
  }

  static long decimal(final long field, final int scale, final int scaleBits) {
    return PACKED | field | (long) scale << SCALE_SHIFT | (long) scaleBits << SCALE_BITS_SHIFT;
  }

  static long numbers(final int lane, final int different, final int width, final int baseSize, final int scale,
      final int scaleBits) {
    return lane | (long) different << NUMBERS_DIFFERENT_SHIFT | (long) width << NUMBERS_WIDTH_SHIFT
        | (long) baseSize << NUMBERS_BASE_SHIFT | (long) scale << NUMBERS_SCALE_SHIFT
        | (long) scaleBits << NUMBERS_SCALE_BITS_SHIFT;
  }

  /** @param place how many different texts there are, or without a dictionary the place of the first value */
  static long letters(final int lane, final int head, final int bitsOfText, final int place, final int width) {
    return lane | (long) head << HEAD_SHIFT | (long) bitsOfText << BITS_SHIFT | (long) place << PLACE_SHIFT
        | (long) width << LETTER_WIDTH_SHIFT;
  }

  /**
   * @param at where the first text is, from the body on
   * @param distance the bytes from one text to the next
   */
  static long writtenDictionary(final int at, final int distance, final int different, final boolean lengths) {
    return at | (long) distance << DISTANCE_SHIFT | (long) different << WRITTEN_DIFFERENT_SHIFT | (lengths
        ? LENGTHS
        : 0);
  }

  /** @param firstValue the place that the text of row 0 has among those of the column */
  static long fieldOfRows(final long field, final int firstValue) {
    return field | (long) firstValue << FIRST_VALUE_SHIFT;
  }

  static long inWrittenDictionary(final long field) {
    return PACKED | WRITTEN | DICTIONARY | field;
  }

  /**
   * @param at where the text of row 0 is, from the body on
   */
  static long writtenOfRows(final int at, final int distance, final boolean lengths) {
    return PACKED | WRITTEN | at | (long) distance << ROW_DISTANCE_SHIFT | (lengths
        ? ROW_LENGTHS
        : 0);
  }

  /** Whether {@link #findOfRow} finds the texts of a column. */
  static boolean isOfRows(final long where) {
    return where >> 61 == OF_ROWS;
  }

  /** Find the text of a row behind the body, with the second long of its value alone. */
  static long findOfRow(final MemorySegment memory, final long body, final long where, final int rank) {
    final int distance = distanceOfRows(where);
    final long at = body + placeOfRow0(where) + (long) rank * distance;
    return at | (long) ((where & ROW_LENGTHS) == 0
        ? distance
        : lengthAt(memory, at + distance - 1)) << 32;
  }

  /** The field of a value whose text {@link #findOfRow} finds. */
  static long fieldOfRows(final long first) {
    return PACKED | first & (1L << FIRST_VALUE_SHIFT) - 1;
  }

  static long placeOfRow0(final long where) {
    return where & 0xFFFF_FFFFL;
  }

  static int distanceOfRows(final long where) {
    return (int) (where >>> ROW_DISTANCE_SHIFT) & BYTE_MASK;
  }

  static boolean haveRowsLengths(final long where) {
    return (where & ROW_LENGTHS) != 0;
  }

  /** Where the first text of a column is behind the body. */
  static long firstText(final long first, final long where) {
    return isOfRows(where)
        ? placeOfRow0(where) - (first >>> FIRST_VALUE_SHIFT) * distanceOfRows(where)
        : first & WRITTEN_PLACE_MASK;
  }

  /** Where a dictionary starts: that of texts behind the body, that of numbers in it. */
  static long placeOfDictionary(final long first, final int valueClass) {
    return first & (valueClass == ValueClass.TEXT
        ? WRITTEN_PLACE_MASK
        : PLACE_MASK);
  }

  /** The bytes from one text of a dictionary behind the body to the next; the length of each if they have no lengths. */
  static int distance(final long first) {
    return (int) (first >>> DISTANCE_SHIFT) & BYTE_MASK;
  }

  static int differentTexts(final long first) {
    return (int) (first >>> WRITTEN_DIFFERENT_SHIFT) & TEN_BITS;
  }

  /** Whether each text of a dictionary behind the body says its length: they are numbers. */
  static boolean hasLengths(final long first) {
    return (first & LENGTHS) != 0;
  }

  static int width(final long where) {
    return (int) (where >>> VALUE_WIDTH_SHIFT) & SEVEN_BITS;
  }

  static int differentNumbers(final long first) {
    return (int) (first >>> NUMBERS_DIFFERENT_SHIFT) & TEN_BITS;
  }

  /** Whether the second long of a column describes values that the body has packed. */
  static boolean isPacked(final long second) {
    return (second & PACKED) != 0;
  }

  /** Find a text that the page has behind its body, as {@link RowPage} does for others, or answer {@link #PACKED}. */
  static long find(final MemorySegment memory, final long body, final long first, final long where, final int rank,
      final long pageKey) {
    if (isOfRows(where)) {
      return findOfRow(memory, body, where, rank);
    }
    return (where & WRITTEN) == 0
        ? PACKED
        : findPlace(memory, body, first, requirePlace(field(memory, body, where, rank), differentTexts(first), pageKey));
  }

  /** Find a text behind the body by its place in the dictionary. */
  static long findPlace(final MemorySegment memory, final long body, final long first, final long place) {
    final int distance = distance(first);
    final long at = body + (first & WRITTEN_PLACE_MASK) + place * distance;
    return at | (hasLengths(first)
        ? (long) lengthAt(memory, at + distance - 1)
        : distance) << 32;
  }

  private static int lengthAt(final MemorySegment memory, final long at) {
    RowFormDiagnostics.pageLongs(1);
    return memory.get(ValueLayout.JAVA_BYTE, at);
  }

  static boolean isLetters(final long where) {
    return (where & LETTERS) != 0;
  }

  static boolean isInDictionary(final long where) {
    return (where & DICTIONARY) != 0;
  }

  static long bits(final MemorySegment memory, final long bit, final int width) {
    RowFormDiagnostics.pageLongs(1);
    // A value of 64 bits starts at a whole byte, every other has at most 56.
    return memory.get(LE.LONG, bit >>> 3) >>> (bit & 7) & ((1L << width) - 1 | -(long) (width >>> 6));
  }

  /** What stands in the words of the values. */
  static long field(final MemorySegment memory, final long body, final long where, final int rank) {
    return bits(memory, (body << 3) + (where & BIT_MASK)
        + (long) rank * ((int) (where >>> VALUE_STRIDE_SHIFT) & SEVEN_BITS), (int) (where >>> VALUE_WIDTH_SHIFT) & SEVEN_BITS);
  }

  private static long requirePlace(final long place, final int different, final long pageKey) {
    if (place >= different) {
      throw RowPage.damage(pageKey, "a value names text " + place + " of " + different);
    }
    return place;
  }

  // ==================== LETTERS ====================

  private static long head(final long body, final long first) {
    return body + (first >>> HEAD_SHIFT & PLACE_MASK);
  }

  private static int letterWidth(final long first) {
    return (int) (first >>> LETTER_WIDTH_SHIFT);
  }

  private static int bitsOfText(final long first) {
    return (int) (first >>> BITS_SHIFT) & TEN_BITS;
  }

  /** The first bit of the letters of a value. */
  private static long letterBit(final MemorySegment memory, final long body, final long first, final long where, final int rank,
      final long pageKey) {
    final int place = (int) (first >>> PLACE_SHIFT) & TEN_BITS;
    return (body + (first & PLACE_MASK) << 3) + (isInDictionary(where)
        ? requirePlace(field(memory, body, where, rank), place, pageKey)
        : place + rank) * bitsOfText(first);
  }

  // ==================== NUMBERS ====================

  static long raw(final MemorySegment memory, final long body, final long first, final long where,
      final int rank, final long pageKey) {
    final long field = field(memory, body, where, rank);
    if (!isInDictionary(where)) {
      return field;
    }
    return rawOfPlace(memory, body, first, requirePlace(field, differentNumbers(first), pageKey));
  }

  /** What {@link #raw} gives for a row that names this place of the dictionary. */
  static long rawOfPlace(final MemorySegment memory, final long body, final long first, final long place) {
    final int width = (int) (first >>> NUMBERS_WIDTH_SHIFT) & SEVEN_BITS;
    return bits(memory, (body + (first & PLACE_MASK) << 3) + place * width, width);
  }

  /** The smallest number of the column. */
  static long base(final MemorySegment memory, final long body, final long first, final long where) {
    if (!isInDictionary(where)) {
      return first;
    }
    // It ends where the lane starts, and a head stands in front of it.
    final int free = Long.SIZE - (Byte.SIZE << ((int) (first >>> NUMBERS_BASE_SHIFT) & 3));
    RowFormDiagnostics.pageLongs(1);
    return memory.get(LE.LONG, body + (first & PLACE_MASK) - Long.BYTES) >> free;
  }

  /** The number whose text a value of class {@link ValueClass#TEXT} is. */
  private static long wholeNumber(final MemorySegment memory, final long body, final long first, final long where,
      final int rank, final long pageKey) {
    long raw = raw(memory, body, first, where, rank, pageKey);
    if (!isInDictionary(where)) {
      final long divisor = where >>> DIVISOR_SHIFT & DIVISOR_MASK;
      if (divisor != 0) {
        if (Long.compareUnsigned(raw, Long.MAX_VALUE / divisor) > 0) {
          throw RowPage.damage(pageKey, "a number is larger than a number can be");
        }
        raw *= divisor;
      }
    }
    return sum(base(memory, body, first, where), raw, pageKey);
  }

  /** The number that is {@code more}, which has no sign, above the smallest of the column. */
  static long sum(final long base, final long more, final long pageKey) {
    final long number = base + more;
    if (number < base) {
      throw RowPage.damage(pageKey, "a number is larger than a number can be");
    }
    return number;
  }

  static int largestScale(final long first, final long where) {
    return (int) (isInDictionary(where)
        ? first >>> NUMBERS_SCALE_SHIFT
        : where >>> SCALE_SHIFT) & SIX_BITS;
  }

  static int scaleBits(final long first, final long where) {
    return (int) (isInDictionary(where)
        ? first >>> NUMBERS_SCALE_BITS_SHIFT
        : where >>> SCALE_BITS_SHIFT) & THREE_BITS;
  }

  static int scale(final long raw, final int largest, final int scaleBits, final long pageKey) {
    final int scale = largest - ((int) raw & (1 << scaleBits) - 1);
    if (scale < 0) {
      throw RowPage.damage(pageKey, "a decimal number has scale " + scale);
    }
    return scale;
  }

  /**
   * The decimal number of what {@link #raw} gave, without its point.
   *
   * @param scale gets the digits behind the point, or {@link KeyValueLeafPage#DECIMAL_SCALE_UNAVAILABLE} as
   *        {@link KeyValueLeafPage#decimalAt} says it
   */
  static long decimal(final long raw, final long base, final int largestScale, final int scaleBits, final int[] scale,
      final long pageKey) {
    final int digits = scale(raw, largestScale, scaleBits, pageKey);
    scale[0] = digits <= DoubleRegion.MAX_DECIMAL_SCALE
        ? digits
        : KeyValueLeafPage.DECIMAL_SCALE_UNAVAILABLE;
    return sum(base, raw >>> scaleBits, pageKey);
  }

  static BigDecimal decimalNumber(final MemorySegment memory, final long body, final long first, final long where,
      final int rank, final long pageKey) {
    return decimalNumber(raw(memory, body, first, where, rank, pageKey), base(memory, body, first, where),
        largestScale(first, where), scaleBits(first, where), pageKey);
  }

  /** The decimal number of what {@link #raw} gave. */
  static BigDecimal decimalNumber(final long raw, final long base, final int largestScale, final int scaleBits,
      final long pageKey) {
    return BigDecimal.valueOf(sum(base, raw >>> scaleBits, pageKey), scale(raw, largestScale, scaleBits, pageKey));
  }

  // ==================== BYTES ====================

  /**
   * Write the bytes of a value as they were stored: a text, or the tag and the bytes of a number.
   *
   * @param decimals whether the column is one of numbers
   * @param target gets them from index 0 on, and has room for the longest letters
   * @return how many
   */
  // Sonar S107: the operands of a hot path are passed one by one so that they stay in registers. An
  // operand object would cost a load at every use.
  @SuppressWarnings("java:S107")
  static int write(final MemorySegment memory, final long body, final long first, final long where, final int rank,
      final boolean decimals, final byte[] target, final long pageKey) {
    if (isLetters(where)) {
      return PackedLetters.write(memory, head(body, first), letterBit(memory, body, first, where, rank, pageKey),
          letterWidth(first), target, 0);
    }
    if (decimals) {
      final long raw = raw(memory, body, first, where, rank, pageKey);
      final int scaleBits = scaleBits(first, where);
      return DecimalBytes.write(sum(base(memory, body, first, where), raw >>> scaleBits, pageKey),
          scale(raw, largestScale(first, where), scaleBits, pageKey), target, 0);
    }
    final long number = wholeNumber(memory, body, first, where, rank, pageKey);
    final int length = WholeNumberText.length(number);
    WholeNumberText.write(number, length, target, 0);
    return length;
  }
}
