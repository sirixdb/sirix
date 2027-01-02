/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page.row;

import io.sirix.node.LE;

import java.lang.foreign.MemorySegment;
import java.lang.foreign.ValueLayout;
import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;
import java.nio.ByteOrder;
import java.util.Arrays;

import static io.sirix.page.row.PackedLetters.BYTES;
import static io.sirix.page.row.PackedLetters.HIGH;
import static io.sirix.page.row.RowPageLayout.bits;
import static io.sirix.page.row.RowPageLayout.laneBytes;
import static io.sirix.page.row.RowPageLayout.sizeCode;

/**
 * Finds the packed form of a text column (FMT-262): its texts as numbers, or their letters in bits, each with or
 * without a page dictionary. It looks at the different texts only. Most columns of prose are told by their first
 * text, or by one of another length.
 */
final class PackedColumnEncoder {

  /** The forms, in the order in which one is preferred to an equal one. */
  static final int NONE = 0;
  static final int NUMBERS = 1;
  static final int NUMBERS_IN_DICTIONARY = 2;
  static final int LETTERS = 3;
  static final int LETTERS_IN_DICTIONARY = 4;

  private static final VarHandle LONG = MethodHandles.byteArrayViewVarHandle(long[].class, ByteOrder.LITTLE_ENDIAN);
  /** The bytes of a descriptor, and of the number of different texts. */
  private static final int DESCRIPTOR_BYTES = Short.BYTES;
  private static final int DIFFERENT_BYTES = Short.BYTES;
  /** The bytes of the largest scale and of the width of a scale. */
  private static final int SCALE_BYTES = 2;
  private static final int LEAST_DIVISOR_BITS = 40;
  /** Brings the lowest bits of eight bytes into the highest byte. */
  private static final long LOWEST_BITS = 0x0102_0408_1020_4080L;
  private static final int LETTERS_OF_WORD = Long.SIZE;

  int form;
  /** The bits of a number with its scale, or of a letter. */
  int width;

  // Numbers in a text column.
  private final long[] numbers = new long[RowRecords.SLOTS];
  private final byte[] scales = new byte[RowRecords.SLOTS];
  private boolean decimal;
  private long base;
  private long divisor;
  private int largestScale;
  private int scaleBits;

  // Letters in bits.
  private int length;
  private int front;
  private int between;
  private int middle;
  private long lowLetters;
  private long highLetters;
  private int firstLetter;
  private int steps;
  private final int[] stepCode = new int[PackedLetters.MOST_STEPS];
  private final int[] stepSize = new int[PackedLetters.MOST_STEPS];
  private final long[] varying = new long[PackedLetters.MOST_LENGTH / Long.BYTES];
  private final byte[] seen = new byte[1 << Byte.SIZE];
  /** For each step what brings the letters behind it to 128 and more, in every byte. */
  private final long[] stepFrom = new long[PackedLetters.MOST_STEPS];
  /** Where the next letter is written. */
  private long bit;

  /**
   * Choose the shortest form of a column.
   *
   * @param decimals whether the column has numbers as their bytes, and texts otherwise
   * @param texts the memory of the texts
   * @param textAt where a value is in it
   * @param textLength how many bytes a value has
   * @param different the values with the different texts, from {@code first} on, in the order of first use
   * @param found how many different texts there are
   * @param values how many values the column has
   * @param plainBits what the column takes without a packed form
   * @return the bits that the column takes now, which is less than {@code plainBits} unless the form is {@link #NONE}
   */
  // Sonar S107: the operands of a hot path are passed one by one so that they stay in registers. An
  // operand object would cost a load at every use.
  @SuppressWarnings("java:S107")
  long choose(final boolean decimals, final MemorySegment texts, final long[] textAt, final int[] textLength,
      final int[] different, final int first, final int found, final int values, final long plainBits) {
    form = NONE;
    if (areNumbers(decimals, texts, textAt, textLength, different, first, found)) {
      return chooseNumbers(found, values, plainBits);
    }
    return !decimals && found > 1 && haveOneLength(textLength, different, first, found)
        && findLetters(texts, textAt, different, first, found)
            ? chooseLetters(found, values, plainBits)
            : plainBits;
  }

  /**
   * What a packed column with these texts and maybe more takes at least, or {@link Long#MAX_VALUE} if there is none. More
   * texts change the head and make no code narrower; but they can make letters of what were numbers.
   */
  long leastBits(final MemorySegment texts, final long[] textAt, final int[] textLength, final int[] different,
      final int found) {
    long least = Long.MAX_VALUE;
    if (haveOneLength(textLength, different, 0, found)) {
      if (found == 1) {
        return 0;
      }
      if (findLetters(texts, textAt, different, 0, found)) {
        least = (long) found * lettersOfText() * width;
      }
    }
    return areNumbers(false, texts, textAt, textLength, different, 0, found)
        ? Math.min(least, (long) found * leastNumberBits(found))
        : least;
  }

  private int leastNumberBits(final int found) {
    long least = Long.MAX_VALUE;
    long most = Long.MIN_VALUE;
    for (int text = 0; text < found; text++) {
      least = Math.min(least, numbers[text]);
      most = Math.max(most, numbers[text]);
    }
    final long range = most - least;
    long common = 0;
    for (int text = 0; text < found && common != 1; text++) {
      common = RowColumnEncoder.commonDivisor(common, numbers[text] - least);
    }
    return bits(isDivisible(range) && common != 0
        ? range / common
        : range);
  }

  // ==================== NUMBERS ====================

  /** Whether a range is below 2^63. The divisor of a wider one is not found, as its differences have a sign. */
  private static boolean isDivisible(final long range) {
    return range >>> 63 == 0;
  }

  private boolean areNumbers(final boolean decimals, final MemorySegment texts, final long[] textAt,
      final int[] textLength, final int[] different, final int first, final int found) {
    decimal = decimals;
    for (int text = 0; text < found; text++) {
      final int value = different[first + text];
      final long at = textAt[value];
      final int bytes = textLength[value];
      if (decimals) {
        if (!DecimalBytes.isDecimal(texts, at, bytes)) {
          return false;
        }
        numbers[text] = DecimalBytes.unscaled(texts, at, bytes);
        scales[text] = (byte) DecimalBytes.scale(texts, at, bytes);
      } else {
        if (!WholeNumberText.isNumber(texts, at, bytes)) {
          return false;
        }
        numbers[text] = WholeNumberText.parse(texts, at, bytes);
        scales[text] = 0;
      }
    }
    return true;
  }

  // Sonar S3776: on the path of every read or commit of this structure and kept as one compiled unit.
  // Splitting it changes what the compiler inlines there.
  @SuppressWarnings("java:S3776")
  private long chooseNumbers(final int found, final int values, final long plainBits) {
    long least = Long.MAX_VALUE;
    long most = Long.MIN_VALUE;
    int smallestScale = DecimalBytes.MOST_SCALE;
    largestScale = 0;
    for (int text = 0; text < found; text++) {
      least = Math.min(least, numbers[text]);
      most = Math.max(most, numbers[text]);
      smallestScale = Math.min(smallestScale, scales[text]);
      largestScale = Math.max(largestScale, scales[text]);
    }
    base = least;
    divisor = 1;
    scaleBits = bits((long) largestScale - smallestScale);
    final long range = most - least;
    if (bits(range) + scaleBits > Long.SIZE) {
      return plainBits;
    }
    final int plainWidth = widthOf(range);
    final long head = Byte.SIZE * (DESCRIPTOR_BYTES + (1L << sizeCode(base)) + (decimal
        ? SCALE_BYTES
        : 0));
    long best = plainBits;
    final long inDictionary = head + Byte.SIZE * (DIFFERENT_BYTES + laneBytes(found, plainWidth))
        + (long) values * bits(found - 1L);
    int ownWidth = plainWidth;
    long own = head + (long) values * plainWidth;
    if (!decimal && own > head) {
      long common = 0;
      for (int text = 0; text < found && common != 1; text++) {
        common = RowColumnEncoder.commonDivisor(common, numbers[text] - least);
      }
      // Not 0, since the numbers have a width; with 1 nothing is narrower.
      if (isDivisible(range) && common <= RowPageLayout.MAX_TEXT_DIVISOR) {
        final int narrow = widthOf(range / common);
        if ((long) (plainWidth - narrow) * values > LEAST_DIVISOR_BITS) {
          divisor = common;
          ownWidth = narrow;
          own = head + Integer.SIZE + (long) values * narrow;
        }
      }
    }
    if (own < best) {
      best = own;
      form = NUMBERS;
      width = ownWidth;
    }
    // With as many texts as values this is always longer.
    if (inDictionary < best) {
      best = inDictionary;
      form = NUMBERS_IN_DICTIONARY;
      width = plainWidth;
      divisor = 1;
    }
    return best;
  }

  /** The bits of a scale and a number up to {@code range} behind it. */
  private int widthOf(final long range) {
    final int all = bits(range) + scaleBits;
    return all > RowPageLayout.MAX_SHARED_BITS
        ? Long.SIZE
        : all;
  }

  /** What stands in the place of a text: its number, and in the low bits by how much its scale is below the largest. */
  long code(final int text) {
    final long number = numbers[text] - base;
    return (divisor == 1
        ? number
        : number / divisor) << scaleBits | largestScale - scales[text];
  }

  // ==================== LETTERS ====================

  private boolean haveOneLength(final int[] textLength, final int[] different, final int first, final int found) {
    length = textLength[different[first]];
    if (length < PackedLetters.LEAST_LENGTH || length > PackedLetters.MOST_LENGTH) {
      return false;
    }
    for (int text = 1; text < found; text++) {
      if (textLength[different[first + text]] != length) {
        return false;
      }
    }
    return true;
  }

  // Sonar S1905: the cast to long is the call-site type of the handle read. Without it the call no
  // longer matches the handle exactly.
  @SuppressWarnings("java:S1905")
  private boolean findLetters(final MemorySegment texts, final long[] textAt, final int[] different, final int first,
      final int found) {
    findConstants(texts, textAt, different, first, found);
    Arrays.fill(seen, (byte) 0);
    final int back = front + between + middle;
    for (int text = 0; text < found; text++) {
      final long at = textAt[different[first + text]];
      for (int i = front; i < front + between; i++) {
        seen[texts.get(ValueLayout.JAVA_BYTE, at + i) & 0xFF] = 1;
      }
      for (int i = back; i < length; i++) {
        seen[texts.get(ValueLayout.JAVA_BYTE, at + i) & 0xFF] = 1;
      }
    }
    long beyond = 0;
    for (int letter = PackedLetters.LARGEST_LETTER + 1; letter < seen.length; letter += Long.BYTES) {
      beyond |= (long) LONG.get(seen, letter);
    }
    if (beyond != 0) {
      return false;
    }
    lowLetters = seenLetters(0);
    highLetters = seenLetters(LETTERS_OF_WORD);
    final int letters = Long.bitCount(lowLetters) + Long.bitCount(highLetters);
    if (letters > 1 << PackedLetters.MOST_WIDTH) {
      return false;
    }
    width = Math.max(1, bits(letters - 1L));
    return completeLetters((1 << width) - letters) && findSteps();
  }

  // Sonar S1905: the cast to long is the call-site type of the handle read. Without it the call no
  // longer matches the handle exactly.
  @SuppressWarnings("java:S1905")
  private long seenLetters(final int from) {
    long letters = 0;
    for (int at = 0; at < LETTERS_OF_WORD; at += Long.BYTES) {
      letters |= ((long) LONG.get(seen, from + at) * LOWEST_BITS >>> 56) << at;
    }
    return letters;
  }

  /** What all texts have in common: how they start, and the longest part behind that. */
  private void findConstants(final MemorySegment texts, final long[] textAt, final int[] different, final int first,
      final int found) {
    final int words = length + Long.BYTES - 1 >>> 3;
    final int last = length - Long.BYTES;
    Arrays.fill(varying, 0, words, 0);
    final long one = textAt[different[first]];
    for (int text = 1; text < found; text++) {
      final long at = textAt[different[first + text]];
      for (int word = 0; word < words; word++) {
        // The last word ends with the text and is brought to its place.
        final int from = Math.min(word << 3, last);
        varying[word] |= (texts.get(LE.LONG, at + from) ^ texts.get(LE.LONG, one + from)) >>> ((word << 3) - from << 3);
      }
    }
    int at = 0;
    while (isConstant(at)) {
      at++; // the texts are different, so this ends
    }
    front = at;
    between = 0;
    middle = 0;
    while (at < length) {
      if (!isConstant(at)) {
        at++;
        continue;
      }
      final int from = at;
      while (at < length && isConstant(at)) {
        at++;
      }
      if (at - from >= PackedLetters.LEAST_MIDDLE && at - from > middle) {
        middle = at - from;
        between = from - front;
      }
    }
  }

  private boolean isConstant(final int at) {
    return (varying[at >>> 3] >>> ((at & 7) << 3) & 0xFF) == 0;
  }

  /**
   * Make as many letters as there are codes, so that every code is a letter and no reader has to look: first those
   * between two runs, from the smallest gap on, which also makes reading cheaper, then those behind the last letter and
   * in front of the first.
   *
   * @return whether that is possible
   */
  private boolean completeLetters(final int missing) {
    int left = missing;
    while (left != 0) {
      int smallest = left + 1;
      int behind = 0;
      int last = nextLetter(0);
      for (int letter = nextLetter(last + 1); letter <= PackedLetters.LARGEST_LETTER; letter = nextLetter(letter + 1)) {
        if (letter > last + 1 && letter - last - 1 < smallest) {
          smallest = letter - last - 1;
          behind = last;
        }
        last = letter;
      }
      if (smallest > left) {
        // Letters behind the last one change nothing that is written.
        final int below = left - Math.min(left, PackedLetters.LARGEST_LETTER - last);
        final int lowest = nextLetter(0);
        if (below > lowest) {
          return false;
        }
        addLetters(lowest - below, below);
        return true;
      }
      addLetters(behind + 1, smallest);
      left -= smallest;
    }
    return true;
  }

  private void addLetters(final int from, final int count) {
    int letter = from;
    for (int left = count; left != 0; left--, letter++) {
      if (letter < LETTERS_OF_WORD) {
        lowLetters |= 1L << letter;
      } else {
        highLetters |= 1L << letter;
      }
    }
  }

  /** The first letter from {@code from} on, or one more than the largest. */
  private int nextLetter(final int from) {
    if (from < LETTERS_OF_WORD) {
      final long rest = lowLetters >>> from;
      if (rest != 0) {
        return from + Long.numberOfTrailingZeros(rest);
      }
    }
    final int above = Math.max(0, from - LETTERS_OF_WORD);
    final long rest = above == LETTERS_OF_WORD
        ? 0
        : highLetters >>> above;
    return rest == 0
        ? PackedLetters.LARGEST_LETTER + 1
        : LETTERS_OF_WORD + above + Long.numberOfTrailingZeros(rest);
  }

  /** Find where the runs of letters start. */
  private boolean findSteps() {
    firstLetter = nextLetter(0);
    steps = 0;
    int last = firstLetter;
    int code = 1;
    for (int letter = nextLetter(last + 1); letter <= PackedLetters.LARGEST_LETTER; letter = nextLetter(letter + 1)) {
      if (letter != last + 1) {
        if (steps == PackedLetters.MOST_STEPS) {
          return false;
        }
        stepCode[steps] = code;
        stepSize[steps++] = letter - last - 1;
      }
      last = letter;
      code++;
    }
    return true;
  }

  private int lettersOfText() {
    return length - front - middle;
  }

  private long chooseLetters(final int found, final int values, final long plainBits) {
    final long head = Byte.SIZE * (DESCRIPTOR_BYTES + PackedLetters.HEAD_BYTES + (long) steps * PackedLetters.STEP_BYTES
        + front + middle);
    final int bitsOfText = lettersOfText() * width;
    long best = plainBits;
    final long own = head + Byte.SIZE * laneBytes(values, bitsOfText);
    if (own < best) {
      best = own;
      form = LETTERS;
    }
    final long inDictionary =
        head + Byte.SIZE * (DIFFERENT_BYTES + laneBytes(found, bitsOfText)) + (long) values * bits(found - 1L);
    if (inDictionary < best) {
      best = inDictionary;
      form = LETTERS_IN_DICTIONARY;
    }
    return best;
  }

  // ==================== WRITING ====================

  /** Whether the values of the column have the places of their texts, and the texts stand once on the page. */
  boolean isInDictionary() {
    return form == NUMBERS_IN_DICTIONARY || form == LETTERS_IN_DICTIONARY;
  }

  /** Write the descriptor of the column and what belongs to it. */
  void describe(final int found, final RowBytes out) {
    final boolean inDictionary = isInDictionary();
    final boolean asLetters = form >= LETTERS;
    out.append((inDictionary
        ? RowPageLayout.TEXT_PACKED_DICTIONARY
        : 0) | width << RowPageLayout.COLUMN_WIDTH_SHIFT | (asLetters
            ? RowPageLayout.TEXT_LETTERS
            : RowPageLayout.TEXT_NUMBERS | sizeCode(base) << RowPageLayout.TEXT_BASE_SHIFT | (divisor == 1
                ? 0
                : RowPageLayout.TEXT_DIVISOR)),
        DESCRIPTOR_BYTES);
    if (inDictionary) {
      out.append(found, DIFFERENT_BYTES);
    } else if (!asLetters) {
      writeNumberHead(out);
    }
  }

  private void writeNumberHead(final RowBytes out) {
    if (decimal) {
      out.append(largestScale, 1);
      out.append(scaleBits, 1);
    }
    out.append(base, 1 << sizeCode(base));
    if (divisor != 1) {
      out.append(divisor, Integer.BYTES);
    }
  }

  /** Write the numbers of the dictionary. */
  void writeNumbers(final int found, final RowBytes out) {
    out.reserve(SCALE_BYTES + Long.BYTES + laneBytes(found, width));
    writeNumberHead(out);
    for (int left = found; left != 0; left--) {
      numbers[left - 1] = code(left - 1);
    }
    out.appendLane(numbers, 0, found, width);
  }

  /**
   * Write the head of the letters and the letters of the texts.
   *
   * @param order the values whose texts are written, from {@code first} on
   * @param count how many
   */
  void writeLetters(final MemorySegment texts, final long[] textAt, final int[] order, final int first, final int count,
      final RowBytes out) {
    out.reserve(PackedLetters.HEAD_BYTES + (long) steps * PackedLetters.STEP_BYTES + front + middle
        + laneBytes(count, lettersOfText() * width));
    out.append(length | front << PackedLetters.FRONT_SHIFT | between << PackedLetters.BETWEEN_SHIFT
        | (long) middle << PackedLetters.MIDDLE_SHIFT | (long) firstLetter << PackedLetters.FIRST_SHIFT
        | (long) steps << PackedLetters.STEPS_SHIFT, PackedLetters.HEAD_BYTES);
    long letter = firstLetter;
    for (int step = 0; step < steps; step++) {
      out.append(stepCode[step] | stepSize[step] << Byte.SIZE, PackedLetters.STEP_BYTES);
      letter += stepSize[step];
      stepFrom[step] = BYTES * (0x80 - letter - stepCode[step]);
    }
    final long one = textAt[order[first]];
    out.appendText(texts, one, front);
    out.appendText(texts, one + front + between, middle);
    final int back = front + between + middle;
    bit = (long) out.size << 3;
    out.append(0, Long.BYTES);
    for (int text = first; text < first + count; text++) {
      final long at = textAt[order[text]];
      writeLetters(texts, at, front, front + between, out.bytes);
      writeLetters(texts, at, back, length, out.bytes);
    }
    out.size = (int) (bit + 7 >>> 3);
  }

  private void writeLetters(final MemorySegment texts, final long textFrom, final int from, final int to,
      final byte[] target) {
    final int last = length - Long.BYTES;
    int at = from;
    for (int words = to - from + Long.BYTES - 1 >>> 3; words != 0; words--, at += Long.BYTES) {
      // The last word ends with the text, so nothing behind the text is read.
      final int read = Math.min(at, last);
      final long letters = texts.get(LE.LONG, textFrom + read) >>> (at - read << 3);
      long codes = letters - BYTES * firstLetter;
      for (int step = 0; step < steps; step++) {
        codes -= ((letters + stepFrom[step] & HIGH) >>> 7) * stepSize[step];
      }
      // What follows the letters of this part has no code; it is in the high bytes and changes no lower one.
      final int left = to - at;
      final int bits = Math.min(left, Long.BYTES) * width;
      if (left < Long.BYTES) {
        codes &= (1L << (left << 3)) - 1;
      }
      final int place = (int) (bit >>> 3);
      // Behind the last letter are zeros, from the word that was written before.
      LONG.set(target, place, target[place] & 0xFFL | PackedLetters.gather(codes, width) << (bit & 7));
      bit += bits;
    }
  }
}
