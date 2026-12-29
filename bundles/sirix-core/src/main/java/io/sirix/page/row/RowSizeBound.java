/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page.row;

import static io.sirix.page.row.RowPageLayout.bits;

import java.lang.foreign.MemorySegment;
import java.util.Arrays;

/**
 * Fewer bytes than this the body of a row page cannot have (FMT-265). It follows from what the slotted form
 * of the same page needs anyway, the texts and numbers of each path, and costs much less than encoding the
 * page. A page that is far from the row form is told by it.
 *
 * <p>
 * A column of a row page has the values of one path and one value class (FMT-262). So the values of a path
 * that surely have one class are a part of one column.
 */
public final class RowSizeBound {

  private static final int NUMBER_COLUMNS = 1 << 8;
  private static final int TABLE = NUMBER_COLUMNS << 1;

  /** Of the columns of the values, with their descriptors. */
  private long bits;

  /** For each path and class of numbers: its place plus one, how many there are, and the smallest and largest. */
  private final int[] table = new int[TABLE];
  private final long[] keys = new long[NUMBER_COLUMNS];
  private final int[] counts = new int[NUMBER_COLUMNS];
  private final long[] least = new long[NUMBER_COLUMNS];
  private final long[] most = new long[NUMBER_COLUMNS];
  private final long[] divisors = new long[NUMBER_COLUMNS];
  private final int[] columnOf = new int[RowRecords.SLOTS];

  // The texts of the path that is being taken, as long as they may be a packed column (FMT-278).
  private final PackedColumnEncoder packed = new PackedColumnEncoder();
  private final RowBytes texts = new RowBytes(1 << 12);
  private byte[] textArray = texts.bytes;
  private MemorySegment textMemory = MemorySegment.ofArray(textArray); // asking it for its array allocates
  private final long[] textAt = new long[RowRecords.SLOTS];
  private final int[] textLength = new int[RowRecords.SLOTS];
  private final int[] inOrder = new int[RowRecords.SLOTS];
  private int taken;
  private boolean areNumbers;
  private boolean haveOneLength;

  // The times of the path that is being taken, those of the class that came first.
  private int timeClass;
  private int times;
  private long anyTime;
  private long leastTime;
  private long mostTime;
  private long timeDivisor;

  /** A bound of a page of one row. */
  public RowSizeBound() {
    for (int i = 0; i < inOrder.length; i++) {
      inOrder[i] = i;
    }
  }

  /** Start with a page of one row. */
  public void clear() {
    bits = 0;
    times = 0;
    startTexts();
  }

  /** Start with the texts of a path, which {@link #takeText} is told of one by one. */
  public void startTexts() {
    taken = 0;
    texts.size = 0;
    areNumbers = true;
    haveOneLength = true;
  }

  /** Take one of the different texts of a path that is not a time. */
  public void takeText(final MemorySegment memory, final int offset, final int length) {
    if (!areNumbers && !haveOneLength) {
      return;
    }
    areNumbers = areNumbers && WholeNumberText.isNumber(memory, offset, length);
    haveOneLength = haveOneLength && length >= PackedLetters.LEAST_LENGTH && length <= PackedLetters.MOST_LENGTH
        && (taken == 0 || length == textLength[0]);
    if ((areNumbers || haveOneLength) && taken < RowRecords.SLOTS) {
      textAt[taken] = texts.size;
      textLength[taken++] = length;
      texts.reserve(length);
      texts.appendText(memory, offset, length);
    }
  }

  /**
   * What the texts that were taken need at least.
   *
   * @param values how many values the path has, or how many different ones are known
   * @param different how many different texts are known
   * @param isAll whether the column has no others
   * @param plain what the column needs at least if it is not packed
   */
  private long leastBits(final int values, final int different, final boolean isAll, final long plain) {
    if (taken != different || !areNumbers && (!haveOneLength || different < 2 && isAll)) {
      return plain;
    }
    if (textArray != texts.bytes) {
      textArray = texts.bytes;
      textMemory = MemorySegment.ofArray(textArray);
    }
    if (!isAll) {
      // The column can have more texts, and then other heads.
      return Math.min(plain, packed.leastBits(textMemory, textAt, textLength, inOrder, different));
    }
    final long bitsOfForm =
        packed.choose(false, textMemory, textAt, textLength, inOrder, 0, different, values, Long.MAX_VALUE);
    return Math.min(plain, bitsOfForm);
  }

  /** The bytes that the body of the row page has at least. */
  public long bytes() {
    return RowPageLayout.HEADER_BYTES + RowPageLayout.SHAPE_NUMBER_BYTES + valueBytes();
  }

  /** The bytes that the values take in it at least: descriptors, words, dictionaries and texts. */
  public long valueBytes() {
    return bits + 7 >>> 3;
  }

  /**
   * Take the texts of a path: all that the page has and none that is a time.
   *
   * @param values how many there are, at least {@code different}
   * @param all the bytes of all of them
   * @param different how many different ones, at least one
   * @param bytes the bytes of the different ones
   * @param longest the bytes of the longest
   */
  public void addTexts(final int values, final long all, final int different, final long bytes, final int longest) {
    bits += leastBits(values, different, true, RowColumnEncoder.keepsTextsInRows(values, different, all, bytes)
        ? all * Byte.SIZE + ownBits(values, longest)
        : bytes * Byte.SIZE + dictionaryBits(values, different, bytes));
  }

  /** Take some different texts of a path, each of which stands once or more often on the page. */
  public void addSomeTexts(final int different, final long bytes, final int longest) {
    if (different > 0) {
      bits += leastBits(different, different, false, bytes * Byte.SIZE
          + Math.min(ownBits(different, longest), dictionaryBits(different, different, bytes)));
    }
  }

  /**
   * Take a text of a path if it is a time, which is a number on a row page, in a column of its own.
   *
   * @return {@code false} if it stays a text
   */
  public boolean takesTime(final MemorySegment texts, final int offset, final int length) {
    final int found = TimestampText.classOf(texts, offset, length);
    if (found == ValueClass.TEXT) {
      return false;
    }
    final long time = TimestampText.parse(texts, offset, found);
    if (time == TimestampText.NOT_A_TIME) {
      return false;
    }
    if (times == 0) {
      timeClass = found;
      anyTime = time;
      leastTime = time;
      mostTime = time;
      timeDivisor = found == ValueClass.TIME_MILLIS // whose columns never have a divisor
          ? 1
          : 0;
    } else if (found != timeClass) {
      return true;
    }
    times++;
    leastTime = Math.min(leastTime, time);
    mostTime = Math.max(mostTime, time);
    if (timeDivisor != 1) {
      timeDivisor = Math.abs(RowColumnEncoder.commonDivisor(timeDivisor, time - anyTime));
    }
    return true;
  }

  /**
   * End a path whose different texts were asked for times.
   *
   * @param values how many texts the path has
   * @param different how many different ones
   */
  public void addTimes(final int values, final int different) {
    if (times > 0) {
      addColumn(leastTime, mostTime, timeDivisor, times == different
          ? values
          : times);
      times = 0;
    }
  }

  /** In the rows each text has where it ends, seen from the row, and a longer one needs more bits for it. */
  private static long ownBits(final int values, final int longest) {
    return 2L * Byte.SIZE + (long) values * Math.max(1, bits(longest));
  }

  /** In a dictionary each text has where it starts, and each value the number of its text. */
  private static long dictionaryBits(final int values, final int different, final long bytes) {
    return 5L * Byte.SIZE + (long) values * bits(different - 1L) + (different + 1L) * Math.max(1, bits(bytes));
  }

  /**
   * Take the numbers of the page.
   *
   * @param values the numbers
   * @param paths the path of each, above 0
   * @param classes for each number something that differs for each value class, not negative
   * @param count how many there are, at most one for each slot of a page
   */
  public void addNumbers(final long[] values, final int[] paths, final byte[] classes, final int count) {
    Arrays.fill(table, 0);
    int columns = 0;
    for (int i = 0; i < count; i++) {
      final long key = (long) paths[i] << Byte.SIZE | classes[i];
      int slot = RowColumns.place(paths[i], classes[i]) & TABLE - 1;
      int stored;
      while ((stored = table[slot]) != 0 && keys[stored - 1] != key) {
        slot = slot + 1 & TABLE - 1;
      }
      if (stored == 0) {
        if (columns == NUMBER_COLUMNS) {
          return; // Nothing is added, so the bound stays one.
        }
        keys[columns] = key;
        counts[columns] = 0;
        least[columns] = Long.MAX_VALUE;
        most[columns] = Long.MIN_VALUE;
        divisors[columns] = 0;
        stored = ++columns;
        table[slot] = stored;
      }
      final int column = stored - 1;
      columnOf[i] = column;
      counts[column]++;
      least[column] = Math.min(least[column], values[i]);
      most[column] = Math.max(most[column], values[i]);
    }
    for (int i = 0; i < count; i++) {
      final int column = columnOf[i];
      if (divisors[column] != 1) {
        divisors[column] = RowColumnEncoder.commonDivisor(divisors[column], values[i] - least[column]);
      }
    }
    for (int column = 0; column < columns; column++) {
      addColumn(least[column], most[column], divisors[column], counts[column]);
    }
  }

  /**
   * A column of numbers has a descriptor of two bytes and its smallest number in at least one more. The column can have
   * numbers that were not told, so nothing is said of the size of the smallest.
   */
  private void addColumn(final long smallest, final long largest, final long divisor, final int count) {
    bits += 3L * Byte.SIZE + RowColumnEncoder.leastNumberBits(largest - smallest, divisor, count);
  }
}
