/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page.row;

import static io.sirix.page.row.RowPageLayout.bits;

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
  private int[] columnOf = new int[0];

  /** Start with a page of one row. */
  public void clear() {
    bits = 0;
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
   * Take the texts of a path.
   *
   * @param values how many there are, at least {@code different}
   * @param different how many different ones
   * @param bytes the bytes of the different ones
   * @param longest the bytes of the longest
   */
  public void addTexts(final int values, final int different, final long bytes, final int longest) {
    if (different == 0) {
      return;
    }
    bits += bytes * Byte.SIZE + (different == values
        ? ownBits(values, longest)
        : Math.min(ownBits(values, longest), dictionaryBits(values, different, bytes)));
  }

  /** Take different texts of a path, each of which stands once or more often on the page. */
  public void addSomeTexts(final int different, final long bytes, final int longest) {
    if (different > 0) {
      bits += bytes * Byte.SIZE
          + Math.min(ownBits(different, longest), dictionaryBits(different, different, bytes));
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
   * @param classes for each number something that differs for each value class, 0 to 255
   * @param count how many there are
   */
  public void addNumbers(final long[] values, final int[] paths, final byte[] classes, final int count) {
    Arrays.fill(table, 0);
    if (columnOf.length < count) {
      columnOf = new int[Math.max(count, RowRecords.SLOTS)];
    }
    int columns = 0;
    for (int i = 0; i < count; i++) {
      final long key = (long) paths[i] << Byte.SIZE | classes[i] & 0xFF;
      int slot = (int) (key * 0x9E37_79B9_7F4A_7C15L >>> 32) & TABLE - 1;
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
      bits += 3L * Byte.SIZE
          + RowColumnEncoder.leastNumberBits(most[column] - least[column], divisors[column], counts[column]);
    }
  }
}
