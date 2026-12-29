/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page.row;

import java.lang.foreign.MemorySegment;
import java.util.Arrays;

import static io.sirix.page.row.RowPageLayout.bits;
import static io.sirix.page.row.RowPageLayout.numberBits;
import static io.sirix.page.row.RowPageLayout.sizeCode;

/**
 * Collects the values of a page into columns and chooses the form of each (FMT-262, FMT-263).
 */
final class RowColumnEncoder {

  private static final int VALUES = RowRecords.SLOTS;
  private static final int TEXT_TABLE = 2 * VALUES;

  final RowColumns columns = new RowColumns();
  final int[] widthOfColumn = new int[VALUES];
  /** The rows keep the texts of the column themselves. */
  final boolean[] ownTexts = new boolean[VALUES];

  /** For each value its number, or where its text is; column by column. */
  private final long[] numbers = new long[VALUES];
  private final int[] lengths = new int[VALUES];
  /** For each value what the words of the rows hold. For an own text it is its end. */
  final long[] codes = new long[VALUES];
  /** Where the own text of a value starts. */
  final long[] ownStart = new long[VALUES];

  /** Different texts of the columns with a dictionary, in the place of their column. */
  private final int[] different = new int[VALUES];
  private final int[] differentOfColumn = new int[VALUES];
  private final long[] bytesOfDictionary = new long[VALUES];
  private final int[] tableOfTexts = new int[TEXT_TABLE];
  private final long[] offsets = new long[VALUES + 1];

  /** The own texts of the page and how many bits a start takes; no bits without own texts. */
  int startBits;
  private long ownBytes;
  /** The bytes of all texts of the page; the body has at most these. */
  long bytesOfTexts;

  /** Find the columns and put every value into its own. */
  void collect(final RowRecords records, final RowSplitter rows) {
    final ShapeBatch shapes = rows.shapes;
    columns.clear();
    for (int shape = 0; shape < shapes.size; shape++) {
      columns.addShape(shapes.entries, shapes.firstRecord[shape] * ShapeEntry.LONGS, shapes.records(shape),
          rows.rowsOfShape[shape]);
    }
    columns.finish();
    bytesOfTexts = 0;
    for (int row = 0; row < rows.rows; row++) {
      int place = columns.firstPlace[rows.shapeOfRow[row]];
      for (int record = rows.firstRecord[row]; record < rows.firstRecord[row + 1]; record++) {
        final int valueClass = records.valueClass[record];
        if (valueClass == ValueClass.NONE) {
          continue;
        }
        if (columns.columnOfPlace[place] != RowColumns.NO_COLUMN) {
          final int value = columns.firstValueOfPlace[place] + rows.rankOfRow[row];
          if (ValueClass.isBytes(valueClass)) {
            numbers[value] = records.textAt[record];
            lengths[value] = records.textLength[record];
            bytesOfTexts += records.textLength[record];
          } else {
            numbers[value] = records.number[record];
          }
        }
        place++;
      }
    }
  }

  /** Decide which texts the rows keep, lay these out and write the width of their starts. */
  void placeTexts(final RowSplitter rows, final MemorySegment texts, final RowBytes out) {
    boolean own = false;
    for (int column = 0; column < columns.columns; column++) {
      ownTexts[column] = false;
      if (ValueClass.isBytes(columns.classOfColumn[column])) {
        findDifferent(column, texts);
        own |= ownTexts[column];
      }
    }
    ownBytes = 0;
    startBits = 0;
    if (!own) {
      return;
    }
    for (int row = 0; row < rows.rows; row++) {
      final int shape = rows.shapeOfRow[row];
      final long start = ownBytes;
      for (int place = columns.firstPlace[shape]; place < columns.firstPlace[shape + 1]; place++) {
        final int column = columns.columnOfPlace[place];
        if (column != RowColumns.NO_COLUMN && ownTexts[column]) {
          final int value = columns.firstValueOfPlace[place] + rows.rankOfRow[row];
          ownStart[value] = ownBytes;
          ownBytes += lengths[value];
          codes[value] = ownBytes;
          widthOfColumn[column] = Math.max(widthOfColumn[column], bits(ownBytes - start));
        }
      }
    }
    startBits = Math.max(1, bits(ownBytes));
    out.append(startBits, 1);
  }

  /**
   * Whether a column has its texts in the rows and no dictionary, which has to save a fifth: a text beside the others
   * of its row is found without a jump.
   */
  static boolean keepsTextsInRows(final int values, final int different, final long all, final long bytesOfDifferent) {
    return different == values || bytesOfDifferent * 10 > all * 8;
  }

  /** Number the different texts of a column in the order of first use. */
  private void findDifferent(final int column, final MemorySegment texts) {
    final int first = columns.firstValue[column];
    final int values = columns.valuesOfColumn[column];
    final int mask = Math.min(TEXT_TABLE, Integer.highestOneBit(values) << 2) - 1;
    Arrays.fill(tableOfTexts, 0, mask + 1, 0);
    int found = 0;
    long all = 0;
    long kept = 0;
    for (int value = first; value < first + values; value++) {
      final int length = lengths[value];
      int slot = (int) RowBytes.hash(texts, numbers[value], length) & mask;
      int stored;
      while ((stored = tableOfTexts[slot]) != 0) {
        final int other = different[first + stored - 1];
        if (lengths[other] == length && RowBytes.isEqual(texts, numbers[value], numbers[other], length)) {
          break;
        }
        slot = slot + 1 & mask;
      }
      if (stored == 0) {
        different[first + found++] = value;
        stored = found;
        tableOfTexts[slot] = stored;
        kept += length;
      }
      codes[value] = stored - 1;
      all += length;
    }
    if (keepsTextsInRows(values, found, all, kept)) {
      ownTexts[column] = true;
      widthOfColumn[column] = 1;
    } else {
      widthOfColumn[column] = bits(found - 1L);
      differentOfColumn[column] = found;
      bytesOfDictionary[column] = kept;
    }
  }

  /** Write the descriptor of every column and turn numbers into codes. */
  void describe(final RowBytes out) {
    for (int column = 0; column < columns.columns; column++) {
      if (!ValueClass.isBytes(columns.classOfColumn[column])) {
        describeNumbers(column, out);
      } else if (ownTexts[column]) {
        out.append(RowPageLayout.TEXT_OWN | widthOfColumn[column] << RowPageLayout.COLUMN_WIDTH_SHIFT, 2);
      } else {
        out.append(widthOfColumn[column] << RowPageLayout.COLUMN_WIDTH_SHIFT, 2);
        out.append(offsetBits(column), 1);
        out.append(differentOfColumn[column], 2);
      }
    }
  }

  /** The bytes that the words of the values, the dictionaries and the texts take at least, once described. */
  long leastBytesOfValues() {
    long bits = 0;
    long texts = ownBytes;
    for (int column = 0; column < columns.columns; column++) {
      bits += (long) columns.valuesOfColumn[column] * widthOfColumn[column];
      if (ValueClass.isBytes(columns.classOfColumn[column]) && !ownTexts[column]) {
        bits += (differentOfColumn[column] + 1L) * offsetBits(column);
        texts += bytesOfDictionary[column];
      }
    }
    return texts + (bits + 7 >>> 3);
  }

  private int offsetBits(final int column) {
    return Math.max(1, bits(bytesOfDictionary[column]));
  }

  private void describeNumbers(final int column, final RowBytes out) {
    final int first = columns.firstValue[column];
    final int end = first + columns.valuesOfColumn[column];
    long least = Long.MAX_VALUE;
    long most = Long.MIN_VALUE;
    for (int value = first; value < end; value++) {
      least = Math.min(least, numbers[value]);
      most = Math.max(most, numbers[value]);
    }
    final long range = most - least;
    int width = numberBits(range);
    long divisor = 1;
    if (range > 0 && columns.classOfColumn[column] != ValueClass.TIME_MILLIS) {
      final long common = commonDivisor(first, end, least);
      if (common <= RowPageLayout.MAX_DIVISOR) {
        final int narrow = numberBits(range / common);
        // A divisor costs four bytes on the page and a multiplication with every read.
        if ((long) (width - narrow) * (end - first) > 40) {
          width = narrow;
          divisor = common;
        }
      }
    }
    final int size = sizeCode(least);
    out.append(size | (divisor > 1
        ? RowPageLayout.NUMBER_DIVISOR
        : 0) | width << RowPageLayout.COLUMN_WIDTH_SHIFT, 2);
    out.append(least, 1 << size);
    if (divisor > 1) {
      out.append(divisor, Integer.BYTES);
      for (int value = first; value < end; value++) {
        codes[value] = (numbers[value] - least) / divisor;
      }
    } else {
      for (int value = first; value < end; value++) {
        codes[value] = numbers[value] - least;
      }
    }
    widthOfColumn[column] = width;
  }

  private long commonDivisor(final int first, final int end, final long least) {
    long common = 0;
    for (int value = first; value < end && common != 1; value++) {
      common = commonDivisor(common, numbers[value] - least);
    }
    return common;
  }

  /** The largest divisor of two numbers, with a sign that means nothing; that of 0 and a number is the number. */
  static long commonDivisor(final long one, final long other) {
    long common = one;
    long rest = other;
    while (rest != 0) {
      final long next = common % rest;
      common = rest;
      rest = next;
    }
    return common;
  }

  /**
   * The bits that a column of whole numbers takes at least, without its descriptor.
   *
   * @param range the largest less the smallest number
   * @param common the largest divisor of all distances from the smallest number
   */
  static long leastNumberBits(final long range, final long common, final int values) {
    final long all = (long) numberBits(range) * values;
    return range > 0 && common > 1 && common <= RowPageLayout.MAX_DIVISOR
        ? Math.min(all, (long) numberBits(range / common) * values + Integer.SIZE)
        : all;
  }

  /** Write the dictionaries, and behind them the texts that the rows keep. */
  void writeTexts(final RowSplitter rows, final MemorySegment texts, final RowBytes out) {
    for (int column = 0; column < columns.columns; column++) {
      if (ValueClass.isBytes(columns.classOfColumn[column]) && !ownTexts[column]) {
        writeDictionary(column, texts, out);
      }
    }
    if (startBits == 0) {
      return;
    }
    for (int row = 0; row < rows.rows; row++) {
      final int shape = rows.shapeOfRow[row];
      for (int place = columns.firstPlace[shape]; place < columns.firstPlace[shape + 1]; place++) {
        final int column = columns.columnOfPlace[place];
        if (column != RowColumns.NO_COLUMN && ownTexts[column]) {
          final int value = columns.firstValueOfPlace[place] + rows.rankOfRow[row];
          out.appendText(texts, numbers[value], lengths[value]);
        }
      }
    }
  }

  private void writeDictionary(final int column, final MemorySegment texts, final RowBytes out) {
    final int first = columns.firstValue[column];
    final int found = differentOfColumn[column];
    offsets[0] = 0;
    for (int text = 0; text < found; text++) {
      offsets[text + 1] = offsets[text] + lengths[different[first + text]];
    }
    out.appendLane(offsets, 0, found + 1, offsetBits(column));
    for (int text = 0; text < found; text++) {
      final int value = different[first + text];
      out.appendText(texts, numbers[value], lengths[value]);
    }
  }
}
