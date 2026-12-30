/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page.row;

import java.util.Arrays;

import static io.sirix.page.row.RowPageLayout.MAX_SHAPES;

/**
 * Which values of the shapes of a page form a column (FMT-262, FMT-264). A <em>place</em> is a value
 * of a shape: all rows of the shape have their value for it side by side in the column. The encoder
 * and the decoder number columns and values with this class, so they cannot differ.
 */
final class RowColumns {

  /** The place has no column: the value is in an overflow page. */
  static final int NO_COLUMN = Character.MAX_VALUE;

  private static final int VALUES = RowRecords.SLOTS;
  private static final int TABLE_BITS = 11;
  private static final int TABLE_SIZE = 1 << TABLE_BITS;
  private static final int HASH_FACTOR = 0x9E37_79B1;

  private int shapes;
  int places;
  /** Whether some place has no column. */
  boolean hasOverflow;
  /** The first place of each shape, and behind the last shape the number of places. */
  final int[] firstPlace = new int[MAX_SHAPES + 1];
  final char[] columnOfPlace = new char[VALUES];
  /** The class of the value, also of one without a column. */
  final int[] classOfPlace = new int[VALUES];
  /** The number of the first value of a place, counted over all columns. */
  final int[] firstValueOfPlace = new int[VALUES];

  int columns;
  final int[] pathOfColumn = new int[VALUES];
  final int[] classOfColumn = new int[VALUES];
  final int[] valuesOfColumn = new int[VALUES];
  /** The number of the first value of a column. */
  final int[] firstValue = new int[VALUES];
  private final int[] table = new int[TABLE_SIZE];

  /**
   * For each field of a shape table its column on the page at hand, plus {@link #firstOfPage}. What is below that is of a page
   * before, so nothing has to be cleared between two pages.
   */
  private int[] columnOfField = new int[0];
  private int firstOfPage = 1;

  /** Forget the page, for the encoder. */
  void clear() {
    Arrays.fill(table, 0);
    clearNumbers();
  }

  /**
   * Forget the page, for a reader.
   *
   * @param fields the fields of the shape table of the next page
   */
  void clear(final int fields) {
    if (columnOfField.length < fields) {
      columnOfField = new int[Math.max(fields, 2 * columnOfField.length)];
    }
    firstOfPage += columns;
    if (firstOfPage > Integer.MAX_VALUE - VALUES) {
      Arrays.fill(columnOfField, 0);
      firstOfPage = 1;
    }
    clearNumbers();
  }

  private void clearNumbers() {
    shapes = 0;
    places = 0;
    columns = 0;
    hasOverflow = false;
    firstPlace[0] = 0;
  }

  /**
   * Take the next shape of the page.
   *
   * @param entries has the {@link ShapeEntry} records of the shape from {@code firstLong} on
   * @param rows the rows of the page with this shape
   */
  void addShape(final long[] entries, final int firstLong, final int records, final int rows) {
    for (int record = 0, entry = firstLong; record < records; record++, entry += ShapeEntry.LONGS) {
      final long head = entries[entry + ShapeEntry.HEAD];
      final int valueClass = ShapeEntry.valueClass(head);
      if (valueClass == ValueClass.NONE) {
        continue;
      }
      classOfPlace[places] = valueClass;
      if (ValueClass.isOverflow(valueClass)) {
        columnOfPlace[places++] = NO_COLUMN;
        hasOverflow = true;
        continue;
      }
      final int column = column(ShapeEntry.pathNodeKey(head), valueClass);
      columnOfPlace[places] = (char) column;
      firstValueOfPlace[places++] = valuesOfColumn[column];
      valuesOfColumn[column] += rows;
    }
    firstPlace[++shapes] = places;
  }

  /**
   * Take the next shape of the page as the shape table has it: the same columns as with {@link #addShape(long[], int, int, int)}
   * for a fraction of the work. It does not number the values and gives no path and no class of a place, which a reader does not need.
   *
   * @param fields has the {@linkplain ShapeStore#fieldOfValue fields} of the values of the shape
   * @param from the first of them
   * @param to behind the last of them
   * @param rows the rows of the page with this shape
   */
  void addShape(final int[] fields, final int from, final int to, final int rows) {
    int place = places;
    for (int value = from; value < to; value++) {
      final int field = fields[value];
      if (field == ShapeStore.NO_FIELD) {
        columnOfPlace[place++] = NO_COLUMN;
        hasOverflow = true;
        continue;
      }
      int column = columnOfField[field >>> ShapeStore.FIELD_SHIFT] - firstOfPage;
      if (column < 0) {
        column = columns++;
        columnOfField[field >>> ShapeStore.FIELD_SHIFT] = firstOfPage + column;
        classOfColumn[column] = field & ShapeStore.CLASS_MASK;
        valuesOfColumn[column] = 0;
      }
      columnOfPlace[place++] = (char) column;
      valuesOfColumn[column] += rows;
    }
    places = place;
    firstPlace[++shapes] = place;
  }

  /** Number the values of each column by themselves, for a reader of a page with packed columns, behind the last shape. */
  void numberValues(final int[] rowsOfShape) {
    Arrays.fill(firstValue, 0, columns, 0);
    for (int shape = 0; shape < shapes; shape++) {
      for (int place = firstPlace[shape]; place < firstPlace[shape + 1]; place++) {
        final int column = columnOfPlace[place];
        if (column != NO_COLUMN) {
          firstValueOfPlace[place] = firstValue[column];
          firstValue[column] += rowsOfShape[shape];
        }
      }
    }
  }

  /** Where the search for a column starts. */
  static int place(final int path, final int valueClass) {
    return (path * 31 + valueClass) * HASH_FACTOR >>> (Integer.SIZE - TABLE_BITS);
  }

  private int column(final int path, final int valueClass) {
    int slot = place(path, valueClass);
    for (int stored; (stored = table[slot]) != 0; slot = (slot + 1) & (TABLE_SIZE - 1)) {
      if (pathOfColumn[stored - 1] == path && classOfColumn[stored - 1] == valueClass) {
        return stored - 1;
      }
    }
    table[slot] = columns + 1;
    pathOfColumn[columns] = path;
    classOfColumn[columns] = valueClass;
    valuesOfColumn[columns] = 0;
    return columns++;
  }

  /**
   * Number the values over all columns, behind the last shape. Only the encoder needs these numbers: a
   * reader finds a value by its row.
   */
  void finish() {
    int next = 0;
    for (int column = 0; column < columns; column++) {
      firstValue[column] = next;
      next += valuesOfColumn[column];
    }
    for (int place = 0; place < places; place++) {
      if (columnOfPlace[place] != NO_COLUMN) {
        firstValueOfPlace[place] += firstValue[columnOfPlace[place]];
      }
    }
  }
}
