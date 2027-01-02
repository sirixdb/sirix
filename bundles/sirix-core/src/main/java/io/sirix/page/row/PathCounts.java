/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page.row;

/**
 * How many elements of each path a row has so far, for rule 8 of FMT-261. A table with open addressing that is never cleared: a place counts as
 * free when it was written for another row.
 */
final class PathCounts {

  private static final int PLACES = 2 * RowRecords.SLOTS;

  private final int[] paths = new int[PLACES];
  private final int[] counts = new int[PLACES];
  /** The row for which a place was written, counted over all pages from 1 on. */
  private final long[] rowOfPlace = new long[PLACES];
  private long rowsOfPagesInFront;

  /**
   * How many elements with the path were added to a row.
   *
   * @param row the number of the row on the page, from 1 on. Rows come one after the other
   */
  int get(final int row, final int path) {
    final int place = place(row, path);
    return rowOfPlace[place] == rowsOfPagesInFront + row
        ? counts[place]
        : 0;
  }

  /** Add an element to a row. */
  void add(final int row, final int path) {
    final int place = place(row, path);
    if (rowOfPlace[place] != rowsOfPagesInFront + row) {
      rowOfPlace[place] = rowsOfPagesInFront + row;
      paths[place] = path;
      counts[place] = 0;
    }
    counts[place]++;
  }

  /** The page is divided, into so many rows. */
  void endPage(final int rows) {
    rowsOfPagesInFront += rows;
  }

  /** Where the path is, or the free place where it goes. */
  private int place(final int row, final int path) {
    int place = (path * 0x9E37_79B9 >>> 16) & PLACES - 1;
    while (rowOfPlace[place] == rowsOfPagesInFront + row && paths[place] != path) {
      place = place + 1 & PLACES - 1;
    }
    return place;
  }
}
