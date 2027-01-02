/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page.row;

import io.sirix.spec.Verifies;
import org.junit.jupiter.api.Test;

import java.util.Arrays;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * FMT-262: the columns of a page are numbered in the order in which its shapes name them, whatever pages the thread has read before. A
 * reader counts the columns of all of its pages in one int, and a server that runs for months gets to the end of it.
 */
@Verifies("FMT-262")
final class RowColumnsLongRunTest {

  private static final int FIELDS = 80;

  private static int[] fields(final int... numbers) {
    return Arrays.stream(numbers).map(field -> field << ShapeStore.FIELD_SHIFT | ValueClass.INTEGER).toArray();
  }

  private static int[] columnsOfPage(final RowColumns columns, final int... numbers) {
    columns.clear(FIELDS);
    columns.addShape(fields(numbers), 0, numbers.length, 1);
    final int[] found = new int[numbers.length];
    for (int place = 0; place < numbers.length; place++) {
      found[place] = columns.columnOfPlace[place];
    }
    return found;
  }

  @Test
  void theColumnsAreRightAfterTwoBillionOthers() {
    // The pages around the end start at every distance from it that a page can have.
    for (int distance = -3; distance <= RowRecords.SLOTS + 3; distance++) {
      final RowColumns columns = new RowColumns();
      assertArrayEquals(new int[] {0, 1, 2}, columnsOfPage(columns, 5, 6, 7));
      // As if the pages up to here had so many columns.
      columns.columns = Integer.MAX_VALUE - 4 - distance - RowRecords.SLOTS / 2;
      for (int page = 0; page < 3 * RowRecords.SLOTS / 4; page++) {
        final int first = page % 30;
        final int late = 40 + page / 20; // a field that no page had until now
        assertArrayEquals(new int[] {0, 1, 2, 3, 0}, columnsOfPage(columns, first + 1, late, first, first + 9, first + 1),
            "page " + page + " at distance " + distance);
        assertEquals(4, columns.columns);
      }
    }
  }

  /** The fields of a table can be ten thousand, and a page uses a few. Going to the next page costs nothing for the others. */
  @Test
  void theNextPageClearsNothing() {
    final RowColumns columns = new RowColumns();
    columnsOfPage(columns, 5, 6, 7);
    final int[] before = columns.columnOfField.clone();
    columns.clear(FIELDS);
    assertArrayEquals(before, columns.columnOfField);
    assertEquals(0, columns.columns);
  }
}
