/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page.row;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;

/** A reader that goes from one run to another of the same shape keeps what it has of the shape. */
final class RowPageRunTest {

  @Test
  void runsAreOfOneShapeIfTheirShapeIsTheSameWhateverElseTheySay() {
    final long[] runs = new long[24];
    for (int i = 0; i < runs.length; i++) {
      final long shape = i % 3 * 511L;
      runs[i] = RowPage.RUN_PRESENT | shape << RowPage.RUN_SHAPE_SHIFT | (long) (i * 37 & 0x3FF) << RowPage.RUN_FIRST_SHIFT
          | (long) (i * 41 & 0x3FF) << RowPage.RUN_LAST_SHIFT | i * 13L & 0x3FF;
    }
    for (final long run : runs) {
      for (final long other : runs) {
        assertEquals(RowPage.shape(run) == RowPage.shape(other), RowPage.isOfOneShape(run, other));
      }
    }
  }
}
