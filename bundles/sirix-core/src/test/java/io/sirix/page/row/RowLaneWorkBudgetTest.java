/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page.row;

import io.sirix.budget.EngineWorkCounters;
import io.sirix.budget.WorkCapture;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.Isolated;

import java.util.Arrays;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;

/**
 * FMT-262: a lane takes the shortest form. A width whose codes alone need as many bytes as the best form so far cannot
 * be shorter, because its base needs a byte more; to look at it is work for nothing, in every lane of every page.
 */
@Verifies("FMT-262")
@Isolated
final class RowLaneWorkBudgetTest {

  private static final int ROWS = 8;
  private static final int RECORDS_OF_ROW = 5;

  @Test
  void aWidthThatCannotWinIsNotLookedAt() throws Exception {
    final RowRecords records = new RowRecords();
    final RowSplitter rows = new RowSplitter();
    final long[] right = records.link[RowRecords.RIGHT];
    records.count = ROWS;
    rows.rows = ROWS;
    for (int row = 0; row < ROWS; row++) {
      records.slot[row] = row * RECORDS_OF_ROW;
      rows.firstRecord[row] = row;
      right[row] = records.key(row) + RECORDS_OF_ROW;
    }
    final RowBytes out = new RowBytes(64);
    final RowLaneEncoder encoder = new RowLaneEncoder();
    // Each row is as far from the next: a code of no bits and a base of one byte. With absolute targets a width of one
    // bit has codes of one byte for the eight rows, and a base comes on top.
    WorkCapture.of(EngineWorkCounters.ROW_LANE_WIDTHS)
               .run(() -> encoder.encodeLink(RowRecords.RIGHT, records, rows, out))
               .assertExactly(EngineWorkCounters.ROW_LANE_WIDTHS, 2,
                   "a width that takes as many bytes as the best form without its base");
    assertArrayEquals(new byte[] {0, 4, RECORDS_OF_ROW}, Arrays.copyOf(out.bytes, out.size));
  }
}
