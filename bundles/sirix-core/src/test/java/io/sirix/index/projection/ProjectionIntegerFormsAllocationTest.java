/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.index.projection;

import io.sirix.budget.ZeroAllocationBudget;
import io.sirix.budget.ZeroAllocationBudget.Lane;
import io.sirix.index.projection.IntegerLaneModel.Column;
import io.sirix.index.projection.IntegerLaneModel.Store;
import io.sirix.index.projection.ProjectionIndexRowGroupCodec.Cursor;
import io.sirix.index.projection.ProjectionIndexScan.ColumnPredicate;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.parallel.Isolated;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.lang.foreign.Arena;
import java.lang.foreign.MemorySegment;
import java.util.Arrays;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * Decoding a row group's integer lane into a slab, and folding a whole column from its segments,
 * allocate nothing, whatever the form (CONV-306).
 */
@Isolated
@Verifies("FMT-240")
final class ProjectionIntegerFormsAllocationTest {

  private static final int ROWS = ProjectionIndexRowGroupPage.MAX_ROWS;

  enum Form {
    PLAIN(20), DIVISOR(IntegerLaneModel.DIVISOR), DICTIONARY(IntegerLaneModel.DICTIONARY);

    private final int selector;

    Form(final int selector) {
      this.selector = selector;
    }

    Column column() {
      final long[] values = new long[ROWS];
      for (int row = 0; row < ROWS; row++) {
        values[row] = switch (this) {
          case PLAIN -> row * 1_009L + (row & 1);
          case DIVISOR -> row * 60_000L;
          case DICTIONARY -> 1L << row % 50;
        };
      }
      return Column.of(values);
    }
  }

  @ParameterizedTest
  @EnumSource(Form.class)
  void decodingALaneAllocatesNothing(final Form form) throws Exception {
    final byte[] lane = form.column().lane();
    assertEquals(form.selector, lane[8]);
    try (Arena arena = Arena.ofConfined()) {
      final MemorySegment slab = arena.allocate(8L * ROWS, 64);
      // The cursor is the caller's; it is reused so that only the decoder's own work is measured.
      final Cursor cursor = new Cursor(lane, 0);
      ZeroAllocationBudget.assertAllocatesNothing(Lane.NO_TOP_TIER, "decoding a " + form + " lane", 2_000, 3,
          (operations, plantedObjects) -> {
            long read = 0;
            for (int i = 0; i < operations; i++) {
              cursor.skip(-cursor.position());
              ProjectionIndexRowGroupCodec.decodeForBitPackedColumnInto(cursor, ROWS, slab, 0);
              read++;
              if (i < plantedObjects) {
                ZeroAllocationBudget.plant();
              }
            }
            return read;
          });
    }
  }

  @ParameterizedTest
  @EnumSource(Form.class)
  void foldingAColumnAllocatesNothing(final Form form) throws Exception {
    final Column column = form.column();
    assertEquals(form.selector, column.lane()[8]);
    final Store store = Store.of(List.of(column.encoded(), column.encoded()));
    final ColumnPredicate[] none = {};
    final long[] fold = new long[4];
    ZeroAllocationBudget.assertAllocatesNothing(Lane.NO_TOP_TIER, "folding a " + form + " column", 500, 3,
        (operations, plantedObjects) -> {
          long read = 0;
          for (int i = 0; i < operations; i++) {
            Arrays.fill(fold, 0);
            ProjectionColumnSegmentFoldScan.conjunctiveAggregateNumeric(store.columns(), none, 0, fold, store.fetcher(),
                ProjectionColumnSegmentFoldScan.AGG_COUNT | ProjectionColumnSegmentFoldScan.AGG_SUM);
            read += fold[0] == 2 * ROWS
                ? 1
                : 0;
            if (i < plantedObjects) {
              ZeroAllocationBudget.plant();
            }
          }
          return read;
        });
  }
}
