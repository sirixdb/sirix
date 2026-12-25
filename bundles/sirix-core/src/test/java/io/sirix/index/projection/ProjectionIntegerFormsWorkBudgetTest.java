/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.index.projection;

import io.sirix.budget.EngineWorkCounters;
import io.sirix.budget.WorkCapture;
import io.sirix.budget.WorkCapture.Captured;
import io.sirix.budget.WorkReport;
import io.sirix.index.projection.IntegerLaneModel.Column;
import io.sirix.index.projection.IntegerLaneModel.Store;
import io.sirix.index.projection.ProjectionIndexScan.ColumnPredicate;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.Isolated;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.ByteArrayOutputStream;
import java.util.Arrays;
import java.util.List;
import java.util.SplittableRandom;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * Work budget for the integer forms of a projection column (FMT-240, work): which loop sums the
 * codes of a lane, and how many places a writer looks at to find a dictionary entry. A wrong choice
 * gives the same sum and the same bytes, only later.
 */
@Isolated
@Verifies("FMT-240")
final class ProjectionIntegerFormsWorkBudgetTest {

  private static final int ROWS = ProjectionIndexRowGroupPage.MAX_ROWS;
  private static final long DIVISOR = 1_000;

  private static WorkReport sum(final Column column) throws Exception {
    final Store store = Store.of(List.of(column.encoded()));
    final Captured<long[]> scan = WorkCapture
                                             .of(EngineWorkCounters.PROJECTION_CODES_SUMMED_BY_WORD,
                                                 EngineWorkCounters.PROJECTION_CODES_SUMMED_IN_PAIRS)
                                             .call(() -> {
                                               final long[] result = {0, 0, Long.MAX_VALUE, Long.MIN_VALUE};
                                               ProjectionColumnSegmentFoldScan.conjunctiveAggregateNumeric(
                                                   store.columns(), new ColumnPredicate[0], 0, result, store.fetcher(),
                                                   ProjectionColumnSegmentFoldScan.AGG_COUNT
                                                       | ProjectionColumnSegmentFoldScan.AGG_SUM);
                                               return Arrays.copyOf(result, 2);
                                             });
    assertArrayEquals(new long[] {ROWS, Arrays.stream(column.values()).sum()}, scan.result());
    return scan.work();
  }

  @ParameterizedTest
  @ValueSource(longs = {1, DIVISOR})
  void aSumTakesTheCheaperLoopForTheWidthOfItsCodes(final long scale) throws Exception {
    for (int width = 1; width <= 28; width++) {
      final long[] values = new long[ROWS];
      final long widest = (1L << width) - 1;
      Arrays.setAll(values, row -> scale * (row * 0x9E3779B1L & widest));
      values[1] = scale * widest;
      final Column column = Column.of(values);
      if (scale == 1) {
        assertEquals(width, column.lane()[8]);
      } else {
        assertEquals(IntegerLaneModel.DIVISOR, column.lane()[8]);
        assertEquals(width, column.lane()[17]);
      }
      final boolean paired = width > 16;
      sum(column).assertExactly(EngineWorkCounters.PROJECTION_CODES_SUMMED_IN_PAIRS, paired
          ? ROWS
          : 0, "codes of " + width + " bits summed by the loop that takes more instructions for them")
                 .assertExactly(EngineWorkCounters.PROJECTION_CODES_SUMMED_BY_WORD, paired
                     ? 0
                     : ROWS, "codes of " + width + " bits summed twice or by the wrong loop");
    }
  }

  /** Cells for which the dictionary is the form taken, spread the ways real columns are. */
  enum Cells {
    STATUS_CODES(8), DAYS_AND_A_SHIFT(200), SMALL_NUMBERS_FAR_APART(256), POWERS_OF_TWO(55), HIGH_BITS_ONLY(
        256), RANDOM_IDENTIFIERS(256);

    private final int entries;

    Cells(final int entries) {
      this.entries = entries;
    }

    long[] rows() {
      final SplittableRandom random = new SplittableRandom(240);
      final long[] distinct = new long[entries];
      for (int i = 0; i < entries; i++) {
        distinct[i] = switch (this) {
          case STATUS_CODES -> new long[] {200, 201, 204, 301, 302, 404, 500, 50_300}[i];
          case DAYS_AND_A_SHIFT -> 1_704_067_200L + 86_400L * i + 7 * (i & 1);
          case SMALL_NUMBERS_FAR_APART -> i == 255
              ? 1L << 50
              : i;
          case POWERS_OF_TWO -> 1L << i;
          case HIGH_BITS_ONLY -> ((long) i << 47) + (i == 255
              ? 1
              : 0);
          case RANDOM_IDENTIFIERS -> random.nextLong() >>> 9;
        };
      }
      final long[] values = new long[ROWS];
      Arrays.setAll(values, row -> distinct[row % entries]);
      return values;
    }
  }

  @ParameterizedTest
  @EnumSource(Cells.class)
  void aWriterLooksAtTwoPlacesPerCellAtMost(final Cells cells) throws Exception {
    final long[] values = cells.rows();
    final Captured<byte[]> written = WorkCapture.of(EngineWorkCounters.PROJECTION_DICTIONARY_SLOTS).call(() -> {
      final ByteArrayOutputStream out = new ByteArrayOutputStream();
      ProjectionIntegerForms.encode(out, values, ROWS);
      return out.toByteArray();
    });
    assertArrayEquals(IntegerLaneModel.dictionary(values), written.result());
    // Once per cell, and once per entry for its position in the sorted dictionary.
    final long searches = ROWS + cells.entries;
    written.work()
           .assertBetween(EngineWorkCounters.PROJECTION_DICTIONARY_SLOTS, searches, 2 * searches,
               "a search that passes more entries the more there are");
  }

  /** One distinct cell more than a dictionary may have ends the search, not the last cell. */
  @Test
  void aWriterStopsAtTheFirstEntryTooMany() throws Exception {
    final long[] values = new long[ROWS];
    Arrays.setAll(values, row -> 1_700_000_000_000L + 37_000L * row + row % 7);
    final Captured<byte[]> written = WorkCapture.of(EngineWorkCounters.PROJECTION_DICTIONARY_SLOTS).call(() -> {
      final ByteArrayOutputStream out = new ByteArrayOutputStream();
      ProjectionIntegerForms.encode(out, values, ROWS);
      return out.toByteArray();
    });
    assertArrayEquals(IntegerLaneModel.plain(values), written.result());
    written.work()
           .assertBetween(EngineWorkCounters.PROJECTION_DICTIONARY_SLOTS, 0, 2 * 257,
               "a search for entries that goes on after the dictionary is full");
  }
}
