/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.index.projection;

import io.sirix.index.projection.IntegerLaneModel.Column;
import io.sirix.index.projection.IntegerLaneModel.Store;
import io.sirix.index.projection.ProjectionIndexScan.ColumnPredicate;
import io.sirix.index.projection.ProjectionIndexScan.Op;
import io.sirix.index.projection.ProjectionIndexScan.PredicateTree;
import io.sirix.index.projection.ProjectionIntegerForms.Bound;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.Arrays;
import java.util.List;
import java.util.TreeSet;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.stream.IntStream;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The direct scan over a column whose row groups are coded in the new forms answers every
 * comparison like a loop over the values, for literals below, on, between and beyond the cells.
 */
@Verifies("FMT-240")
final class ProjectionIntegerFormsScanTest {

  private static final int ROWS = ProjectionIndexRowGroupPage.MAX_ROWS;

  /** A row group of each kind of lane; {@code selector} is what the writer has to choose for it. */
  enum Lane {
    PLAIN(13), NARROW_DIVISOR(IntegerLaneModel.DIVISOR), WIDE_DIVISOR(IntegerLaneModel.DIVISOR), DICTIONARY(
        IntegerLaneModel.DICTIONARY);

    private final int selector;

    Lane(final int selector) {
      this.selector = selector;
    }

    Column column(final boolean gaps) {
      final long[] values = new long[ROWS];
      final boolean[] present = new boolean[ROWS];
      for (int row = 0; row < ROWS; row++) {
        values[row] = switch (this) {
          case PLAIN -> 5L * row + (row & 1);
          case NARROW_DIVISOR -> -7_000 + 700L * (row % 23);
          case WIDE_DIVISOR -> 1_000L * (row * 65_537L % 16_777_213);
          case DICTIONARY -> -3 + (1L << 3 * (row % 14));
        };
        present[row] = !gaps || row % 5 != 0;
      }
      final Column column = new Column(ProjectionIndexRowGroupPage.COLUMN_KIND_NUMERIC_LONG, values, gaps
          ? present
          : null);
      assertEquals(selector, column.lane()[8], name());
      return column;
    }
  }

  @ParameterizedTest
  @EnumSource(Lane.class)
  void everyComparisonAnswersLikeALoop(final Lane lane) {
    for (final boolean gaps : new boolean[] {false, true}) {
      // The second row group is coded otherwise, so its literals are others too.
      final List<Column> groups = List.of(lane.column(gaps), Lane.values()[(lane.ordinal() + 1) % 4].column(!gaps));
      final Store store = Store.of(groups.stream().map(Column::encoded).toList());
      final long[] sorted = Arrays.stream(groups.getFirst().values()).sorted().distinct().toArray();
      final TreeSet<Long> literals = new TreeSet<>(List.of(Long.MIN_VALUE, Long.MAX_VALUE, 0L));
      for (final int at : new int[] {0, 1, sorted.length / 2, sorted.length - 2, sorted.length - 1}) {
        literals.addAll(List.of(sorted[at] - 1, sorted[at], sorted[at] + 1));
      }
      for (final long low : literals) {
        for (final Op op : new Op[] {Op.GT, Op.LT, Op.GE, Op.LE, Op.EQ, Op.NE}) {
          assertScan(store, groups, new ColumnPredicate[] {ColumnPredicate.numeric(0, op, low)});
        }
        for (final long high : literals.tailSet(low)) {
          for (final Op from : new Op[] {Op.GT, Op.GE}) {
            for (final Op to : new Op[] {Op.LT, Op.LE}) {
              assertScan(store, groups, new ColumnPredicate[] {ColumnPredicate.numericBetween(0, from, low, to, high)});
            }
          }
        }
      }
      assertScan(store, groups, new ColumnPredicate[0]);
    }
  }

  @ParameterizedTest
  @ValueSource(longs = {42, -42})
  void aConstantColumnAnswersLikeALoop(final long cell) {
    final long[] values = new long[ROWS];
    Arrays.fill(values, cell);
    final boolean[] present = new boolean[ROWS];
    for (int row = 0; row < ROWS; row++) {
      present[row] = row % 5 != 0;
    }
    final long[] others = new long[100];
    Arrays.fill(others, 2 * cell);
    final List<Column> groups =
        List.of(Column.of(values), new Column(ProjectionIndexRowGroupPage.COLUMN_KIND_NUMERIC_LONG, values, present),
            Column.of(others), Lane.PLAIN.column(true));
    groups.subList(0, 3).forEach(group -> assertEquals(0, group.lane()[8]));
    final Store store = Store.of(groups.stream().map(Column::encoded).toList());
    assertScan(store, groups, new ColumnPredicate[0]);
    for (final Op op : new Op[] {Op.GT, Op.EQ, Op.NE}) {
      assertScan(store, groups, new ColumnPredicate[] {ColumnPredicate.numeric(0, op, cell)});
    }
  }

  /** The filter keeps only rows without a value, so the constant must not become an extreme. */
  @Test
  void aConstantThatNoKeptRowHoldsIsNoExtreme() {
    final byte kind = ProjectionIndexRowGroupPage.COLUMN_KIND_NUMERIC_LONG;
    final ProjectionIndexRowGroupPage page = new ProjectionIndexRowGroupPage(new byte[] {kind, kind});
    final boolean[] no = new boolean[2];
    for (int row = 0; row < 100; row++) {
      final boolean has = row % 2 == 0;
      page.appendRow(row + 1L, new long[] {has
          ? 42
          : 0, row % 2}, no, new String[2], new boolean[] {has, true}, no, no, no);
    }
    final Store store = Store.of(List.of(ProjectionIndexColumnSegmentCodec.encode(page.serialize())));
    final long[] result = {0, 0, Long.MAX_VALUE, Long.MIN_VALUE};
    ProjectionColumnSegmentFoldScan.conjunctiveAggregateNumeric(store.columns(),
        new ColumnPredicate[] {ColumnPredicate.numeric(1, Op.EQ, 1)}, 0, result, store.fetcher());
    assertArrayEquals(new long[] {0, 0, Long.MAX_VALUE, Long.MIN_VALUE}, result);
  }

  /**
   * Row group of {@code kinds} whose cell in {@code row} and {@code column} is
   * {@code cells[column][row]}.
   */
  private static Store twoColumns(final byte[] kinds, final long[][] cells, final boolean[] present) {
    final ProjectionIndexRowGroupPage page = new ProjectionIndexRowGroupPage(kinds);
    final boolean[] no = new boolean[2];
    for (int row = 0; row < cells[0].length; row++) {
      page.appendRow(row + 1L, new long[] {cells[0][row], cells[1][row]}, no, new String[2], present, no, no, no);
    }
    return Store.of(List.of(ProjectionIndexColumnSegmentCodec.encode(page.serialize())));
  }

  @Test
  void aConstantIsCountedOnlyInTheRowsAnotherColumnKeeps() {
    final long[] constant = new long[100];
    Arrays.fill(constant, 42);
    final long[] numbers = new long[100];
    Arrays.setAll(numbers, row -> row);
    final byte kind = ProjectionIndexRowGroupPage.COLUMN_KIND_NUMERIC_LONG;
    final Store store =
        twoColumns(new byte[] {kind, kind}, new long[][] {constant, numbers}, new boolean[] {true, true});
    final long[] result = {0, 0, Long.MAX_VALUE, Long.MIN_VALUE};
    ProjectionColumnSegmentFoldScan.conjunctiveAggregateNumeric(store.columns(),
        new ColumnPredicate[] {ColumnPredicate.numeric(1, Op.LT, 7)}, 0, result, store.fetcher());
    assertArrayEquals(new long[] {7, 7 * 42, 42, 42}, result);
  }

  /** Without a value in the filtered column a row group is skipped, and its bits are not read. */
  @Test
  void aRowGroupWithoutAValueInTheFilteredColumnIsNotReadBehindItsPresence() {
    final byte flag = ProjectionIndexRowGroupPage.COLUMN_KIND_BOOLEAN;
    final Store store = twoColumns(new byte[] {ProjectionIndexRowGroupPage.COLUMN_KIND_NUMERIC_LONG, flag},
        new long[][] {new long[100], new long[100]}, new boolean[] {true, false});
    final byte[][] segments = store.columns().columnBytes(1, store.fetcher());
    // The head, the bounds and the marker that no row has a value.
    segments[0] = Arrays.copyOf(segments[0], IntegerLaneModel.LANE_OFFSET);
    assertEquals(0, ProjectionColumnSegmentFoldScan.conjunctiveCount(store.columns(),
        new ColumnPredicate[] {ColumnPredicate.booleanEq(1, false)}, store.fetcher()));
  }

  /** Decimal digits of doubles are no integer lane, whatever this thread has read before. */
  @Test
  void aDecimalLaneMakesTheDirectScanDecline() {
    final Store integers = Store.of(List.of(Lane.DICTIONARY.column(false).encoded()));
    final long[] prices = new long[ROWS];
    Arrays.setAll(prices, row -> ProjectionDoubleEncoding.encode((7 * row + 1) / 100.0));
    final Column column = new Column(ProjectionIndexRowGroupPage.COLUMN_KIND_NUMERIC_DOUBLE, prices, null);
    assertEquals(ProjectionAlpEncoding.WIDTH_ESCAPE_ALP, column.lane()[8]);
    final Store decimals = Store.of(List.of(column.encoded()));
    final ColumnPredicate[] none = {};
    for (int time = 0; time < 2; time++) {
      assertTrue(ProjectionColumnSegmentFoldScan.eligible(integers.columns(), none, 0, integers.fetcher()));
      assertFalse(ProjectionColumnSegmentFoldScan.eligible(decimals.columns(), none, 0, decimals.fetcher()));
    }
  }

  /** The state of a scan stays with its thread: filters of other widths follow one another. */
  @Test
  void filtersOfGrowingAndShrinkingWidthOnANewThread() throws Exception {
    final Store store = Store.of(List.of(Lane.WIDE_DIVISOR.column(false).encoded()));
    final long[] sorted = Arrays.stream(Lane.WIDE_DIVISOR.column(false).values()).sorted().toArray();
    try (ExecutorService thread = Executors.newSingleThreadExecutor()) {
      for (final int width : new int[] {0, 1, 3, 2, 5, 1}) {
        final ColumnPredicate[] filter =
            IntStream.range(0, width)
                     .mapToObj(place -> ColumnPredicate.numeric(0, Op.GE, sorted[100 * (place + 1)]))
                     .toArray(ColumnPredicate[]::new);
        final long left = Arrays.stream(sorted).filter(value -> width == 0 || value >= sorted[100 * width]).count();
        assertEquals(left,
            thread.submit(
                () -> ProjectionColumnSegmentFoldScan.conjunctiveCount(store.columns(), filter, store.fetcher())).get(),
            width + " predicates");
      }
    }
  }

  @Test
  void everyRowGroupIsReadWithItsOwnDictionary() {
    final List<Column> groups = IntStream.range(0, 3).mapToObj(group -> {
      final long[] values = new long[ROWS];
      Arrays.setAll(values, row -> 1_000L * group + (1L << 4 * (row % 7) + group));
      return Column.of(values);
    }).toList();
    groups.forEach(group -> assertEquals(IntegerLaneModel.DICTIONARY, group.lane()[8]));
    final Store store = Store.of(groups.stream().map(Column::encoded).toList());
    assertScan(store, groups, new ColumnPredicate[0]);
    assertScan(store, groups, new ColumnPredicate[] {ColumnPredicate.numeric(0, Op.GT, 1_001)});
  }

  /**
   * A row group whose bounds exclude the predicate is skipped by its bounds alone: whatever stands
   * behind them is neither read nor checked. The same damage is refused as soon as a row group is
   * read.
   */
  @ParameterizedTest
  @EnumSource(Lane.class)
  void aPrunedRowGroupIsNotReadBehindItsBounds(final Lane lane) {
    final Column column = lane.column(false);
    final Store store = Store.of(List.of(column.encoded()));
    final byte[] segment = store.columns().columnBytes(0, store.fetcher())[0];
    // Behind the two bounds; 255 is no presence marker and no selector.
    Arrays.fill(segment, 23, segment.length, (byte) 0xFF);
    final ColumnPredicate[] beyond = {ColumnPredicate.numeric(0, Op.GT, Long.MAX_VALUE - 1)};
    final ColumnPredicate[] within = {ColumnPredicate.numeric(0, Op.GE, column.values()[0])};
    assertEquals(0, ProjectionColumnSegmentFoldScan.conjunctiveCount(store.columns(), beyond, store.fetcher()));
    final long[] nothing = {0, 0, Long.MAX_VALUE, Long.MIN_VALUE};
    ProjectionColumnSegmentFoldScan.conjunctiveAggregateNumeric(store.columns(), beyond, 0, nothing, store.fetcher());
    assertArrayEquals(new long[] {0, 0, Long.MAX_VALUE, Long.MIN_VALUE}, nothing);
    final var columnsValue = store.columns();
    final var fetcherValue = store.fetcher();
    assertThrows(IllegalStateException.class,
        () -> ProjectionColumnSegmentFoldScan.conjunctiveCount(columnsValue, within, fetcherValue));
    final var columnsValue2 = store.columns();
    final var fetcherValue2 = store.fetcher();
    assertThrows(IllegalStateException.class,
        () -> ProjectionColumnSegmentFoldScan.conjunctiveAggregateNumeric(columnsValue2, new ColumnPredicate[0], 0,
            nothing, fetcherValue2));
  }

  /** What each bound promises: comparing codes with it is comparing cells with the literal. */
  private static void assertBounds(final long[] cells, final long literal, final long floor, final long ceiling,
      final long exact) {
    for (int code = 0; code < cells.length; code++) {
      final String what = "cell " + cells[code] + ", literal " + literal;
      assertEquals(cells[code] > literal, code > floor, what);
      assertEquals(cells[code] <= literal, code <= floor, what);
      assertEquals(cells[code] >= literal, code >= ceiling, what);
      assertEquals(cells[code] < literal, code < ceiling, what);
      assertEquals(cells[code] == literal, code == exact, what);
    }
  }

  @Test
  void literalsOfADivisorLane() {
    for (final long base : new long[] {Long.MIN_VALUE, -50, 0, 100, Long.MAX_VALUE - 40}) {
      final long[] cells = {base, base + 7, base + 14, base + 21};
      final TreeSet<Long> literals = new TreeSet<>(List.of(Long.MIN_VALUE, -1L, 0L, Long.MAX_VALUE));
      for (int distance = -9; distance <= 30; distance++) {
        literals.add(base + distance);
      }
      for (final long literal : literals) {
        assertBounds(cells, literal, ProjectionIntegerForms.translate(literal, Bound.FLOOR, base, 7),
            ProjectionIntegerForms.translate(literal, Bound.CEILING, base, 7),
            ProjectionIntegerForms.translate(literal, Bound.EXACT, base, 7));
      }
    }
  }

  @Test
  void literalsOfADictionaryLane() {
    final long[] cells = {-20, -3, 0, 4, 5, 1L << 40};
    final byte[] lane = IntegerLaneModel.dictionary(Column.of(repeat(cells, 60)).values());
    final TreeSet<Long> literals = new TreeSet<>(List.of(Long.MIN_VALUE, Long.MAX_VALUE));
    for (final long cell : cells) {
      literals.addAll(List.of(cell - 1, cell, cell + 1));
    }
    for (final long literal : literals) {
      assertBounds(cells, literal, ProjectionIntegerForms.translate(literal, Bound.FLOOR, lane, 9, 6, cells[0]),
          ProjectionIntegerForms.translate(literal, Bound.CEILING, lane, 9, 6, cells[0]),
          ProjectionIntegerForms.translate(literal, Bound.EXACT, lane, 9, 6, cells[0]));
      assertBounds(cells, literal, ProjectionIntegerForms.search(literal, Bound.FLOOR, lane, 9, 6, cells[0]),
          ProjectionIntegerForms.search(literal, Bound.CEILING, lane, 9, 6, cells[0]),
          ProjectionIntegerForms.search(literal, Bound.EXACT, lane, 9, 6, cells[0]));
    }
  }

  private static long[] repeat(final long[] cells, final int rows) {
    final long[] values = new long[rows];
    Arrays.setAll(values, row -> cells[row % cells.length]);
    return values;
  }

  /** Counts, extremes and sums of the direct scan are those of a loop over the values. */
  static void assertScan(final Store store, final List<Column> groups, final ColumnPredicate[] predicates) {
    assertTrue(ProjectionColumnSegmentFoldScan.eligible(store.columns(), predicates, 0, store.fetcher()),
        "no form makes the direct scan decline");
    long count = 0;
    long min = Long.MAX_VALUE;
    long max = Long.MIN_VALUE;
    long sum = 0;
    double magnitude = 0;
    for (final Column group : groups) {
      for (int row = 0; row < group.values().length; row++) {
        final long value = group.values()[row];
        magnitude = Math.max(magnitude, Math.abs((double) value));
        if (group.has(row) && (predicates.length == 0 || matches(predicates[0], value))) {
          count++;
          sum += value;
          min = Math.min(min, value);
          max = Math.max(max, value);
        }
      }
    }
    final String what = predicates.length == 0
        ? "no predicate"
        : predicates[0].op + " " + predicates[0].longLit + " " + predicates[0].highLit;
    // Without a predicate every row counts, also one that has no value.
    final long rows = predicates.length == 0
        ? groups.stream().mapToLong(group -> group.values().length).sum()
        : count;
    assertEquals(rows, ProjectionColumnSegmentFoldScan.conjunctiveCount(store.columns(), predicates, store.fetcher()),
        what);
    final long[] extremes = {0, 0, Long.MAX_VALUE, Long.MIN_VALUE};
    ProjectionColumnSegmentFoldScan.conjunctiveAggregateNumeric(store.columns(), predicates, 0, extremes,
        store.fetcher(), ProjectionColumnSegmentFoldScan.AGG_MIN | ProjectionColumnSegmentFoldScan.AGG_MAX);
    assertArrayEquals(new long[] {min, max}, new long[] {extremes[2], extremes[3]}, what);
    // Asked for alone, an extreme is folded by a loop of its own.
    final long[] least = {0, 0, Long.MAX_VALUE, Long.MIN_VALUE};
    ProjectionColumnSegmentFoldScan.conjunctiveAggregateNumeric(store.columns(), predicates, 0, least, store.fetcher(),
        ProjectionColumnSegmentFoldScan.AGG_MIN);
    assertArrayEquals(new long[] {min, Long.MIN_VALUE}, Arrays.copyOfRange(least, 2, 4), "only the least, " + what);
    final long[] greatest = {0, 0, Long.MAX_VALUE, Long.MIN_VALUE};
    ProjectionColumnSegmentFoldScan.conjunctiveAggregateNumeric(store.columns(), predicates, 0, greatest,
        store.fetcher(), ProjectionColumnSegmentFoldScan.AGG_MAX);
    assertArrayEquals(new long[] {Long.MAX_VALUE, max}, Arrays.copyOfRange(greatest, 2, 4),
        "only the greatest, " + what);
    if (magnitude < 1e15) {
      final long[] sums = {0, 0, Long.MAX_VALUE, Long.MIN_VALUE};
      ProjectionColumnSegmentFoldScan.conjunctiveAggregateNumeric(store.columns(), predicates, 0, sums, store.fetcher(),
          ProjectionColumnSegmentFoldScan.AGG_COUNT | ProjectionColumnSegmentFoldScan.AGG_SUM);
      assertArrayEquals(new long[] {count, sum, Long.MAX_VALUE, Long.MIN_VALUE}, sums, "only count and sum, " + what);
    }
    if (predicates.length == 1) {
      final PredicateTree tree = PredicateTree.of(predicates, new byte[] {0});
      assertEquals(count, ProjectionColumnSegmentFoldScan.treeCount(store.columns(), tree, store.fetcher()),
          "tree " + what);
    }
  }

  private static boolean matches(final ColumnPredicate predicate, final long value) {
    final long low = predicate.longLit;
    final long high = predicate.highLit;
    return switch (predicate.op) {
      case GT -> value > low;
      case LT -> value < low;
      case GE -> value >= low;
      case LE -> value <= low;
      case EQ -> value == low;
      case NE -> value != low;
      case BETWEEN_GT_LT -> value > low && value < high;
      case BETWEEN_GT_LE -> value > low && value <= high;
      case BETWEEN_GE_LT -> value >= low && value < high;
      case BETWEEN_GE_LE -> value >= low && value <= high;
      default -> throw new IllegalArgumentException("not a comparison of integers: " + predicate.op);
    };
  }
}
