/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.index.projection;

import io.sirix.index.projection.IntegerLaneModel.Column;
import io.sirix.index.projection.IntegerLaneModel.Store;
import io.sirix.index.projection.ProjectionIndexColumnSegmentCodec.EncodedRowGroup;
import io.sirix.index.projection.ProjectionIndexScan.ColumnPredicate;
import io.sirix.index.projection.ProjectionIndexScan.Op;
import io.sirix.index.projection.ProjectionIndexScan.PredicateTree;
import io.sirix.spec.Verifies;
import net.jqwik.api.Arbitraries;
import net.jqwik.api.Arbitrary;
import net.jqwik.api.Combinators;
import net.jqwik.api.ForAll;
import net.jqwik.api.Property;
import net.jqwik.api.Provide;

import java.util.List;
import java.util.SplittableRandom;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Generated columns: the writer emits the bytes the reference encoder computes, every decoder
 * returns the cells, and the direct scan answers like a loop over the values.
 */
@Verifies("FMT-231")
final class ProjectionIntegerFormsPropertyTest {

  private static final Op[] COMPARISONS = {Op.GT, Op.LT, Op.GE, Op.LE, Op.EQ, Op.NE};

  enum Shape {
    /** Uniform over a range of {@code size} bits. */
    RANGE,
    /** A stride times codes of {@code size} bits, at most 30. */
    STEPS,
    /** {@code size * 5} distinct values, so both sides of 256. */
    FEW
  }

  /** What the generated columns are made of; {@code missing} is one row in so many, 0 for none. */
  record Recipe(Shape shape, int size, int rows, int missing, long stride, long base, long seed) {
    Column column() {
      final SplittableRandom random = new SplittableRandom(seed);
      final long[] values = new long[rows];
      final boolean[] present = new boolean[rows];
      final long[] few = new long[Math.max(1, size * 5)];
      for (int i = 0; i < few.length; i++) {
        few[i] = base + stride * (random.nextLong() >>> 12) % (1L << 50);
      }
      for (int row = 0; row < rows; row++) {
        present[row] = missing == 0 || random.nextInt(missing) != 0;
        values[row] = switch (shape) {
          case RANGE -> base + (size == 0
              ? 0
              : random.nextLong() >>> 64 - size);
          case STEPS -> base + stride * (size == 0
              ? 0
              : random.nextLong() >>> 64 - Math.min(30, size));
          case FEW -> few[random.nextInt(few.length)];
        };
      }
      return new Column(ProjectionIndexRowGroupPage.COLUMN_KIND_NUMERIC_LONG, values, missing == 0
          ? null
          : present);
    }
  }

  @Provide
  Arbitrary<Recipe> recipes() {
    final Arbitrary<Integer> rows = Arbitraries.oneOf(Arbitraries.of(1, 2, 63, 64, 65, 1_023, 1_024),
        Arbitraries.integers().between(1, ProjectionIndexRowGroupPage.MAX_ROWS));
    final Arbitrary<Long> strides =
        Arbitraries.oneOf(Arbitraries.of(1L, 2L, 60L, 86_400L, 1L << 33), Arbitraries.longs().between(1, 5_000_000));
    final Arbitrary<Long> bases = Arbitraries.of(0L, -1L, 1_704_067_200L, -5_000_000_000L, Long.MIN_VALUE,
        Long.MAX_VALUE, Long.MAX_VALUE - (1L << 50));
    return Combinators.combine(Arbitraries.of(Shape.class), Arbitraries.integers().between(0, 64), rows,
        Arbitraries.of(0, 0, 3, 100), strides, bases, Arbitraries.longs()).as(Recipe::new);
  }

  @Property(tries = 3_000)
  void writerAndDecodersFollowTheReference(@ForAll("recipes") final Recipe recipe) {
    final Column column = recipe.column();
    final long[] cells = column.cells();
    final EncodedRowGroup encoded = column.encoded();
    final byte[] body = IntegerLaneModel.bodyOf(encoded);
    if (column.lane().length > 0) {
      assertArrayEquals(IntegerLaneModel.lane(cells, column.laneOffset()), column.lane());
    }
    assertArrayEquals(cells,
        ProjectionIndexColumnSegmentCodec.decodeBodySlice(encoded.descriptor(), body, 0).numericValues());
    final byte[] raw = column.page().serialize();
    assertArrayEquals(raw, ProjectionIndexColumnSegmentCodec.assembleRaw(encoded.descriptor(), id -> {
      for (int i = 0; i < encoded.columnSegmentIds().length; i++) {
        if (encoded.columnSegmentIds()[i] == id) {
          return encoded.segments()[i];
        }
      }
      return null;
    }), "the assembled row group is the one that was encoded");
  }

  @Property(tries = 1_500)
  void theDirectScanAnswersLikeALoop(@ForAll("recipes") final Recipe first, @ForAll("recipes") final Recipe second,
      @ForAll final long seed) {
    final List<Column> groups = List.of(first.column(), second.column());
    final Store store = Store.of(groups.stream().map(Column::encoded).toList());
    final SplittableRandom random = new SplittableRandom(seed);
    for (int i = 0; i < 12; i++) {
      final Column group = groups.get(random.nextInt(2));
      final long near = group.values()[random.nextInt(group.values().length)];
      final long low = switch (random.nextInt(6)) {
        case 0 -> near - 1;
        case 1 -> near + 1;
        case 2 -> near + random.nextInt(100_000);
        case 3 -> random.nextBoolean()
            ? Long.MIN_VALUE
            : Long.MAX_VALUE;
        default -> near;
      };
      final long high = random.nextBoolean()
          ? low + random.nextInt(1_000_000)
          : group.values()[random.nextInt(group.values().length)];
      final ColumnPredicate predicate = i < COMPARISONS.length
          ? ColumnPredicate.numeric(0, COMPARISONS[i], low)
          : ColumnPredicate.numericBetween(0, random.nextBoolean()
              ? Op.GE
              : Op.GT, low,
              random.nextBoolean()
                  ? Op.LE
                  : Op.LT,
              high);
      assertScan(store, groups, new ColumnPredicate[] {predicate});
    }
    assertScan(store, groups, new ColumnPredicate[0]);
  }

  private static void assertScan(final Store store, final List<Column> groups, final ColumnPredicate[] predicates) {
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
    if (magnitude < 1e15) {
      final long[] sums = {0, 0, Long.MAX_VALUE, Long.MIN_VALUE};
      ProjectionColumnSegmentFoldScan.conjunctiveAggregateNumeric(store.columns(), predicates, 0, sums, store.fetcher(),
          ProjectionColumnSegmentFoldScan.AGG_COUNT | ProjectionColumnSegmentFoldScan.AGG_SUM);
      assertArrayEquals(new long[] {count, sum}, new long[] {sums[0], sums[1]}, what);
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
