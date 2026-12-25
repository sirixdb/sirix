package io.sirix.index.aggregate;

import io.sirix.index.aggregate.TemporalAggregatePartImage.Change;
import io.sirix.index.aggregate.TemporalAggregatePartImage.Lane;
import io.sirix.index.changelog.TemporalAggregateCatchUpBudget;
import io.sirix.spec.Verifies;
import net.jqwik.api.Arbitraries;
import net.jqwik.api.Arbitrary;
import net.jqwik.api.Combinators;
import net.jqwik.api.ForAll;
import net.jqwik.api.Property;
import net.jqwik.api.Provide;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.List;
import java.util.TreeSet;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * Random histories of records, stored as a checkpoint and signed deltas and folded now and then.
 * Every part must have the bytes of the plain model, and every answer that of a plain list.
 */
final class TemporalAggregatePartPropertyTest {
  private static final int HEIGHT = 49;
  private static final long DAY = 1L << 27;

  /** One commit: records that disappear, by position, and records that appear. */
  record Commit(List<Integer> removed, List<Change> added, boolean fold) {
  }

  record History(List<Lane> lanes, List<Commit> commits) {
  }

  @Property(tries = 300)
  @Verifies("FMT-601")
  @Verifies("FMT-605")
  void partsHaveTheBytesAndAnswersOfThePlainModel(@ForAll("histories") final History history) {
    final List<Lane> lanes = history.lanes();
    final TemporalAggregateParts parts = TemporalAggregatePartFormatConformanceTest.parts(HEIGHT, lanes);
    final List<Change> live = new ArrayList<>();
    List<byte[]> stored = new ArrayList<>();
    for (final Commit commit : history.commits()) {
      final List<Change> changes = new ArrayList<>();
      for (final int position : commit.removed()) {
        if (!live.isEmpty()) {
          final Change gone = live.remove(position % live.size());
          changes.add(new Change(gone.from(), gone.to(), gone.values(), -1));
        }
      }
      changes.addAll(commit.added());
      live.addAll(commit.added());
      final TemporalAggregateParts.Builder builder = parts.builder();
      changes.forEach(change -> add(builder, change));
      final TemporalAggregatePartImage net = TemporalAggregatePartImage.of(HEIGHT, lanes, changes, true);
      assertEquals(net.endpoints.isEmpty() && net.nodes.isEmpty(), builder.isEmpty());
      final TemporalAggregatePartImage image = TemporalAggregatePartImage.of(HEIGHT, lanes, changes, stored.isEmpty());
      final byte[] part = builder.encode(stored.isEmpty());
      assertBytes(image, part);
      assertEquals(image.weight(), builder.weight());
      assertTail(parts, lanes, stored, changes, live);
      stored.add(part);
      if (commit.fold()) {
        // One store for all parts, as in an index: the builder reads them one after the other.
        final TemporalAggregateParts.Store store =
            TemporalAggregatePartFormatConformanceTest.store(stored.toArray(byte[][]::new));
        final TemporalAggregateParts.Builder folded = parts.builder();
        for (int id = 1; id <= stored.size(); id++) {
          folded.merge(store, id);
        }
        final byte[] checkpoint = folded.encode(true);
        assertBytes(TemporalAggregatePartImage.of(HEIGHT, lanes, live, true), checkpoint);
        stored = new ArrayList<>(List.of(checkpoint));
      }
      final byte[][] all = stored.toArray(byte[][]::new);
      for (final long point : points(live, changes)) {
        TemporalAggregatePartFormatConformanceTest.assertAnswer(parts, all, live, lanes, point);
      }
    }
  }

  /** The changes of a commit that is not folded in yet answer like the part they become (FMT-605). */
  private static void assertTail(final TemporalAggregateParts parts, final List<Lane> lanes, final List<byte[]> stored,
      final List<Change> changes, final List<Change> live) {
    final TemporalAggregateParts.SummaryBuilder commit = parts.summaryBuilder();
    for (final Change change : changes) {
      final long[] values = new long[lanes.size()];
      commit.add(change.from(), change.to(), values, present(change, values), change.sign());
    }
    final TemporalAggregateParts.SummaryBuilder tail = parts.summaryBuilder();
    final byte[] operand = commit.encodeFolded();
    if (operand.length != 0) {
      tail.mergeFolded(operand, new TemporalAggregateCatchUpBudget.Budget());
    }
    final long[] ids = new long[stored.size()];
    Arrays.setAll(ids, index -> index + 1L);
    for (final long point : points(live, changes)) {
      final AggregateSummary answer = parts.point(
          TemporalAggregatePartFormatConformanceTest.store(stored.toArray(byte[][]::new)), ids, point, tail.snapshot());
      TemporalAggregatePartFormatConformanceTest.assertAnswer(answer, live, lanes, point);
    }
  }

  private static void assertBytes(final TemporalAggregatePartImage expected, final byte[] actual) {
    assertEquals(HexFormat.of().formatHex(expected.encode()), HexFormat.of().formatHex(actual));
  }

  private static void add(final TemporalAggregateParts.Builder builder, final Change change) {
    final long[] values = new long[change.values().size()];
    builder.add(change.from(), change.to(), values, present(change, values), change.sign());
  }

  /** Fills the values of a change and returns the mask of the lanes that have one. */
  private static long present(final Change change, final long[] values) {
    long present = 0;
    for (int lane = 0; lane < values.length; lane++) {
      final Long value = change.values().get(lane);
      if (value != null) {
        values[lane] = value;
        present |= 1L << lane;
      }
    }
    return present;
  }

  /** Both sides of every interval end, and the ends of the domain. */
  private static TreeSet<Long> points(final List<Change> live, final List<Change> changes) {
    final TreeSet<Long> points = new TreeSet<>(List.of(0L, (1L << HEIGHT) - 1));
    for (final List<Change> list : List.of(live, changes)) {
      for (final Change change : list) {
        points.addAll(List.of(change.from(), change.to(), Math.max(0, change.from() - 1), change.to() - 1));
      }
    }
    points.remove(1L << HEIGHT);
    return points;
  }

  @Provide
  Arbitrary<History> histories() {
    final Arbitrary<Lane> lane =
        Combinators.combine(Arbitraries.of(true, false), Arbitraries.of(true, false)).as(Lane::new);
    return lane.list().ofMinSize(1).ofMaxSize(4).flatMap(lanes -> {
      final Arbitrary<Commit> commit = Combinators.combine(Arbitraries.integers().between(0, 1000).list().ofMaxSize(12),
          changes(lanes.size()).list().ofMaxSize(14), Arbitraries.of(false, false, true)).as(Commit::new);
      return commit.list().ofMinSize(1).ofMaxSize(6).map(commits -> new History(lanes, commits));
    });
  }

  private static Arbitrary<Change> changes(final int lanes) {
    final Arbitrary<Long> coordinate = Arbitraries.oneOf(Arbitraries.longs().between(0, 40).map(day -> day * DAY),
        Arbitraries.longs().between(0, 40 * DAY), Arbitraries.of(0L, (1L << HEIGHT) - 1, 1L << HEIGHT),
        Arbitraries.longs().between(0, 1L << HEIGHT));
    final Arbitrary<Long> value =
        Arbitraries.oneOf(Arbitraries.longs().between(-3, 3), Arbitraries.longs().between(100, 500_000),
            Arbitraries.of(Long.MIN_VALUE, Long.MAX_VALUE, -1L), Arbitraries.longs());
    return Combinators.combine(coordinate, coordinate, value.injectNull(0.2).list().ofSize(lanes))
                      .as((one, two, values) -> {
                        final long from = Math.min(Math.min(one, two), (1L << HEIGHT) - 1);
                        return new Change(from, Math.max(from + 1, Math.max(one, two)), values, 1);
                      });
  }
}
