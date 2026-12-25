package io.sirix.service.validtime;

import static org.junit.jupiter.api.Assertions.assertEquals;

import io.sirix.service.validtime.IntervalOracle.Step;
import io.sirix.spec.Verifies;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import net.jqwik.api.Arbitraries;
import net.jqwik.api.Arbitrary;
import net.jqwik.api.ForAll;
import net.jqwik.api.Property;
import net.jqwik.api.Provide;
import net.jqwik.api.constraints.IntRange;
import org.jspecify.annotations.Nullable;

/**
 * Random records and repeated splits against {@link IntervalOracle}. The endpoints come from a
 * small pool, so that equal and touching endpoints are common.
 *
 * <p>
 * This is the interval part of the property: it applies the plan to a list of ranges. The records
 * of a stored resource, their node keys and the independence of the selection order follow with the
 * batch service.
 */
@Verifies("VTP-201")
final class ValidTimeSplitOracleProperty {

  /** A record of the model list: a validity and what it says. */
  record Piece(@Nullable Instant from, @Nullable Instant to, String content) {
  }

  @Provide
  Arbitrary<List<Instant>> endpointPools() {
    final long first = Instant.parse("0001-01-01T00:00:00Z").getEpochSecond();
    final long last = Instant.parse("9999-12-31T23:59:59Z").getEpochSecond();
    final Arbitrary<Instant> anywhere = Arbitraries.longs().between(first, last).map(Instant::ofEpochSecond);
    final Arbitrary<Instant> close =
        Arbitraries.longs().between(-3, 3).map(micros -> Instant.EPOCH.plusNanos(micros * 1_000));
    return Arbitraries.oneOf(anywhere, close).list().ofMinSize(2).ofMaxSize(6);
  }

  private static @Nullable Instant pick(final List<Instant> pool, final Random random) {
    final int index = random.nextInt(pool.size() + 1);
    return index == pool.size()
        ? null
        : pool.get(index);
  }

  /** Two ends in order, either of them possibly open; an empty range opens at its end. */
  private static @Nullable Instant[] range(final List<Instant> pool, final Random random) {
    final Instant one = pick(pool, random);
    final Instant two = pick(pool, random);
    if (one == null || two == null) {
      return new Instant[] {one, two};
    }
    final int order = one.compareTo(two);
    return order == 0
        ? new Instant[] {one, null}
        : order < 0
            ? new Instant[] {one, two}
            : new Instant[] {two, one};
  }

  @Property(tries = 2_000)
  void repeatedSplitsSayWhatEachInstantSays(@ForAll("endpointPools") final List<Instant> pool,
      @ForAll final Random random, @ForAll @IntRange(min = 1, max = 5) final int calls) {
    final @Nullable Instant[] record = range(pool, random);
    final List<Step> steps = new ArrayList<>(calls);
    final List<@Nullable Instant> endpoints = new ArrayList<>();
    endpoints.add(record[0]);
    endpoints.add(record[1]);
    List<Piece> pieces = List.of(new Piece(record[0], record[1], "original"));
    final ValidTimeSplitPlanner.Plan plan = new ValidTimeSplitPlanner.Plan();
    for (int call = 0; call < calls; call++) {
      final @Nullable Instant[] portion = range(pool, random);
      final String content = random.nextInt(3) == 0
          ? null
          : "call " + call;
      steps.add(new Step(portion[0], portion[1], content));
      endpoints.add(portion[0]);
      endpoints.add(portion[1]);
      pieces = apply(pieces, steps.getLast(), plan);
    }
    for (final Instant t : IntervalOracle.probes(endpoints)) {
      final String expected = IntervalOracle.contentAt(record[0], record[1], "original", steps, t);
      final List<String> actual =
          pieces.stream().filter(piece -> IntervalOracle.covers(piece.from, piece.to, t)).map(Piece::content).toList();
      assertEquals(expected == null
          ? List.of()
          : List.of(expected), actual, () -> "at " + t + " after " + steps);
    }
  }

  private static List<Piece> apply(final List<Piece> records, final Step step, final ValidTimeSplitPlanner.Plan plan) {
    final List<Piece> result = new ArrayList<>(records.size() + 2);
    for (final Piece record : records) {
      final ValidTimeSplitPlannerTest.Pieces pieces =
          ValidTimeSplitPlannerTest.split(record.from, record.to, step.from(), step.to(), plan);
      if (pieces.overlap() == null) {
        result.add(record);
        continue;
      }
      if (pieces.leading() != null) {
        result.add(new Piece(pieces.leading().from(), pieces.leading().to(), record.content));
      }
      if (step.content() != null) {
        result.add(new Piece(pieces.overlap().from(), pieces.overlap().to(), step.content()));
      }
      if (pieces.trailing() != null) {
        result.add(new Piece(pieces.trailing().from(), pieces.trailing().to(), record.content));
      }
    }
    return result;
  }
}
