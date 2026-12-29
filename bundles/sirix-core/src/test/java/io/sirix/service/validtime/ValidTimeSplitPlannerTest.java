package io.sirix.service.validtime;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.sirix.spec.Verifies;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

/** The split table of VTP-201: each row by hand, then every ordering of four endpoints. */
@Verifies("VTP-201")
final class ValidTimeSplitPlannerTest {

  /** A range of the plan; {@code null} is an open end. */
  record Range(@Nullable Instant from, @Nullable Instant to) {
  }

  /** The three ranges a plan can name, each {@code null} if it does not exist. */
  record Pieces(@Nullable Range leading, @Nullable Range overlap, @Nullable Range trailing) {
  }

  private static @Nullable Instant instant(final boolean present, final long micros) {
    return present
        ? Instant.ofEpochSecond(Math.floorDiv(micros, 1_000_000L), Math.floorMod(micros, 1_000_000L) * 1_000L)
        : null;
  }

  private static ValidTimeRange portion(final @Nullable Instant from, final @Nullable Instant to) {
    if (from == null) {
      return to == null
          ? ValidTimeRange.unbounded()
          : ValidTimeRange.until(to);
    }
    return to == null
        ? ValidTimeRange.from(from)
        : ValidTimeRange.between(from, to);
  }

  private static @Nullable String text(final @Nullable Instant instant) {
    return instant == null
        ? null
        : instant.toString();
  }

  /** Runs the planner into {@code plan}, which the caller may have used before. */
  static Pieces split(final @Nullable Instant a, final @Nullable Instant b, final @Nullable Instant p,
      final @Nullable Instant q, final ValidTimeSplitPlanner.Plan plan) {
    // A record needs one finite bound (VTP-103), but the table also holds for one without any.
    final StoredValidity record = new StoredValidity();
    if (a != null || b != null) {
      record.read(1, text(a), text(b));
    }
    final ValidTimeRange portion = portion(p, q);
    ValidTimeSplitPlanner.plan(record.hasStart(), record.start(), record.hasEnd(), record.end(), portion, plan);
    if (!plan.isAffected()) {
      assertFalse(plan.hasLeading(), "an unaffected record has no leading piece");
      assertFalse(plan.hasTrailing(), "an unaffected record has no trailing piece");
      return new Pieces(null, null, null);
    }
    final Range overlap = new Range(instant(plan.hasStart(), plan.start()), instant(plan.hasEnd(), plan.end()));
    return new Pieces(plan.hasLeading()
        ? new Range(a, overlap.from)
        : null, overlap,
        plan.hasTrailing()
            ? new Range(overlap.to, b)
            : null);
  }

  /** Day {@code n} of January 2026; {@code -} is an open end. */
  private static @Nullable Instant day(final String day) {
    return "-".equals(day)
        ? null
        : Instant.parse("2026-01-0" + day + "T00:00:00Z");
  }

  private static @Nullable Range range(final String range) {
    if ("none".equals(range)) {
      return null;
    }
    final String[] ends = range.split("\\.\\.");
    return new Range(day(ends[0]), day(ends[1]));
  }

  @ParameterizedTest(name = "record {0}, portion {1}: leading {2}, overlap {3}, trailing {4}")
  @CsvSource({
      // portion ends before the record: q <= a
      "5..8, 1..3, none, none, none", "5..8, 1..5, none, none, none", "5..8, -..5, none, none, none",
      "5..-, 1..5, none, none, none",
      // portion starts after the record: b <= p
      "1..4, 6..8, none, none, none", "1..4, 4..8, none, none, none", "1..4, 4..-, none, none, none",
      "-..4, 4..8, none, none, none",
      // portion covers the record: p <= a and b <= q
      "3..5, 3..5, none, 3..5, none", "3..5, 1..8, none, 3..5, none", "3..5, 3..8, none, 3..5, none",
      "3..5, 1..5, none, 3..5, none", "3..5, -..-, none, 3..5, none", "3..-, 3..-, none, 3..-, none",
      "-..5, -..5, none, -..5, none", "-..-, -..-, none, -..-, none",
      // portion inside the record: a < p and q < b
      "1..8, 3..5, 1..3, 3..5, 5..8", "-..8, 3..5, -..3, 3..5, 5..8", "1..-, 3..5, 1..3, 3..5, 5..-",
      "-..-, 3..5, -..3, 3..5, 5..-",
      // portion covers the start: p <= a < q < b
      "3..8, 1..5, none, 3..5, 5..8", "3..8, 3..5, none, 3..5, 5..8", "3..8, -..5, none, 3..5, 5..8",
      "-..8, -..5, none, -..5, 5..8", "3..-, 1..5, none, 3..5, 5..-",
      // portion covers the end: a < p < b <= q
      "1..5, 3..8, 1..3, 3..5, none", "1..5, 3..5, 1..3, 3..5, none", "1..5, 3..-, 1..3, 3..5, none",
      "1..-, 3..-, 1..3, 3..-, none", "-..5, 3..8, -..3, 3..5, none"})
  void everyRowOfTheTable(final String record, final String portion, final String leading, final String overlap,
      final String trailing) {
    final Range stored = Objects.requireNonNull(range(record));
    final Range named = Objects.requireNonNull(range(portion));
    assertEquals(new Pieces(range(leading), range(overlap), range(trailing)),
        split(stored.from, stored.to, named.from, named.to, new ValidTimeSplitPlanner.Plan()));
  }

  @Test
  @DisplayName("Every ordering of four endpoints, touching by one microsecond, agrees with the pointwise oracle")
  void everyOrderingOfFourEndpoints() {
    final Instant base = Instant.parse("1969-12-31T23:59:59.999998Z");
    final List<@Nullable Instant> ends = new ArrayList<>();
    ends.add(null);
    for (int i = 0; i < 4; i++) {
      ends.add(base.plusNanos(i * 1_000L));
    }
    final ValidTimeSplitPlanner.Plan reused = new ValidTimeSplitPlanner.Plan();
    int cases = 0;
    for (final Instant a : ends) {
      for (final Instant b : ends) {
        for (final Instant p : ends) {
          for (final Instant q : ends) {
            if ((a == null || b == null || a.isBefore(b)) && (p == null || q == null || p.isBefore(q))) {
              assertAgreesWithOracle(a, b, p, q, reused);
              cases++;
            }
          }
        }
      }
    }
    assertEquals(225, cases, "15 records times 15 portions");
  }

  static void assertAgreesWithOracle(final @Nullable Instant a, final @Nullable Instant b, final @Nullable Instant p,
      final @Nullable Instant q, final ValidTimeSplitPlanner.Plan plan) {
    final String what = "record [" + a + "," + b + ") portion [" + p + "," + q + ")";
    final Pieces pieces = split(a, b, p, q, plan);
    final List<@Nullable Instant> endpoints = new ArrayList<>();
    endpoints.add(a);
    endpoints.add(b);
    endpoints.add(p);
    endpoints.add(q);
    final List<Instant> probes = IntervalOracle.probes(endpoints);
    final boolean affected =
        probes.stream().anyMatch(t -> IntervalOracle.covers(a, b, t) && IntervalOracle.covers(p, q, t));
    assertEquals(affected, pieces.overlap != null, what + ": affected");
    if (!affected) {
      return; // split() has checked that an unaffected record has no pieces
    }
    boolean leading = false;
    boolean trailing = false;
    for (final Instant t : probes) {
      final boolean valid = IntervalOracle.covers(a, b, t);
      final boolean named = IntervalOracle.covers(p, q, t);
      final boolean before = p != null && t.isBefore(p);
      assertEquals(valid && named, holds(pieces.overlap, t), () -> what + ": overlap at " + t);
      assertEquals(valid && !named && before, holds(pieces.leading, t), () -> what + ": leading at " + t);
      assertEquals(valid && !named && !before, holds(pieces.trailing, t), () -> what + ": trailing at " + t);
      leading |= valid && !named && before;
      trailing |= valid && !named && !before;
    }
    assertEquals(leading, pieces.leading != null, what + ": no empty leading piece");
    assertEquals(trailing, pieces.trailing != null, what + ": no empty trailing piece");
  }

  private static boolean holds(final @Nullable Range range, final Instant instant) {
    return range != null && IntervalOracle.covers(range.from, range.to, instant);
  }

  @Test
  @DisplayName("An open end is not a large number: the last instant of 9999 still has a piece after it")
  void openEndsLieOutsideTheRepresentableYears() {
    final Instant first = Instant.parse("0001-01-01T00:00:00Z");
    final Instant last = Instant.parse("9999-12-31T23:59:59.999999Z");
    assertEquals(new Pieces(new Range(null, first), new Range(first, last), new Range(last, null)),
        split(null, null, first, last, new ValidTimeSplitPlanner.Plan()));
    assertEquals(new Pieces(null, new Range(first, last), null),
        split(first, last, null, null, new ValidTimeSplitPlanner.Plan()));
  }

  @Test
  void aRangeIsEmptyExactlyWhenItsFiniteStartIsNotBeforeItsFiniteEnd() {
    assertFalse(ValidTimeSplitPlanner.isEmpty(true, -1, true, 0));
    assertTrue(ValidTimeSplitPlanner.isEmpty(true, 0, true, 0));
    assertTrue(ValidTimeSplitPlanner.isEmpty(true, 1, true, 0));
    assertFalse(ValidTimeSplitPlanner.isEmpty(false, 1, true, 0));
    assertFalse(ValidTimeSplitPlanner.isEmpty(true, 1, false, 0));
    assertFalse(ValidTimeSplitPlanner.isEmpty(false, 0, false, 0));
  }
}
