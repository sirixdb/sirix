package io.sirix.service.validtime;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.TreeSet;
import org.jspecify.annotations.Nullable;

/**
 * VTP-201 answered one instant at a time, on {@link Instant}s and without product code: what a
 * record holds at {@code t} after a list of portions was changed or deleted. A {@code null} bound
 * is open. It never computes a piece, so it cannot share a boundary mistake with the planner.
 */
final class IntervalOracle {

  /** One call: the content that {@code [from, to)} gets, or {@code null} for a delete. */
  record Step(@Nullable Instant from, @Nullable Instant to, @Nullable String content) {
  }

  private IntervalOracle() {}

  static boolean covers(final @Nullable Instant from, final @Nullable Instant to, final Instant instant) {
    return (from == null || !instant.isBefore(from)) && (to == null || instant.isBefore(to));
  }

  /** The content at {@code instant}, or {@code null} if the record is not valid then. */
  static @Nullable String contentAt(final @Nullable Instant from, final @Nullable Instant to, final String original,
      final List<Step> steps, final Instant instant) {
    if (!covers(from, to, instant)) {
      return null;
    }
    String content = original;
    for (final Step step : steps) {
      if (content != null && covers(step.from, step.to, instant)) {
        content = step.content;
      }
    }
    return content;
  }

  /**
   * Every endpoint, a point between each two neighbours, and a point outside at both ends. The answer
   * can only change at an endpoint, so these points decide the whole time line.
   */
  static List<Instant> probes(final List<@Nullable Instant> endpoints) {
    final TreeSet<Instant> sorted = new TreeSet<>();
    for (final Instant endpoint : endpoints) {
      if (endpoint != null) {
        sorted.add(endpoint);
      }
    }
    if (sorted.isEmpty()) {
      return List.of(Instant.EPOCH);
    }
    final List<Instant> probes = new ArrayList<>(2 * sorted.size() + 1);
    Instant previous = sorted.first().minusSeconds(1);
    probes.add(previous);
    for (final Instant endpoint : sorted) {
      probes.add(previous.plus(Duration.between(previous, endpoint).dividedBy(2)));
      probes.add(endpoint);
      previous = endpoint;
    }
    probes.add(previous.plusSeconds(1));
    return probes;
  }
}
