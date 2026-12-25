package io.sirix.service.validtime;

import java.time.Instant;
import java.util.Objects;
import org.jspecify.annotations.Nullable;

/**
 * A half-open range of valid time from a start to an end, either of which can be unbounded: the
 * part of a record's validity that a split changes or deletes (VTP-102), and in its result the
 * validity of a record or a piece (VTP-305).
 *
 * <p>
 * A finite end is an instant of the years 0001 to 9999 in UTC with microsecond precision. A finer
 * one is refused, never rounded. Every factory throws {@link ValidTimeSplitException}:
 * {@code VTP0002} if an end is not such an instant, {@code VTP0001} if the start is not before the
 * end.
 */
public final class ValidTimeRange {
  private static final ValidTimeRange UNBOUNDED = new ValidTimeRange(false, 0, false, 0);

  private final boolean hasStart;
  private final long start;
  private final boolean hasEnd;
  private final long end;

  private ValidTimeRange(final boolean hasStart, final long start, final boolean hasEnd, final long end) {
    this.hasStart = hasStart;
    this.start = start;
    this.hasEnd = hasEnd;
    this.end = end;
  }

  /** The range that includes {@code start} and excludes {@code end}. */
  public static ValidTimeRange between(final Instant start, final Instant end) {
    Objects.requireNonNull(end, "end");
    return of(true, startOf(start), true, endOf(end));
  }

  /** The range from {@code start}, without an end. */
  public static ValidTimeRange from(final Instant start) {
    return of(true, startOf(start), false, 0);
  }

  /** The range before {@code end}, without a start. */
  public static ValidTimeRange until(final Instant end) {
    return of(false, 0, true, endOf(end));
  }

  /** All of time. */
  public static ValidTimeRange unbounded() {
    return UNBOUNDED;
  }

  /**
   * The range between two instants in ISO-8601 text with an explicit offset, for example
   * {@code 2026-03-01T00:00:00Z}.
   *
   * @param start the start, or {@code null} if the range has none
   * @param end the end, or {@code null} if the range has none
   */
  public static ValidTimeRange parse(final @Nullable String start, final @Nullable String end) {
    return of(start != null, start == null
        ? 0
        : requireInstant(ValidTimeBounds.parse(start), "start"), end != null,
        end == null
            ? 0
            : requireInstant(ValidTimeBounds.parse(end), "end"));
  }

  private static long startOf(final Instant start) {
    return requireInstant(ValidTimeBounds.fromInstant(Objects.requireNonNull(start, "start")), "start");
  }

  private static long endOf(final Instant end) {
    return requireInstant(ValidTimeBounds.fromInstant(Objects.requireNonNull(end, "end")), "end");
  }

  private static long requireInstant(final long bound, final String which) {
    if (bound == ValidTimeBounds.NOT_AN_INSTANT) {
      throw new ValidTimeSplitException(ValidTimeSplitError.VTP0002, "the " + which
          + " of the portion is not an instant of the years 0001 to 9999 with an offset and at most microseconds");
    }
    return bound;
  }

  private static ValidTimeRange of(final boolean hasStart, final long start, final boolean hasEnd, final long end) {
    if (ValidTimeSplitPlanner.isEmpty(hasStart, start, hasEnd, end)) {
      throw new ValidTimeSplitException(ValidTimeSplitError.VTP0001, "the start of the portion is not before its end");
    }
    return new ValidTimeRange(hasStart, start, hasEnd, end);
  }

  /** The range between two bounds that are already checked, in microseconds. */
  static ValidTimeRange ofBounds(final boolean hasStart, final long start, final boolean hasEnd, final long end) {
    return new ValidTimeRange(hasStart, start, hasEnd, end);
  }

  /** The first instant of the range, or {@code null} if it has no start. */
  public @Nullable Instant getStart() {
    return hasStart
        ? ValidTimeBounds.toInstant(start)
        : null;
  }

  /** The first instant after the range, or {@code null} if it has no end. */
  public @Nullable Instant getEnd() {
    return hasEnd
        ? ValidTimeBounds.toInstant(end)
        : null;
  }

  boolean hasStart() {
    return hasStart;
  }

  /** The start in microseconds; has no meaning without {@link #hasStart()}. */
  long start() {
    return start;
  }

  boolean hasEnd() {
    return hasEnd;
  }

  /** The end in microseconds; has no meaning without {@link #hasEnd()}. */
  long end() {
    return end;
  }

  @Override
  public String toString() {
    return "[" + (hasStart
        ? ValidTimeBounds.format(start)
        : "unbounded") + ", "
        + (hasEnd
            ? ValidTimeBounds.format(end)
            : "unbounded")
        + ")";
  }
}
