package io.sirix.service.validtime;

/**
 * The split table of VTP-201. This is the only place that compares bounds. An open end is a flag,
 * never a number, and nothing here allocates.
 */
final class ValidTimeSplitPlanner {

  /**
   * What the planner found for one record. One owner reuses it for all records.
   *
   * <p>
   * The pieces adjoin: a leading piece runs from the start of the record to the start of the overlap,
   * a trailing one from the end of the overlap to the end of the record. An end of the overlap is
   * therefore new exactly where such a piece adjoins it, and otherwise the record's own.
   */
  static final class Plan {
    private boolean affected;
    private boolean leading;
    private boolean trailing;
    private boolean hasStart;
    private long start;
    private boolean hasEnd;
    private long end;

    void setUnaffected() {
      affected = false;
      leading = false;
      trailing = false;
    }

    void setAffected(final boolean leading, final boolean trailing) {
      affected = true;
      this.leading = leading;
      this.trailing = trailing;
    }

    void setStart(final boolean hasStart, final long start) {
      this.hasStart = hasStart;
      this.start = start;
    }

    void setEnd(final boolean hasEnd, final long end) {
      this.hasEnd = hasEnd;
      this.end = end;
    }

    /** Whether the portion overlaps the record. If not, nothing else here has a meaning. */
    boolean isAffected() {
      return affected;
    }

    /** Whether the record keeps its content for a time before the overlap. */
    boolean hasLeading() {
      return leading;
    }

    /** Whether the record keeps its content for a time after the overlap. */
    boolean hasTrailing() {
      return trailing;
    }

    /** Whether the overlap has a finite start. */
    boolean hasStart() {
      return hasStart;
    }

    /** The start of the overlap in microseconds; has no meaning without {@link #hasStart()}. */
    long start() {
      return start;
    }

    /** Whether the overlap has a finite end. */
    boolean hasEnd() {
      return hasEnd;
    }

    /** The end of the overlap in microseconds; has no meaning without {@link #hasEnd()}. */
    long end() {
      return end;
    }
  }

  private ValidTimeSplitPlanner() {}

  /** Whether the range contains no instant. A range with an open end is never empty. */
  static boolean isEmpty(final boolean hasStart, final long start, final boolean hasEnd, final long end) {
    return hasStart && hasEnd && start >= end;
  }

  /**
   * Splits a record valid in {@code [start, end)} at the ends of {@code portion}. An update gives the
   * overlap the new content, a delete drops it; both keep the leading and the trailing piece.
   *
   * @param plan receives the result; what it held before is overwritten
   */
  static void plan(final boolean hasStart, final long start, final boolean hasEnd, final long end,
      final ValidTimeRange portion, final Plan plan) {
    if (isEmpty(hasStart, start, portion.hasEnd(), portion.end())
        || isEmpty(portion.hasStart(), portion.start(), hasEnd, end)) {
      plan.setUnaffected();
      return;
    }
    final boolean leading = portion.hasStart() && (!hasStart || start < portion.start());
    final boolean trailing = portion.hasEnd() && (!hasEnd || portion.end() < end);
    plan.setAffected(leading, trailing);
    if (leading) {
      plan.setStart(true, portion.start());
    } else {
      plan.setStart(hasStart, start);
    }
    if (trailing) {
      plan.setEnd(true, portion.end());
    } else {
      plan.setEnd(hasEnd, end);
    }
  }
}
