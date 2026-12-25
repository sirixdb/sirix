package io.sirix.service.validtime;

import org.jspecify.annotations.Nullable;

/**
 * The validity of one stored record, read strictly (VTP-103). One owner reuses it for all records.
 */
final class StoredValidity {
  private boolean hasStart;
  private long start;
  private boolean hasEnd;
  private long end;

  /**
   * Reads the two bounds of the record {@code nodeKey} without allocating.
   *
   * @param from the stored start, or {@code null} if it is absent or a stored null
   * @param to the stored end, or {@code null} if it is absent or a stored null
   * @throws ValidTimeSplitException with {@code VTP0003} if a bound is not a strict instant, both are
   *         open, or the start is not before the end; the content is then undefined
   */
  void read(final long nodeKey, final @Nullable String from, final @Nullable String to) {
    hasStart = from != null;
    hasEnd = to != null;
    if (from == null && to == null) {
      throw refused(nodeKey, "has no finite bound");
    }
    start = from == null
        ? 0
        : bound(nodeKey, from, "a start");
    end = to == null
        ? 0
        : bound(nodeKey, to, "an end");
    if (ValidTimeSplitPlanner.isEmpty(hasStart, start, hasEnd, end)) {
      throw refused(nodeKey, "has a start that is not before its end");
    }
  }

  private static long bound(final long nodeKey, final String text, final String which) {
    final long bound = ValidTimeBounds.parse(text);
    if (bound == ValidTimeBounds.NOT_AN_INSTANT) {
      throw refused(nodeKey, "has " + which + " that is not an instant");
    }
    return bound;
  }

  private static ValidTimeSplitException refused(final long nodeKey, final String reason) {
    return new ValidTimeSplitException(ValidTimeSplitError.VTP0003,
        "the record with node key " + nodeKey + " " + reason);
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
}
