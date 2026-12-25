package io.sirix.query.function;

import io.brackit.query.QueryException;
import io.brackit.query.atomic.DateTime;
import io.brackit.query.atomic.QNm;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.ValidTimeConfig;
import io.sirix.query.json.StoredDateTimeParser;
import java.nio.charset.StandardCharsets;
import java.time.DateTimeException;
import java.time.Instant;
import java.time.format.DateTimeFormatter;
import org.jspecify.annotations.Nullable;

/**
 * What the valid-time functions of JSON and XML resources share: how a stored bound is read, when a
 * record contains a point, and the error for a resource without valid-time paths. One place, so the
 * two document models cannot drift apart (VER-402).
 */
public final class ValidTimeSupport {
  /**
   * The comparison result of a bound that is missing or unparseable: the record is unbounded there.
   */
  public static final int UNBOUNDED = Integer.MIN_VALUE;

  private ValidTimeSupport() {
    throw new AssertionError("No instances");
  }

  /**
   * The valid-time configuration of a resource.
   *
   * @param resource the resource's configuration
   * @return its valid-time configuration
   * @throws QueryException if the resource has none
   */
  public static ValidTimeConfig requireConfig(final ResourceConfiguration resource) {
    final ValidTimeConfig config = resource.getValidTimeConfig();
    if (config == null) {
      throw new QueryException(new QNm("Resource does not have valid time configuration. "
          + "Configure valid time paths when creating the resource."));
    }
    return config;
  }

  /**
   * Whether a record contains a point, given how the point compares with both bounds. A record
   * without any bound carries no interval and contains no point.
   *
   * @param fromComparison the point compared with the start, or {@link #UNBOUNDED}
   * @param toComparison the point compared with the end, or {@link #UNBOUNDED}
   * @param strictStart whether the start itself is outside
   * @param strictEnd whether the end itself is outside
   * @return {@code true} if the record contains the point
   */
  public static boolean contains(final int fromComparison, final int toComparison, final boolean strictStart,
      final boolean strictEnd) {
    if (fromComparison == UNBOUNDED && toComparison == UNBOUNDED) {
      return false;
    }
    if (fromComparison != UNBOUNDED && (fromComparison < 0 || (strictStart && fromComparison == 0))) {
      return false;
    }
    return toComparison == UNBOUNDED || (toComparison <= 0 && !(strictEnd && toComparison == 0));
  }

  /**
   * Compares a point with a bound stored as text, without decoding the fixed UTC layout.
   *
   * @param point the point
   * @param utf8 the stored text, empty for a bound the record does not carry
   * @return the comparison, or {@link #UNBOUNDED} if the text is empty or no instant
   */
  public static int compare(final Instant point, final byte[] utf8) {
    if (utf8.length == 0) {
      return UNBOUNDED;
    }
    final long millis = StoredDateTimeParser.epochMillis(utf8, 0, utf8.length);
    return millis == StoredDateTimeParser.NOT_FIXED_UTC
        ? compare(point, new String(utf8, StandardCharsets.UTF_8))
        : compare(point, millis);
  }

  /**
   * Compares a point with a bound given as text.
   *
   * @param point the point
   * @param text the text of the bound, empty for a bound the record does not carry
   * @return the comparison, or {@link #UNBOUNDED} if the text is empty or no instant
   */
  public static int compare(final Instant point, final String text) {
    final Instant bound = parse(text);
    return bound == null
        ? UNBOUNDED
        : point.compareTo(bound);
  }

  /**
   * Compares a point with a bound of whole seconds.
   *
   * @param point the point
   * @param millis the bound in epoch milliseconds, a multiple of 1,000
   * @return the comparison
   */
  public static int compare(final Instant point, final long millis) {
    final int seconds = Long.compare(point.getEpochSecond(), millis / 1_000);
    return seconds != 0
        ? seconds
        : Integer.compare(point.getNano(), 0);
  }

  /**
   * The value {@code sdb:valid-from} and {@code sdb:valid-to} answer for a bound given as text.
   *
   * @param text the text of the bound, empty for a bound the record does not carry
   * @return the bound in UTC, or {@code null} if the text is empty or no instant an
   *         {@code xs:dateTime} can hold
   */
  public static @Nullable DateTime toDateTime(final String text) {
    final Instant bound = parse(text);
    if (bound == null) {
      return null;
    }
    try {
      return new DateTime(DateTimeFormatter.ISO_INSTANT.format(bound));
    } catch (final QueryException notRepresentable) {
      return null;
    }
  }

  /** An empty text is the bound a record does not carry, and no spelling of an instant. */
  private static @Nullable Instant parse(final String text) {
    if (text.isEmpty()) {
      return null;
    }
    try {
      return Instant.parse(text);
    } catch (final DateTimeException unparseable) {
      return null;
    }
  }
}
