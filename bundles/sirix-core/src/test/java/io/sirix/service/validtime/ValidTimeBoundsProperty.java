package io.sirix.service.validtime;

import static org.junit.jupiter.api.Assertions.assertEquals;

import io.sirix.spec.Verifies;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import net.jqwik.api.Arbitraries;
import net.jqwik.api.Arbitrary;
import net.jqwik.api.Combinators;
import net.jqwik.api.ForAll;
import net.jqwik.api.Property;
import net.jqwik.api.Provide;
import net.jqwik.api.constraints.IntRange;

/** Random instants and near misses against the JDK's parser and formatter. */
@Verifies("VTP-102")
@Verifies("VTP-103")
final class ValidTimeBoundsProperty {

  private static final DateTimeFormatter WITH_OFFSET =
      DateTimeFormatter.ofPattern("uuuu-MM-dd'T'HH:mm:ss.SSSSSSSSSxxx");

  @Provide
  Arbitrary<Long> seconds() {
    final long first = Instant.parse("0001-01-01T00:00:00Z").getEpochSecond();
    final long last = Instant.parse("9999-12-31T23:59:59Z").getEpochSecond();
    // One day beyond either end, so that the range check is met from both sides.
    return Arbitraries.longs().between(first - 86_400, last + 86_400);
  }

  @Property(tries = 5_000)
  void anyInstantInAnyOffset(@ForAll("seconds") final long second,
      @ForAll @IntRange(min = 0, max = 999_999) final int micro, @ForAll @IntRange(min = 0, max = 3) final int nano,
      @ForAll @IntRange(min = -18 * 60, max = 18 * 60) final int offsetMinutes) {
    final OffsetDateTime time =
        Instant.ofEpochSecond(second, micro * 1_000L + nano).atOffset(ZoneOffset.ofTotalSeconds(offsetMinutes * 60));
    ValidTimeBoundsTest.assertReadsAsSpecified(WITH_OFFSET.format(time));
  }

  @Property(tries = 5_000)
  void anyTextInTheShapeOfAnInstant(@ForAll("shapes") final String text) {
    ValidTimeBoundsTest.assertReadsAsSpecified(text);
  }

  @Provide
  Arbitrary<String> shapes() {
    final Arbitrary<String> month = twoDigits(13);
    final Arbitrary<String> day = twoDigits(32);
    final Arbitrary<String> hour = twoDigits(25);
    final Arbitrary<String> second = twoDigits(61);
    final Arbitrary<String> year = Arbitraries.of("0000", "0001", "1900", "2000", "2024", "2026", "9999");
    final Arbitrary<String> fraction =
        Arbitraries.of("", ".", ".0", ".120", ".123456", ".1234560", ".1234567", ".000000000", ".0000000000");
    final Arbitrary<String> offset =
        Arbitraries.of("Z", "+00:00", "-00:00", "+18:00", "-18:00", "+18:01", "+02:60", "+02", "", "z");
    return Combinators.combine(year, month, day, hour, second, fraction, offset)
                      .as((y, m, d, h, s, f, o) -> y + "-" + m + "-" + d + "T" + h + ":00:" + s + f + o);
  }

  private static Arbitrary<String> twoDigits(final int max) {
    return Arbitraries.integers().between(0, max).map(n -> String.format("%02d", n));
  }

  @Property(tries = 5_000)
  void aWrittenEdgeReadsBackAndHasNoSpareZero(@ForAll("seconds") final long second,
      @ForAll @IntRange(min = 0, max = 999_999) final int micro) {
    final Instant instant = Instant.ofEpochSecond(second, micro * 1_000L);
    final long bound = ValidTimeBounds.fromInstant(instant);
    if (bound == ValidTimeBounds.NOT_AN_INSTANT) {
      return; // the day beyond either end
    }
    final String text = ValidTimeBounds.format(bound);
    assertEquals(instant, Instant.parse(text));
    assertEquals(micro == 0, text.length() == 20, text);
    assertEquals(false, micro != 0 && text.charAt(text.length() - 2) == '0', text);
  }
}
