package io.sirix.service.validtime;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.sirix.spec.Verifies;
import java.time.Instant;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

/** The portion a caller names (VTP-102), and its two error codes (VTP-603). */
@Verifies("VTP-102")
@Verifies("VTP-603")
final class ValidTimeRangeTest {

  private static final Instant MAR = Instant.parse("2026-03-01T00:00:00Z");
  private static final Instant JUN = Instant.parse("2026-06-01T00:00:00Z");

  private static void assertRange(final @Nullable Instant from, final @Nullable Instant to,
      final ValidTimeRange range) {
    assertEquals(from != null, range.hasStart());
    assertEquals(to != null, range.hasEnd());
    if (from != null) {
      assertEquals(ValidTimeBounds.fromInstant(from), range.start());
    }
    if (to != null) {
      assertEquals(ValidTimeBounds.fromInstant(to), range.end());
    }
  }

  private static void assertRefused(final ValidTimeSplitError code, final String reason, final Executable call) {
    final var refused = assertThrows(ValidTimeSplitException.class, call);
    assertEquals(code, refused.getCode());
    final String message = String.valueOf(refused.getMessage());
    assertTrue(message.startsWith(code.name() + ": "), message);
    assertTrue(message.contains(reason), message);
  }

  @Test
  void eachFactoryStatesBothEnds() {
    assertRange(MAR, JUN, ValidTimeRange.between(MAR, JUN));
    assertRange(MAR, null, ValidTimeRange.from(MAR));
    assertRange(null, JUN, ValidTimeRange.until(JUN));
    assertRange(null, null, ValidTimeRange.unbounded());
  }

  @Test
  void textAndInstantsNameTheSamePortion() {
    assertRange(MAR, JUN, ValidTimeRange.parse("2026-03-01T00:00:00Z", "2026-06-01T02:00:00+02:00"));
    assertRange(MAR, null, ValidTimeRange.parse("2026-03-01T00:00:00Z", null));
    assertRange(null, JUN, ValidTimeRange.parse(null, "2026-06-01T00:00:00Z"));
    assertRange(null, null, ValidTimeRange.parse(null, null));
  }

  @Test
  void anEmptyOrReversedPortionIsRefused() {
    assertRefused(ValidTimeSplitError.VTP0001, "not before", () -> ValidTimeRange.between(MAR, MAR));
    assertRefused(ValidTimeSplitError.VTP0001, "not before", () -> ValidTimeRange.between(JUN, MAR));
    assertRefused(ValidTimeSplitError.VTP0001, "not before",
        () -> ValidTimeRange.parse("2026-03-01T00:00:00Z", "2026-03-01T01:00:00+01:00"));
    assertRange(MAR, MAR.plusNanos(1_000), ValidTimeRange.between(MAR, MAR.plusNanos(1_000)));
  }

  @ParameterizedTest
  @CsvSource(nullValues = "null",
      value = {"2026-03-01, null, start", "soon, null, start", "2026-03-01T00:00:00.0000001Z, null, start",
          "null, 2026-03-01, end", "null, '', end", "2026-03-01T00:00:00Z, 2016-12-31T23:59:60Z, end",
          "soon, later, start"})
  void anEndThatIsNoInstantIsRefusedByName(final @Nullable String from, final @Nullable String to, final String which) {
    assertRefused(ValidTimeSplitError.VTP0002, which, () -> ValidTimeRange.parse(from, to));
  }

  @Test
  void anInstantOutsideTheContractIsRefusedNotRounded() {
    final Instant nanosecond = MAR.plusNanos(1);
    final Instant year10000 = Instant.parse("+10000-01-01T00:00:00Z");
    assertRefused(ValidTimeSplitError.VTP0002, "start", () -> ValidTimeRange.from(nanosecond));
    assertRefused(ValidTimeSplitError.VTP0002, "end", () -> ValidTimeRange.until(year10000));
    // The form of both ends comes first; only two instants can be compared.
    assertRefused(ValidTimeSplitError.VTP0002, "start", () -> ValidTimeRange.between(nanosecond, MAR));
    assertRefused(ValidTimeSplitError.VTP0002, "end", () -> ValidTimeRange.between(JUN, nanosecond));
  }

  @Test
  @SuppressWarnings("NullAway") // a caller without null checking
  void aMissingInstantIsAProgrammingErrorNotAnOpenEnd() {
    assertThrows(NullPointerException.class, () -> ValidTimeRange.from(null));
    assertThrows(NullPointerException.class, () -> ValidTimeRange.until(null));
    assertThrows(NullPointerException.class, () -> ValidTimeRange.between(null, JUN));
    assertThrows(NullPointerException.class, () -> ValidTimeRange.between(MAR, null));
  }

  @Test
  void showsItsEndsForMessagesAndLogs() {
    assertEquals("[2026-03-01T00:00:00Z, 2026-06-01T00:00:00Z)", ValidTimeRange.between(MAR, JUN).toString());
    assertEquals("[2026-03-01T00:00:00Z, unbounded)", ValidTimeRange.from(MAR).toString());
    assertEquals("[unbounded, 2026-06-01T00:00:00Z)", ValidTimeRange.until(JUN).toString());
    assertEquals("[unbounded, unbounded)", ValidTimeRange.unbounded().toString());
  }
}
