package io.sirix.service.validtime;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.sirix.spec.Verifies;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

/** Stored bounds are checked strictly (VTP-103), and a refusal is {@code VTP0003} (VTP-603). */
@Verifies("VTP-103")
@Verifies("VTP-603")
final class StoredValidityTest {

  private static final String JAN = "2026-01-01T00:00:00Z";
  private static final String JUL = "2026-07-01T00:00:00Z";

  private final StoredValidity validity = new StoredValidity();

  @Test
  void readsTwoFiniteBounds() {
    validity.read(2, JAN, "2026-07-01T02:00:00+02:00");
    assertTrue(validity.hasStart());
    assertTrue(validity.hasEnd());
    assertEquals(ValidTimeBounds.parse(JAN), validity.start());
    assertEquals(ValidTimeBounds.parse(JUL), validity.end());
  }

  @Test
  void anAbsentBoundOrAStoredNullIsUnbounded() {
    validity.read(2, JAN, null);
    assertTrue(validity.hasStart());
    assertFalse(validity.hasEnd());
    assertEquals(ValidTimeBounds.parse(JAN), validity.start());

    validity.read(3, null, JUL);
    assertFalse(validity.hasStart());
    assertTrue(validity.hasEnd());
    assertEquals(ValidTimeBounds.parse(JUL), validity.end());
  }

  @Test
  void oneMicrosecondIsAValidity() {
    validity.read(2, "2026-01-01T00:00:00.000001Z", "2026-01-01T00:00:00.000002Z");
    assertEquals(1, validity.end() - validity.start());
  }

  @ParameterizedTest
  @CsvSource(nullValues = "null",
      value = {"null, null, no finite bound", "soon, null, start", "null, soon, end",
          "soon, 2026-07-01T00:00:00Z, start", "2026-01-01T00:00:00Z, soon, end", "'', 2026-07-01T00:00:00Z, start",
          "2026-01-01T00:00:00Z, '', end", "2026-01-01, 2026-07-01T00:00:00Z, start",
          "2026-01-01T00:00:00Z, 2026-07-01T00:00:00.0000001Z, end",
          "2026-07-01T00:00:00Z, 2026-07-01T00:00:00Z, not before",
          "2026-07-01T00:00:00Z, 2026-07-01T02:00:00+02:00, not before",
          "2026-07-01T00:00:00Z, 2026-01-01T00:00:00Z, not before"})
  void refusesABadRecordByItsNodeKey(final @Nullable String from, final @Nullable String to, final String reason) {
    final var refused =
        assertThrows(ValidTimeSplitException.class, () -> validity.read(9_007_199_254_740_993L, from, to));
    assertEquals(ValidTimeSplitError.VTP0003, refused.getCode());
    final String message = String.valueOf(refused.getMessage());
    assertTrue(message.startsWith("VTP0003: "), message);
    assertTrue(message.contains("9007199254740993"), message);
    assertTrue(message.contains(reason), message);
  }

  @Test
  void aReusedReaderKeepsNothingOfTheRecordBefore() {
    validity.read(2, JAN, JUL);
    assertThrows(ValidTimeSplitException.class, () -> validity.read(3, null, null));
    validity.read(4, null, JAN);
    assertFalse(validity.hasStart());
    assertEquals(ValidTimeBounds.parse(JAN), validity.end());
  }
}
