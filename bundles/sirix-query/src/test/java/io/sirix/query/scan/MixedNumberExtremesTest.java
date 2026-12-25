/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.query.scan;

import io.sirix.spec.Verifies;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * {@code min} and {@code max} over a field that holds integers, decimals and doubles together
 * return the extreme value itself: its own type and all its digits.
 */
@Verifies("QRY-903")
final class MixedNumberExtremesTest {

  private static final String RESOURCE = "r";
  private static final int REPETITIONS = 60;

  @TempDir
  Path dir;

  private QryFixture fixture;

  @BeforeEach
  void createFixture() {
    fixture = new QryFixture(dir, "db");
  }

  @AfterEach
  void dropFixture() {
    fixture.drop();
  }

  @ParameterizedTest
  @ValueSource(strings = {
      // an integer is the extreme, a decimal the other end, and the reverse
      "1 2.5 3", "1.5 2 3.5", "-3 -2.5 -1",
      // a double between, below and above exact numbers
      "1 2.5e0 3", "1.5e0 2 3.5e0", "1.25 2.5e0 3.75", "0.5e0 1 2.5 7.5e0",
      // doubles only
      "1.5e0 -2.5e0 7.25e0",
      // an integer that no double holds, beside doubles that it exceeds
      "9007199254740993 1.5e0", "-9007199254740993 1.5e0", "9223372036854775807 1.5e0 2.5",
      // a decimal with more digits than a double, and an integer outside the range of a long
      "0.12345678901234567890123 -1.0e0 1.0e0 5", "99999999999999999999 1.5e0 3", "-99999999999999999999.5 1.5e0 3",
      // both ends share a double with a number of another value: the first one of the document
      "9007199254740993 9007199254740992e0", "9007199254740992e0 9007199254740993", "0.1 0.1e0", "0.1e0 0.1"})
  void theExtremeKeepsItsTypeAndDigits(final String values) throws Exception {
    store(values.split(" "));
    final StringBuilder wrong = new StringBuilder();
    for (final String function : new String[] {"min", "max"}) {
      for (final String where : new String[] {" where $r.x ge -100000000000000000000", " where $r.y ge 0", ""}) {
        final String query = function + "(for $r in " + fixture.src(RESOURCE) + where + " return $r.x)";
        final QryFixture.Outcome expected = fixture.interpreter(query);
        final QryFixture.Outcome actual = fixture.autoWired(query);
        if (!expected.equals(actual)) {
          wrong.append('\n')
               .append(query)
               .append(": interpreter ")
               .append(expected)
               .append(", executor ")
               .append(actual);
        }
      }
    }
    assertEquals("", wrong.toString());
  }

  private void store(final String... values) throws Exception {
    final StringBuilder json = new StringBuilder("[");
    for (int repetition = 0; repetition < REPETITIONS; repetition++) {
      for (final String value : values) {
        json.append(json.length() == 1
            ? ""
            : ",").append("{\"x\":").append(value).append(",\"y\":").append(repetition).append('}');
      }
    }
    fixture.store(RESOURCE, json.append(']').toString());
  }
}
