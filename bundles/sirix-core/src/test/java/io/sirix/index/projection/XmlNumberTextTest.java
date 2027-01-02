/*
 * Copyright (c) 2027, SirixDB. All rights reserved.
 */
package io.sirix.index.projection;

import io.brackit.query.jdm.Type;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.util.Random;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * TXN-916, items 4 and 5: which texts are numbers, their value, and whether the value gives back
 * the text.
 */
@Verifies("TXN-916")
final class XmlNumberTextTest {

  private final XmlNumberText reader = new XmlNumberText();

  @ParameterizedTest
  @ValueSource(strings = {"", " ", "+", "-", ".", "e1", "1e", "1e+", "1 2", "1d", "1f", "0x10", "INF", "-INF", "NaN",
      "1,5", "--1", "1.2.3", "\u0663", "\u00a01", "1e400", "-1e400"})
  void textsWithoutAFiniteNumber(final String text) {
    final byte[] utf8 = text.getBytes(StandardCharsets.UTF_8);
    assertFalse(reader.read(utf8, utf8.length));
  }

  @ParameterizedTest
  @ValueSource(strings = {"0", "1", "-1", "+1", "007", "1.50", "1.", ".5", "-.5", " 3 ", "\n4\t\r", "1e2", "1E-2",
      "1e+2", "-0", "0.0", "0e5", "123456789012345", "1234567890123456", "9007199254740993", "0.000001", "1e22", "1e23",
      "1e-22", "1e-23", "4.9e-324", "1e-400", "1.7976931348623157e308", "0.1", "19.90", "000000000000000000001",
      "0.00000000000000000000000000012", "9007199254740992", "-9007199254740992", "-9007199254740993", "9007199254740994",
      "9007199254740992.5", "9007199254740992.0", "90071992547409930e-1", "900719925474099.2e1", "900719925474099.3e1",
      "1.00000000000000000001", "1.00000000000000000000", "0.99999999999999999999", "100000000000000000000e-20",
      "100000000000000000001e-20", "0e-400", "0e99999999", "1e-99999999", "4503599627370496.5"})
  void valueAndPlainForm(final String text) {
    check(text);
  }

  /** An exponent that no double and no {@code int} holds still does not make an integer of a fraction. */
  @Test
  void anExponentBeyondEveryLimit() {
    final byte[] zero = "0e-99999999999999999999".getBytes(StandardCharsets.UTF_8);
    assertTrue(reader.read(zero, zero.length));
    assertTrue(reader.isExactInteger());
    final byte[] fraction = "1e-99999999999999999999".getBytes(StandardCharsets.UTF_8);
    assertTrue(reader.read(fraction, fraction.length));
    assertEquals(0.0, reader.value());
    assertFalse(reader.isExactInteger());
    final byte[] zeros = ("1" + "0".repeat(1_100_000) + "e-99999999999999999999").getBytes(StandardCharsets.UTF_8);
    assertTrue(reader.read(zeros, zeros.length));
    assertFalse(reader.isExactInteger(), "more zeros than the exponent that is kept, and still a fraction");
  }

  @Test
  void randomNumbersHaveTheValueOfTheCast() {
    final Random random = new Random(915);
    for (int round = 0; round < 200_000; round++) {
      final StringBuilder text = new StringBuilder();
      if (random.nextInt(3) == 0) {
        text.append(random.nextBoolean()
            ? '-'
            : '+');
      }
      digits(random, text, random.nextInt(20));
      if (random.nextBoolean()) {
        text.append('.');
        digits(random, text, random.nextInt(20));
      }
      if (text.chars().noneMatch(Character::isDigit)) {
        text.append('0');
      }
      if (random.nextInt(4) == 0) {
        text.append('e').append(random.nextInt(61) - 30);
      }
      check(text.toString());
    }
  }

  private static void digits(final Random random, final StringBuilder text, final int count) {
    for (int digit = 0; digit < count; digit++) {
      text.append(random.nextInt(3) == 0
          ? 0
          : random.nextInt(10));
    }
  }

  private void check(final String text) {
    final byte[] utf8 = (text + "99").getBytes(StandardCharsets.UTF_8);
    assertTrue(reader.read(utf8, utf8.length - 2), text);
    final double expected = Double.parseDouble(text.strip());
    assertEquals(expected, reader.value(), text);
    assertEquals(expected == 0 && text.contains("-") && !text.contains("e"),
        reader.isNegativeZero() && !text.contains("e"), text);
    assertEquals(XmlProjectionOracle.number(Type.LON, text) != null, reader.isExactInteger(), text);
    assertEquals(XmlProjectionOracle.plain(Type.DBL, text), reader.isPlainDouble(), text);
    assertEquals(XmlProjectionOracle.plain(Type.LON, text), reader.isPlainInteger(), text);
    if (reader.isPlainDouble()) {
      assertEquals(text, rebuilt(reader.value()), "the value gives back the text");
    }
  }

  private static String rebuilt(final double value) {
    return value == 0
        ? "0"
        : new BigDecimal(Double.toString(value)).stripTrailingZeros().toPlainString();
  }
}
