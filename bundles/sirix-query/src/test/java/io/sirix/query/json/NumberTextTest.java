/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.query.json;

import static org.junit.jupiter.api.Assertions.assertEquals;

import io.sirix.spec.Verifies;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

/**
 * The text XPath gives a double or float (XQuery functions and operators, casting to xs:string).
 */
@Verifies("TXN-921")
class NumberTextTest {

  @ParameterizedTest
  @CsvSource({"0,0", "-0.0,-0", "NaN,NaN", "Infinity,INF", "-Infinity,-INF", "1,1", "-1.5,-1.5", "999999,999999",
      "1000000,1.0E6", "-1000000,-1.0E6", "-9999999,-9.999999E6", "1.5E7,1.5E7", "-1.5E-7,-1.5E-7"})
  void aDoubleAndAFloatHaveTheTextOfXPath(final String number, final String text) {
    assertEquals(text, NumberText.of(Double.parseDouble(number)));
    assertEquals(text, NumberText.of(Float.parseFloat(number)));
  }

  /** The least number without an exponent; the float next to it is less. */
  @Test
  void aMillionthHasNoExponent() {
    assertEquals("0.000001", NumberText.of(1e-6));
    assertEquals("1.0E-6", NumberText.of(1e-6f));
  }
}
