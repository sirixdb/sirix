/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.query.scan;

import io.sirix.spec.Verifies;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;

import static io.sirix.query.scan.WhereRules.EQ;
import static io.sirix.query.scan.WhereRules.FALSE;
import static io.sirix.query.scan.WhereRules.GE;
import static io.sirix.query.scan.WhereRules.GT;
import static io.sirix.query.scan.WhereRules.LE;
import static io.sirix.query.scan.WhereRules.LT;
import static io.sirix.query.scan.WhereRules.NE;
import static io.sirix.query.scan.WhereRules.TRUE;
import static io.sirix.query.scan.WhereRules.UNDECIDED;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** The rows of QRY-208's table for values of another type than the literal's. */
@Verifies("QRY-208")
final class WhereRulesTest {

  private static final byte[] TYPED =
      {WhereRules.LONG, WhereRules.BOOLEAN, WhereRules.TEXT, WhereRules.DOUBLE, WhereRules.DECIMAL, WhereRules.COMPLEX};

  @Test
  void aMissingValueComparesToNothing() {
    for (final int operator : new int[] {EQ, NE, LT, LE, GT, GE}) {
      assertEquals(FALSE, WhereRules.compareOther(WhereRules.MISSING, operator), "operator " + operator);
    }
  }

  @Test
  void nullIsBelowEverything() {
    for (final int operator : new int[] {NE, LT, LE}) {
      assertEquals(TRUE, WhereRules.compareOther(WhereRules.NULL, operator), "operator " + operator);
    }
    for (final int operator : new int[] {EQ, GT, GE}) {
      assertEquals(FALSE, WhereRules.compareOther(WhereRules.NULL, operator), "operator " + operator);
    }
  }

  @Test
  void everyOtherTypeIsLeftToTheInterpreter() {
    for (final byte kind : TYPED) {
      for (final int operator : new int[] {EQ, NE, LT, LE, GT, GE}) {
        assertEquals(UNDECIDED, WhereRules.compareOther(kind, operator), "kind " + kind + ", operator " + operator);
      }
      assertEquals(UNDECIDED, WhereRules.containsOther(kind), "kind " + kind);
    }
    assertEquals(UNDECIDED, WhereRules.containsOther(WhereRules.NULL));
    assertEquals(FALSE, WhereRules.containsOther(WhereRules.MISSING));
  }

  @Test
  void theTruthOfAValue() {
    assertEquals(FALSE, WhereRules.truthOther(WhereRules.MISSING));
    assertEquals(FALSE, WhereRules.truthOther(WhereRules.NULL));
    assertEquals(UNDECIDED, WhereRules.truthOther(WhereRules.COMPLEX));
    assertFalse(WhereRules.truth(0L));
    assertTrue(WhereRules.truth(-1L));
    assertTrue(WhereRules.truth(1L << 32));
    assertFalse(WhereRules.truth(0.0d));
    assertFalse(WhereRules.truth(-0.0d));
    assertFalse(WhereRules.truth(Double.NaN));
    assertTrue(WhereRules.truth(0.25d));
    assertTrue(WhereRules.truth(Double.POSITIVE_INFINITY));
    assertFalse(WhereRules.truth(new BigDecimal("0.00")));
    assertTrue(WhereRules.truth(new BigDecimal("-0.25")));
    assertFalse(WhereRules.truth(""));
    assertTrue(WhereRules.truth("0"));
  }

  @Test
  void theSetsOfKindsAreTheOnesOfTheirTypes() {
    for (byte kind = WhereRules.MISSING; kind <= WhereRules.COMPLEX; kind++) {
      final boolean missing = kind == WhereRules.MISSING;
      final boolean number = kind == WhereRules.LONG || kind == WhereRules.DOUBLE || kind == WhereRules.DECIMAL;
      assertTrue(WhereRules.contains(WhereRules.EVERY_KIND, kind), "kind " + kind);
      assertEquals(missing || number, WhereRules.contains(WhereRules.NUMERIC_KINDS, kind), "kind " + kind);
      assertEquals(missing || kind == WhereRules.TEXT, WhereRules.contains(WhereRules.TEXT_KINDS, kind),
          "kind " + kind);
      assertEquals(missing || kind == WhereRules.BOOLEAN, WhereRules.contains(WhereRules.BOOLEAN_KINDS, kind),
          "kind " + kind);
    }
  }
}
