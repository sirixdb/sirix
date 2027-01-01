/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.query.scan;

import java.math.BigDecimal;

/**
 * What a condition of a {@code where} clause answers for a value that is not of the type its
 * literal asks for (QRY-208). Pure functions over primitives: they run per record.
 */
final class WhereRules {

  /** Comparison operators, decoded once per query. */
  static final int GT = 1;
  static final int LT = 2;
  static final int GE = 3;
  static final int LE = 4;
  static final int EQ = 5;
  static final int NE = 6;

  /** What a record holds under a field. */
  static final byte MISSING = 0;
  static final byte LONG = 1;
  static final byte BOOLEAN = 2;
  static final byte TEXT = 3;
  static final byte DOUBLE = 4;
  static final byte DECIMAL = 5;
  static final byte NULL = 6;
  /** An array or an object. */
  static final byte COMPLEX = 7;
  /** A float, which the interpreter compares by a rule of its own. */
  static final byte FLOAT = 8;

  /** Outcomes of a condition. */
  static final byte FALSE = 0;
  static final byte TRUE = 1;
  /** The interpreter raises an error here, or decides by a rule of its own: it has to answer. */
  static final byte UNDECIDED = 2;

  /** Sets of kinds, one bit each: the ones the typed kernels of a condition decide by themselves. */
  static final int EVERY_KIND = -1;
  static final int NUMERIC_KINDS = 1 << MISSING | 1 << LONG | 1 << DOUBLE | 1 << DECIMAL;
  static final int TEXT_KINDS = 1 << MISSING | 1 << TEXT;
  static final int BOOLEAN_KINDS = 1 << MISSING | 1 << BOOLEAN;

  private WhereRules() {}

  /** Whether {@code kind} is in the set {@code kinds}. */
  static boolean contains(final int kinds, final byte kind) {
    return (kinds >>> kind & 1) != 0;
  }

  /**
   * {@code v op literal} for a value the literal's own type does not cover: a missing value compares
   * to nothing, null is below every number and every text, and everything else is an error.
   */
  static byte compareOther(final byte kind, final int operator) {
    return switch (kind) {
      case MISSING -> FALSE;
      case NULL -> operator == NE || operator == LT || operator == LE
          ? TRUE
          : FALSE;
      default -> UNDECIDED;
    };
  }

  /** {@code contains(v, literal)} for a value that is no text: only a missing one is no error. */
  static byte containsOther(final byte kind) {
    return kind == MISSING
        ? FALSE
        : UNDECIDED;
  }

  /** The effective boolean value of a value that is neither a boolean, a number nor a text. */
  static byte truthOther(final byte kind) {
    return kind == MISSING || kind == NULL
        ? FALSE
        : UNDECIDED;
  }

  static boolean truth(final long value) {
    return value != 0L;
  }

  static boolean truth(final double value) {
    return value != 0.0d && !Double.isNaN(value);
  }

  static boolean truth(final BigDecimal value) {
    return value.signum() != 0;
  }

  static boolean truth(final String value) {
    return !value.isEmpty();
  }
}
