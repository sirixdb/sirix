package io.sirix.query.json;

import java.math.BigDecimal;

/**
 * The text of an xs:double and an xs:float. Brackit's own drops the zeros at the end of an
 * exponent, so it prints {@code 1.0E10} as {@code 1.0E1}, and rounds a small fraction. This text
 * has the same form and reads back as the same number (TXN-921).
 */
final class NumberText {

  private NumberText() {}

  static String of(final double value) {
    return text(value, Math.abs(value), value == 0
        ? ""
        : Double.toString(value));
  }

  static String of(final float value) {
    return text(value, Math.abs(value), value == 0
        ? ""
        : Float.toString(value));
  }

  /** @param shortest the shortest text of Java, which reads back as the number */
  // Sonar S3776: runs for every number of an answer and is kept as one compiled unit. Splitting it
  // changes
  // what the compiler inlines there.
  @SuppressWarnings("java:S3776")
  private static String text(final double value, final double magnitude, final String shortest) {
    if (Double.isNaN(value)) {
      return "NaN";
    }
    if (value == 0) {
      return Double.compare(value, 0.0) == 0
          ? "0"
          : "-0";
    }
    if (magnitude == Double.POSITIVE_INFINITY) {
      return value == Double.NEGATIVE_INFINITY
          ? "-INF"
          : "INF";
    }
    if (magnitude >= 1e-6 && magnitude < 1e6) {
      return shortest.endsWith(".0")
          ? shortest.substring(0, shortest.length() - 2)
          : shortest.contains("E")
              ? new BigDecimal(shortest).stripTrailingZeros().toPlainString()
              : shortest;
    }
    if (shortest.contains("E")) {
      return shortest;
    }
    // Java writes 1.0E6 up to 1.0E7 without an exponent.
    final String digits = new BigDecimal(shortest).stripTrailingZeros().unscaledValue().abs().toString();
    return (shortest.charAt(0) == '-'
        ? "-"
        : "") + digits.charAt(0) + '.'
        + (digits.length() == 1
            ? "0"
            : digits.substring(1))
        + "E6";
  }
}
