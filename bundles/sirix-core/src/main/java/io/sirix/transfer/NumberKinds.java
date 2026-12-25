package io.sirix.transfer;

import java.io.IOException;
import java.math.BigDecimal;
import java.math.BigInteger;

/**
 * The number types of an export (FMT-601); each is written with digits that give it back exactly.
 */
final class NumberKinds {

  private NumberKinds() {}

  static void write(final Number number, final ExportLines lines) throws IOException {
    lines.member("value");
    if (number instanceof Float || number instanceof Double) {
      if (Double.isFinite(number.doubleValue())) {
        lines.literal(number.toString());
      } else {
        lines.value(number.toString());
      }
    } else {
      lines.literal(number.toString());
    }
    lines.member("type").value(type(number));
  }

  private static String type(final Number number) {
    return switch (number) {
      case Integer _ -> "int";
      case Long _ -> "long";
      case Float _ -> "float";
      case Double _ -> "double";
      case BigInteger _ -> "integer";
      case BigDecimal _ -> "decimal";
      default -> throw new IllegalArgumentException("The export form has no number type " + number.getClass());
    };
  }

  /** Read the members {@code value} and {@code type} at the current position. */
  static Number read(final ImportLines lines) {
    lines.required("value");
    final boolean named = lines.isString();
    final String text = named
        ? lines.string()
        : lines.number();
    lines.required("type");
    final String type = lines.string();
    try {
      if (named) {
        return notFinite(text, type, lines);
      }
      return switch (type) {
        case "int" -> Integer.parseInt(text);
        case "long" -> Long.parseLong(text);
        case "float" -> finite(Float.parseFloat(text), text, lines);
        case "double" -> finite(Double.parseDouble(text), text, lines);
        case "integer" -> new BigInteger(text);
        case "decimal" -> new BigDecimal(text);
        default -> throw lines.refuse("Unknown number type " + type, null);
      };
    } catch (final NumberFormatException e) {
      throw lines.refuse("The number " + text + " is no " + type, e);
    }
  }

  private static Number finite(final Number number, final String text, final ImportLines lines) {
    if (!Double.isFinite(number.doubleValue())) {
      throw lines.refuse("The number " + text + " is too large for its type", null);
    }
    return number;
  }

  private static Number notFinite(final String text, final String type, final ImportLines lines) {
    final double value = switch (text) {
      case "NaN" -> Double.NaN;
      case "Infinity" -> Double.POSITIVE_INFINITY;
      case "-Infinity" -> Double.NEGATIVE_INFINITY;
      default -> throw lines.refuse("The value of a number is the string " + text, null);
    };
    return switch (type) {
      case "double" -> value;
      case "float" -> (float) value;
      default -> throw lines.refuse("The type " + type + " has no value " + text, null);
    };
  }
}
