package io.sirix.durability;

import java.util.List;
import java.util.SplittableRandom;

/**
 * Values that a compact form must keep exactly or leave alone: text that only looks like a time, a
 * date or a number, numbers at the ends of their types, empty, long and unusual strings.
 */
final class OddValues {

  static final List<String> TEXTS =
      List.of("", " ", "0", "00", "-0", "007", "+1", "1.", "1.0", "1.10", ".5", "1e5", "1E5", "0x10", "NaN", "Infinity",
          "true", "null", "9223372036854775807", "9223372036854775808", "-9223372036854775808", "-9223372036854775809",
          "2024-01-01", "2024-1-1", "2024-02-30", "2023-02-29", "0000-00-00", "9999-12-31", "-0001-01-01",
          "+12024-01-01", "2024-01-01T00:00:00Z", "2024-01-01T00:00:00", "2024-01-01T24:00:00Z", "2024-01-01T23:59:60Z",
          "2024-01-01t00:00:00z", "2024-01-01 00:00:00", "2024-01-01T00:00:00.0Z", "2024-01-01T00:00:00.000Z",
          "2024-01-01T00:00:00.123456789Z", "2024-01-01T00:00:00+00:00", "2024-01-01T00:00:00-00:00",
          "2024-01-01T00:00:00+14:00", "2024-01-01T00:00:00Z ", " 2024-01-01T00:00:00Z", "2024-13-01T00:00:00Z",
          "2024-01-32", "24:00:00", "\u0000", "a\u0000b", "\u0001", "\u007f", "\u0080", "\u07ff", "\u0800", "\uffff",
          "\ud83d\ude00", "e\u0301", "\u00e9", "\u0130", "\u202e", "\r\n\t", "\"\\/", "٢٠٢٤-٠١-٠١");

  static final List<String> NUMBERS = List.of("0", "-0", "0.0", "-0.0", "1", "1.0", "1.10", "0.1", "0.2", "0.3", "1e0",
      "1e5", "100000", "1E-7", "123456789.123456789", "2147483647", "2147483648", "-2147483648", "-2147483649",
      "9007199254740991", "9007199254740992", "9007199254740993", "9223372036854775806", "9223372036854775807",
      "9223372036854775808", "-9223372036854775808", "-9223372036854775809", "18446744073709551616",
      "123456789012345678901234567890", "0.1234567890123456789012345", "1.7976931348623157E308", "4.9E-324",
      "2.2250738585072014E-308", "3.4028235E38", "1.4E-45", "16777217", "0.30000000000000004", "1e22", "1e23", "33.33",
      "-33.33", "99999999999999999999.5");

  /**
   * Lengths around the largest record of a page, the largest key and the largest block of a codec.
   */
  private static final int[] LENGTHS = {1, 7, 8, 63, 64, 65, 235, 236, 237, 255, 256, 257, 900, 1_000, 1_022, 1_023,
      1_024, 1_025, 2_047, 2_048, 4_096, 8_191, 16_384, 40_000, 70_000};

  private OddValues() {}

  static String text(final SplittableRandom random) {
    return switch (random.nextInt(8)) {
      case 0, 1, 2 -> TEXTS.get(random.nextInt(TEXTS.size()));
      case 3 -> "name-" + random.nextInt(30);
      case 4 -> NUMBERS.get(random.nextInt(NUMBERS.size()));
      case 5 -> sized(random, random.nextInt(400));
      default -> "word" + Long.toString(random.nextLong(1L << 40), 36);
    };
  }

  /** Text of any size up to {@code most} characters; the sizes around the limits come often. */
  static String anySize(final SplittableRandom random, final int most) {
    final int length = random.nextInt(3) == 0
        ? random.nextInt(most)
        : LENGTHS[random.nextInt(LENGTHS.length)];
    return sized(random, Math.min(length, most));
  }

  private static String sized(final SplittableRandom random, final int length) {
    final StringBuilder text = new StringBuilder(length);
    final boolean repeating = random.nextBoolean();
    while (text.length() < length) {
      if (repeating) {
        text.append("abcdefgh");
      } else if (random.nextInt(40) == 0) {
        text.append(random.nextBoolean()
            ? "\u20ac"
            : "\ud83d\ude00");
      } else {
        text.append((char) (' ' + 1 + random.nextInt(90)));
      }
    }
    if (text.length() > length) {
      // Never cut a surrogate pair in two: half a pair is no character.
      text.setLength(length > 0 && Character.isHighSurrogate(text.charAt(length - 1))
          ? length - 1
          : length);
    }
    return text.toString();
  }

  static String number(final SplittableRandom random) {
    return switch (random.nextInt(5)) {
      case 0, 1 -> NUMBERS.get(random.nextInt(NUMBERS.size()));
      case 2 -> Long.toString(random.nextLong());
      case 3 -> random.nextInt(-9_999, 9_999) + "." + random.nextInt(10, 99);
      default -> Integer.toString(random.nextInt(-300, 300));
    };
  }
}
