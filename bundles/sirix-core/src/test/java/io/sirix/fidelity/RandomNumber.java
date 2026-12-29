package io.sirix.fidelity;

import java.util.Random;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.util.SplittableRandom;

/** Numbers of every type a JSON resource stores, often at the limits of the type. */
final class RandomNumber {

  private static final double[] DOUBLES = {0.0, -0.0, 1.0, -1.0, 0.1, 1e22, 1e23, 1e300, 1e-300, Double.MIN_VALUE,
      -Double.MIN_VALUE, Double.MIN_NORMAL, Double.MAX_VALUE, -Double.MAX_VALUE, 9007199254740993.0, 4.35, 17.125};
  private static final float[] FLOATS =
      {0.0f, -0.0f, 1.0f, 0.1f, Float.MIN_VALUE, Float.MIN_NORMAL, Float.MAX_VALUE, -Float.MAX_VALUE, 16777217f, 3.3f};
  private static final String[] DECIMALS = {"0", "-0", "0.0", "0.00", "1.0", "1.10", "1.100", "-1.10", "1E+5", "1E-5",
      "1E+1000", "1E-1000", "1.5E+2147483647", "1.5E-2147483646", "123456789012345678901234567890.1234567890",
      "9223372036854775807.0", "9223372036854775808", "-9223372036854775809.5", "0.1000000000000000055511151231257827",
      "1267650600228229401496703205376.0", "100", "1E+2", "10E+1"};

  private RandomNumber() {}

  static Number number(final SplittableRandom random) {
    return switch (random.nextInt(8)) {
      case 0 -> edge(random, Integer.MIN_VALUE, Integer.MAX_VALUE).intValue();
      case 1 -> edge(random, Long.MIN_VALUE, Long.MAX_VALUE);
      case 2 -> DOUBLES[random.nextInt(DOUBLES.length)];
      case 3 -> FLOATS[random.nextInt(FLOATS.length)];
      case 4 -> new BigDecimal(DECIMALS[random.nextInt(DECIMALS.length)]);
      case 5 -> BigInteger.valueOf(random.nextLong(-2, 3))
                          .shiftLeft(random.nextInt(63, 700))
                          .add(BigInteger.valueOf(random.nextLong(-2, 3)));
      case 6 -> {
        final double any = Double.longBitsToDouble(random.nextLong());
        yield Double.isFinite(any)
            ? any
            : 2.5;
      }
      default -> random.nextInt(-300, 300);
    };
  }

  private static Long edge(final SplittableRandom random, final long least, final long most) {
    return switch (random.nextInt(5)) {
      case 0 -> least;
      case 1 -> most;
      case 2 -> least + random.nextInt(3);
      case 3 -> most - random.nextInt(3);
      default -> (long) random.nextInt();
    };
  }

  /** A JSON literal for a number. */
  static String literal(final SplittableRandom random) {
    return switch (random.nextInt(6)) {
      case 0 -> DECIMALS[random.nextInt(8)];
      case 1 -> Long.toString(edge(random, Long.MIN_VALUE, Long.MAX_VALUE));
      case 2 -> new BigInteger(random.nextInt(60, 400), new Random(random.nextLong())).toString();
      case 3 -> Double.toString(DOUBLES[random.nextInt(DOUBLES.length)]);
      case 4 -> random.nextInt(-999, 999) + "." + "0".repeat(random.nextInt(3)) + random.nextInt(99)
          + (random.nextBoolean()
              ? "e" + random.nextInt(-400, 400)
              : "");
      default -> Integer.toString(random.nextInt(-300, 300));
    };
  }
}
