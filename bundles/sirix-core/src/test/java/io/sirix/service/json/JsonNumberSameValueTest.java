package io.sirix.service.json;

import io.sirix.spec.Verifies;
import net.jqwik.api.Arbitraries;
import net.jqwik.api.Arbitrary;
import net.jqwik.api.Combinators;
import net.jqwik.api.ForAll;
import net.jqwik.api.Property;
import net.jqwik.api.Provide;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * JAPI-307: two stored numbers are equal exactly when their JSON texts denote one decimal number.
 */
@Verifies("JAPI-307")
class JsonNumberSameValueTest {

  private static void assertSame(final Number first, final Number second) {
    assertTrue(JsonNumber.sameValue(first, second), first + " and " + second);
    assertTrue(JsonNumber.sameValue(second, first), second + " and " + first);
  }

  private static void assertDifferent(final Number first, final Number second) {
    assertFalse(JsonNumber.sameValue(first, second), first + " and " + second);
    assertFalse(JsonNumber.sameValue(second, first), second + " and " + first);
  }

  @Test
  void everySpellingOfOneNumberIsEqual() {
    final List<Number> ones = List.of(1, 1L, (short) 1, (byte) 1, 1.0d, 1.0f, BigInteger.ONE, BigDecimal.ONE,
        new BigDecimal("1.0"), new BigDecimal("1.00"), new BigDecimal("10E-1"));
    for (final Number first : ones) {
      for (final Number second : ones) {
        assertSame(first, second);
      }
      assertDifferent(first, 2);
      assertDifferent(first, new BigDecimal("1.0000000000000000000001"));
    }
  }

  @Test
  void zeroHasNoSign() {
    for (final Number zero : List.of(0, 0L, 0.0d, -0.0d, 0.0f, -0.0f, BigInteger.ZERO, new BigDecimal("0.000"))) {
      assertSame(0, zero);
      assertSame(-0.0d, zero);
      assertDifferent(zero, Double.MIN_VALUE);
    }
  }

  @Test
  void aBinaryFractionIsTheDecimalItIsServedAs() {
    assertSame(0.1d, new BigDecimal("0.1"));
    assertSame(0.1f, new BigDecimal("0.10"));
    assertSame(0.1f, 0.1d);
    assertSame(2.5e-7d, new BigDecimal("0.00000025"));
    assertDifferent(0.1d, new BigDecimal(0.1d));
  }

  @Test
  void neighboursBeyondTheReachOfADoubleDiffer() {
    assertDifferent(9007199254740993L, 9007199254740992.0d);
    assertDifferent(Long.MAX_VALUE, Long.MAX_VALUE - 1);
    assertDifferent(Long.MAX_VALUE, BigInteger.valueOf(Long.MAX_VALUE).add(BigInteger.ONE));
    // The low 64 bits agree.
    assertDifferent(1L, BigInteger.ONE.shiftLeft(64).add(BigInteger.ONE));
    assertSame(Long.MAX_VALUE, BigInteger.valueOf(Long.MAX_VALUE));
    assertSame(Integer.MIN_VALUE, (long) Integer.MIN_VALUE);
    assertDifferent(Integer.MIN_VALUE, 1L << 31);
  }

  @Test
  void aValueWithoutJsonTextEqualsOnlyItself() {
    final List<Number> values = List.of(Double.NaN, Double.POSITIVE_INFINITY, Double.NEGATIVE_INFINITY);
    for (final Number first : values) {
      for (final Number second : values) {
        assertEquals(first.equals(second), JsonNumber.sameValue(first, second), first + " and " + second);
      }
      assertSame(first, first.floatValue());
      assertDifferent(first, 0);
      assertDifferent(first, new BigDecimal("1e400"));
      assertDifferent(first.floatValue(), Long.MAX_VALUE);
    }
  }

  @Provide
  Arbitrary<Number> numbers() {
    final Arbitrary<Long> integers = Arbitraries.oneOf(Arbitraries.longs(), Arbitraries.longs().between(-3, 3));
    final Arbitrary<BigDecimal> decimals =
        Combinators.combine(integers, Arbitraries.integers().between(-3, 3)).as(BigDecimal::valueOf);
    return Arbitraries.oneOf(integers.map(value -> (Number) value), integers.map(Long::intValue),
        integers.map(Long::doubleValue), integers.map(value -> value / 4.0f), integers.map(BigInteger::valueOf),
        decimals.map(value -> value), decimals.map(BigDecimal::doubleValue));
  }

  @Property(tries = 5_000)
  void equalityIsThatOfTheServedTexts(@ForAll("numbers") final Number first, @ForAll("numbers") final Number second) {
    final boolean expected = new BigDecimal(first.toString()).subtract(new BigDecimal(second.toString())).signum() == 0;
    assertEquals(expected, JsonNumber.sameValue(first, second), first + " and " + second);
  }
}
