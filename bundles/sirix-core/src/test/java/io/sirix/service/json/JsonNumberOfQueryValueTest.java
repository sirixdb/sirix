package io.sirix.service.json;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;

import io.brackit.query.atomic.Dbl;
import io.brackit.query.atomic.Dec;
import io.brackit.query.atomic.Flt;
import io.brackit.query.atomic.Int;
import io.brackit.query.atomic.Int32;
import io.brackit.query.atomic.Int64;
import io.brackit.query.atomic.Numeric;
import io.sirix.spec.Verifies;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.util.List;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

/** TXN-921: a number of a query is stored as the same number, an integer in the narrowest class. */
@Verifies("TXN-921")
class JsonNumberOfQueryValueTest {

  static Stream<Arguments> numbers() {
    final BigInteger pastLong = BigInteger.ONE.shiftLeft(63);
    final BigInteger pastInt = BigInteger.ONE.shiftLeft(31);
    return Stream.of(Arguments.of(new Dbl(3.5e50), 3.5e50), Arguments.of(new Dbl(-0.0), -0.0),
        Arguments.of(new Flt(1.5e30f), 1.5e30f), Arguments.of(new Int32(Integer.MIN_VALUE), Integer.MIN_VALUE),
        Arguments.of(new Int64(Long.MAX_VALUE), Long.MAX_VALUE),
        Arguments.of(new Dec(new BigDecimal("1.10")), new BigDecimal("1.10")),
        Arguments.of(new Int(new BigDecimal(pastInt.subtract(BigInteger.ONE))), Integer.MAX_VALUE),
        Arguments.of(new Int(new BigDecimal(pastInt)), 1L + Integer.MAX_VALUE),
        Arguments.of(new Int(new BigDecimal(pastInt.negate())), Integer.MIN_VALUE),
        Arguments.of(new Int(new BigDecimal(pastInt.negate().subtract(BigInteger.ONE))), Integer.MIN_VALUE - 1L),
        Arguments.of(new Int(new BigDecimal(pastLong.subtract(BigInteger.ONE))), Long.MAX_VALUE),
        Arguments.of(new Int(new BigDecimal(pastLong)), pastLong),
        Arguments.of(new Int(new BigDecimal(pastLong.negate())), Long.MIN_VALUE),
        Arguments.of(new Int(new BigDecimal(pastLong.negate().subtract(BigInteger.ONE))),
            pastLong.negate().subtract(BigInteger.ONE)));
  }

  @ParameterizedTest
  @MethodSource("numbers")
  void theNumberIsTheSame(final Numeric given, final Number stored) {
    assertEquals(stored, JsonNumber.of(given));
  }

  @Test
  void aNumberThatCanBeStoredIsHandedBackAsItIs() {
    for (final Number number : List.<Number>of(1, 1L, 1.5, 1.5f, BigInteger.TEN, new BigDecimal("1.0"))) {
      assertSame(number, JsonNumber.requireStorable(number));
    }
  }
}
