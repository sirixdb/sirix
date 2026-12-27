package io.sirix.service.validtime;

import static org.junit.jupiter.api.Assertions.assertEquals;

import io.sirix.spec.Verifies;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

/** The exception carries its code, for the program and in the message (VTP-603). */
@Verifies("VTP-603")
final class ValidTimeSplitExceptionTest {

  @ParameterizedTest
  @EnumSource
  void carriesItsCode(final ValidTimeSplitError code) {
    final var exception = new ValidTimeSplitException(code, "100% of record 7");
    assertEquals(code, exception.getCode());
    assertEquals(code + ": 100% of record 7", exception.getMessage());
  }
}
