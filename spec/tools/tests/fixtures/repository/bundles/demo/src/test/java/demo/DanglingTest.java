package demo;

import io.sirix.spec.Verifies;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;

final class DanglingTest {
  @Test
  @Verifies("FIX-999")
  void citesARequirementThatDoesNotExist() {
    assertEquals(42, new Demo().answer());
  }
}
