package demo;

import io.sirix.spec.Verifies;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;

final class DefaultTest {
  @Test
  @Verifies("FIX-101")
  void answers() {
    assertEquals(42, new Demo().answer());
  }
}
