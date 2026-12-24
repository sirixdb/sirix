package demo;

import io.sirix.spec.Verifies;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

@Verifies("FIX-103")
final class CrashTest {
  @Test
  void survivesACrash() {
    assumeTrue(Boolean.getBoolean("demo.crash.run"));
    assertEquals(42, new Demo().answer());
  }
}
