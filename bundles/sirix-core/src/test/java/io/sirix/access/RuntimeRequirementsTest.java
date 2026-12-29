package io.sirix.access;

import io.sirix.spec.Verifies;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** JAPI-115: which option is named, and that a message helps in each place it can be added. */
@Verifies("JAPI-115")
final class RuntimeRequirementsTest {

  private static final String VECTOR = "--add-modules=jdk.incubator.vector";

  private static final String NATIVE = "--enable-native-access=ALL-UNNAMED";

  private static final ClassLoader PRESENT = RuntimeRequirementsTest.class.getClassLoader();

  /** What a class loader answers in a JVM without the module. */
  private static final ClassLoader ABSENT = new ClassLoader(null) {
    @Override
    protected Class<?> loadClass(final String name, final boolean resolve) throws ClassNotFoundException {
      throw new ClassNotFoundException(name);
    }
  };

  @Test
  void aCompleteJvmIsAccepted() {
    assertNull(RuntimeRequirements.missing(PRESENT, () -> {
    }, "ALL-UNNAMED"));
    assertDoesNotThrow(RuntimeRequirements::check);
  }

  @Test
  void anAbsentModuleIsNamedAlone() {
    final String message = RuntimeRequirements.missing(ABSENT, () -> {
    }, "ALL-UNNAMED");
    assertHelps(message, VECTOR);
    assertFalse(message.contains("--enable-native-access"), message);
  }

  @Test
  void deniedNativeAccessIsNamedAlone() {
    final String message = RuntimeRequirements.missing(PRESENT, RuntimeRequirementsTest::deny, "ALL-UNNAMED");
    assertHelps(message, NATIVE);
    assertFalse(message.contains("--add-modules"), message);
  }

  @Test
  void deniedNativeAccessNamesTheModuleOfTheLibrary() {
    final String message = RuntimeRequirements.missing(PRESENT, RuntimeRequirementsTest::deny, "sirix.core");
    assertHelps(message, "--enable-native-access=sirix.core");
  }

  private static void deny() {
    throw new IllegalCallerException("denied");
  }

  private static void assertHelps(final String message, final String option) {
    assertNotNull(message);
    assertTrue(message.contains("java " + option + " "), message);
    assertTrue(message.contains("<argument>" + option + "</argument>"), message);
    assertTrue(message.contains("applicationDefaultJvmArgs"), message);
    assertTrue(message.contains("\"" + option + "\""), message);
  }
}
