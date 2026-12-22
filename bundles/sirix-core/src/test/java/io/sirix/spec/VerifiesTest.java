package io.sirix.spec;

import org.junit.jupiter.api.Test;

import java.lang.annotation.ElementType;
import java.lang.annotation.Target;
import java.lang.reflect.Method;
import java.util.List;
import java.util.Set;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;

/** The annotation contract of CONV-401: retained, repeatable, and for types and methods only. */
@Verifies("CONV-401")
@Verifies(value = "CONV-401", kind = "contract")
final class VerifiesTest {

  @Test
  void everyRequirementIsReadableAtRunTime() throws NoSuchMethodException {
    assertEquals(List.of("CONV-401", "CONV-401"),
        requirements(VerifiesTest.class.getAnnotationsByType(Verifies.class)));
    assertEquals(List.of("CONV-401"), requirements(method().getAnnotationsByType(Verifies.class)));
  }

  @Test
  @Verifies("CONV-401")
  void theEvidenceKindIsTestUnlessNamed() throws NoSuchMethodException {
    final List<String> kinds = Stream.of(VerifiesTest.class.getAnnotationsByType(Verifies.class))
        .map(Verifies::kind).toList();
    assertEquals(List.of("test", "contract"), kinds);
    assertEquals("test", method().getAnnotation(Verifies.class).kind());
    assertEquals("test", Verifies.class.getDeclaredMethod("kind").getDefaultValue());
  }

  @Test
  void itAppliesToTypesAndMethodsOnly() {
    assertEquals(Set.of(ElementType.TYPE, ElementType.METHOD),
        Set.of(Verifies.class.getAnnotation(Target.class).value()));
  }

  private static Method method() throws NoSuchMethodException {
    return VerifiesTest.class.getDeclaredMethod("theEvidenceKindIsTestUnlessNamed");
  }

  private static List<String> requirements(final Verifies[] annotations) {
    return Stream.of(annotations).map(Verifies::value).toList();
  }
}
