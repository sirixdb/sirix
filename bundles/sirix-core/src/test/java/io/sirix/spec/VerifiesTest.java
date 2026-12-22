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
final class VerifiesTest {

  @Verifies("CONV-401")
  private static final class Single {
  }

  @Verifies("CONV-401")
  @Verifies(value = "CONV-402", kind = "property")
  private static final class Repeated {
    @Verifies("CONV-403")
    void method() {
      // Only its annotation is read.
    }
  }

  @Test
  void everyRequirementIsReadableAtRunTime() throws NoSuchMethodException {
    final Method method = Repeated.class.getDeclaredMethod("method");
    assertEquals(List.of("CONV-401"), requirements(Single.class.getAnnotationsByType(Verifies.class)));
    assertEquals(List.of("CONV-401", "CONV-402"), requirements(Repeated.class.getAnnotationsByType(Verifies.class)));
    assertEquals(List.of("CONV-403"), requirements(method.getAnnotationsByType(Verifies.class)));
  }

  @Test
  void theEvidenceKindIsTestUnlessNamed() {
    final List<String> kinds =
        Stream.of(Repeated.class.getAnnotationsByType(Verifies.class)).map(Verifies::kind).toList();
    assertEquals(List.of("test", "property"), kinds);
  }

  @Test
  void itAppliesToTypesAndMethodsOnly() {
    assertEquals(Set.of(ElementType.TYPE, ElementType.METHOD),
        Set.of(Verifies.class.getAnnotation(Target.class).value()));
  }

  private static List<String> requirements(final Verifies[] annotations) {
    return Stream.of(annotations).map(Verifies::value).toList();
  }
}
