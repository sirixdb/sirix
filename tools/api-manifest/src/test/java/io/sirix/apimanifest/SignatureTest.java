package io.sirix.apimanifest;

import static org.junit.jupiter.api.Assertions.assertEquals;

import io.sirix.spec.Verifies;
import java.io.IOException;
import java.nio.file.Path;
import java.util.List;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** What JAPI-115 requires a signature to state, each part from a compiled declaration. */
@Verifies("JAPI-115")
final class SignatureTest {

  @TempDir
  Path directory;

  /** The section of {@code p.T}, whose body the sources declare. */
  private List<String> section(final String... sources) throws IOException {
    return Fixture.section(Fixture.manifest(Fixture.classes(directory, sources), Fixture.tiers("type p.T stable")),
        "p.T");
  }

  /** The declarations of the section without imports and tier labels. */
  private List<String> signatures(final String... sources) throws IOException {
    return section(sources).stream()
                           .filter(line -> !line.startsWith("import "))
                           .map(line -> line.substring(line.indexOf(']') + 2))
                           .toList();
  }

  private List<String> imports(final String... sources) throws IOException {
    return section(sources).stream().filter(line -> line.startsWith("import ")).toList();
  }

  @Test
  @DisplayName("JAPI-115: public and protected members are listed, package-private and private ones are not")
  void visibility() throws IOException {
    assertEquals(List.of("public class T", "public T();", "protected T(int);", "public int a;", "protected int b;",
        "protected void overridable();", "public void visible();"), signatures("""
            package p;
            public class T {
              private void secret() {}
              void hidden() {}
              public void visible() {}
              protected void overridable() {}
              private int d; int c; protected int b; public int a;
              private T(String x) {}
              T(long x) {}
              protected T(int x) {}
              public T() {}
            }"""));
  }

  @Test
  @DisplayName("JAPI-115: a class states the modifiers a caller can observe and no others")
  void classModifiers() throws IOException {
    assertEquals(List.of("public abstract class T", "public T();", "public static final long F;",
        "public volatile int v;", "public transient int w;", "protected abstract int a();", "public final void f();",
        "public void m();", "public void n();", "public static void s();"), signatures("""
            package p;
            public abstract class T {
              public static final long F = System.nanoTime();
              public volatile int v;
              public transient int w;
              protected abstract int a();
              public final void f() {}
              public synchronized void m() {}
              public native void n();
              public static strictfp void s() {}
            }"""));
    assertEquals(List.of("public final class T", "public T();"), signatures("package p; public final class T {}"));
  }

  @Test
  @DisplayName("JAPI-115: an interface tells abstract, default and static methods apart")
  void interfaceMembers() throws IOException {
    assertEquals(List.of("public interface T extends Runnable, Comparable<T>", "static final int MAX = 7;", "void a();",
        "default void d();", "static void s();"), signatures("""
            package p;
            public interface T extends Runnable, Comparable<T> {
              int MAX = 7;
              void a();
              default void d() {}
              static void s() {}
              private void hidden() {}
            }"""));
  }

  @Test
  @DisplayName("JAPI-115: type parameters keep their bounds and generic types their arguments")
  void generics() throws IOException {
    assertEquals(List.of(
        "public class T<A extends Number & Runnable, B, C extends List<? super A>> extends ArrayList<B>"
            + " implements Comparable<T<A, B, C>>",
        "public T();", "public int compareTo(T<A, B, C>);",
        "public <X extends Runnable, E extends Exception> Map<String, ? extends X[]> m(List<?>, X, B[][]) throws E;"),
        signatures("""
            package p;
            import java.util.*;
            public class T<A extends Number & Runnable, B, C extends List<? super A>> extends ArrayList<B>
                implements Comparable<T<A, B, C>> {
              public int compareTo(T<A, B, C> other) { return 0; }
              public <X extends Runnable, E extends Exception> Map<String, ? extends X[]> m(List<?> l, X x, B[][] b)
                  throws E { return null; }
            }"""));
  }

  @Test
  @DisplayName("JAPI-115: a parameterized outer type keeps its arguments")
  void parameterizedOuterType() throws IOException {
    assertEquals(List.of("public interface T", "Outer<String>.Inner inner();"), signatures("""
        package p;
        public interface T { Outer<String>.Inner inner(); }""", """
        package p;
        public class Outer<X> { public class Inner {} }"""));
  }

  @Test
  @DisplayName("JAPI-115: variable arity and thrown exceptions are part of the signature")
  void varargsAndExceptions() throws IOException {
    assertEquals(List.of("public interface T", "void a(int, String...) throws IOException, IllegalStateException;",
        "void b(int[]);", "void c(int[]...);"), signatures("""
            package p;
            public interface T {
              void a(int x, String... y) throws java.io.IOException, IllegalStateException;
              void b(int[] x);
              void c(int[]... x);
            }"""));
  }

  @Test
  @DisplayName("JAPI-115: a compile-time constant shows its value as source would write it")
  void constants() throws IOException {
    assertEquals(List.of("public interface T", "static final boolean B = true;", "static final char C = '\\'';",
        "static final double D = 1.5;", "static final float F = 2.5f;", "static final long L = 3L;",
        "static final boolean N = false;", "static final String S = \"a\\\"\\\\\\u000a\\u00e4'\";",
        "static final String X = \" ~\\u001f\\u007f\";", "static final byte Y = 4;"), signatures("""
            package p;
            public interface T {
              boolean B = true; boolean N = false;
              char C = '\\'';
              double D = 1.5; float F = 2.5f; long L = 3L; byte Y = 4;
              String X = " ~\\u001f\\u007f";
              String S = "a\\"\\\\\\n\\u00e4'";
            }"""));
  }

  @Test
  @DisplayName("JAPI-115: every annotation the class file keeps is stated, with its values")
  void declarationAnnotations() throws IOException {
    assertEquals(List.of("@FunctionalInterface public interface T",
        "@Deprecated(forRemoval = true, since = \"1\") @Mark(names = {\"a\", \"b\"}, nested = @Inner(value = 3), "
            + "type = String.class, unit = TimeUnit.DAYS) void m(@Inner(value = 9) int, int);"),
        signatures("""
            package p;
            import java.util.concurrent.TimeUnit;
            @FunctionalInterface @SuppressWarnings("x")
            public interface T {
              @Mark(names = {"a", "b"}, type = String.class, unit = TimeUnit.DAYS, nested = @Inner(3))
              @Deprecated(since = "1", forRemoval = true)
              void m(@Inner(9) int x, int y);
            }""", """
            package p;
            public @interface Mark {
              String[] names(); Class<?> type(); java.util.concurrent.TimeUnit unit(); Inner nested();
            }""", """
            package p;
            @java.lang.annotation.Retention(java.lang.annotation.RetentionPolicy.RUNTIME)
            public @interface Inner { int value(); }"""));
  }

  @Test
  @DisplayName("JAPI-115: annotation values of every constant kind are written as source would")
  void annotationConstants() throws IOException {
    assertEquals(
        List.of("@K(b = true, c = 'x', d = 1.5, f = 2.5f, i = 1, l = 2L, s = \"q\", z = {}) public interface T"),
        signatures("package p; @K(b = true, c = 'x', d = 1.5, f = 2.5f, i = 1, l = 2, s = \"q\", z = {})"
            + " public interface T {}", """
                package p;
                public @interface K {
                  boolean b(); char c(); double d(); float f(); int i(); long l(); String s(); int[] z();
                }"""));
  }

  @Test
  @DisplayName("JAPI-115: a type annotation stands where the source has it")
  void typeAnnotations() throws IOException {
    final String nullable = """
        package p;
        import java.lang.annotation.*;
        @Target(ElementType.TYPE_USE) @Retention(RetentionPolicy.RUNTIME)
        public @interface N {}""";
    assertEquals(
        List.of(
            "public class T<@N A extends @N Object, B extends @N Runnable> extends @N Thread implements @N Runnable",
            "public T();", "public @N String f;", "public @N String a(int, @N String);",
            "public String @N [] b(@N String[] @N []);",
            "public List<@N String> c(Map<String, @N ? extends @N Number>);", "public void d() throws @N Exception;"),
        signatures("""
            package p;
            import java.util.*;
            public class T<@N A extends @N Object, B extends @N Runnable> extends @N Thread implements @N Runnable {
              public @N String f;
              public @N String a(int x, @N String y) { return null; }
              public String @N [] b(@N String[] @N [] x) { return null; }
              public List<@N String> c(Map<String, @N ? extends @N Number> x) { return null; }
              public void d() throws @N Exception {}
            }""", nullable));
  }

  @Test
  @DisplayName("JAPI-115: an enum lists its constants and the methods the compiler adds")
  void enums() throws IOException {
    assertEquals(
        List.of("public enum T implements Runnable", "enum A", "enum B", "public void run();",
            "public static T valueOf(String);", "public static T[] values();"),
        signatures("package p; public enum T implements Runnable { B { }, A; public void run() {} }"));
  }

  @Test
  @DisplayName("JAPI-115: the constants of an enum stand before its fields")
  void enumConstantsBeforeFields() throws IOException {
    assertEquals(List.of("public enum T", "enum B", "enum C", "public static final T A;"),
        signatures("package p; public enum T { C, B; public static final T A = B; }").subList(0, 4));
  }

  @Test
  @DisplayName("JAPI-115: annotations kept in the class file only are stated on parameters and types, too")
  void classRetention() throws IOException {
    assertEquals(List.of("public interface T", "@U String a(@P int);"),
        signatures("package p; public interface T { @U String a(@P int x); }", "package p; public @interface P {}", """
            package p;
            @java.lang.annotation.Target(java.lang.annotation.ElementType.TYPE_USE)
            public @interface U {}"""));
  }

  @Test
  @DisplayName("JAPI-115: a record lists its components and the members the compiler adds")
  void records() throws IOException {
    assertEquals(
        List.of("public record T<X>(int a, List<X> b)", "public T(int, List<X>);", "public int a();",
            "public List<X> b();", "public final boolean equals(Object);", "public final int hashCode();",
            "public final String toString();"),
        signatures("package p; public record T<X>(int a, java.util.List<X> b) {}"));
  }

  @Test
  @DisplayName("JAPI-115: an annotation type lists its elements with their defaults")
  void annotationTypes() throws IOException {
    assertEquals(List.of("public @interface T", "String[] names() default {\"a\"};", "int value();"),
        signatures("package p; public @interface T { int value(); String[] names() default {\"a\"}; }"));
  }

  @Test
  @DisplayName("JAPI-115: a sealed type names the types it permits, in the order of their names")
  void sealedTypes() throws IOException {
    assertEquals(List.of("public sealed interface T permits A, B"),
        signatures("package p; public sealed interface T permits B, A {}",
            "package p; public final class A implements T {}", "package p; public non-sealed class B implements T {}"));
  }

  @Test
  @DisplayName("JAPI-115: a nested type is written with its outer type, or alone inside its own scope")
  void nestedNames() throws IOException {
    final Path classes = Fixture.compile(directory, """
        package p;
        public class T {
          public Inner a(Other.Inner x) { return null; }
          public static class Inner { public T b(Inner x) { return null; } }
        }""", "package p; public class Other { public static class Inner {} }");
    final String manifest =
        Fixture.manifest(Fixture.read(classes), Fixture.tiers("type p.T stable", "type p.T.Inner stable"));

    assertEquals(List.of("import p.Other;", "[stable] public class T", "[undecided] public T();",
        "[undecided] public Inner a(Other.Inner);"), Fixture.section(manifest, "p.T"));
    assertEquals(
        List.of("[stable] public static class Inner", "[undecided] public Inner();", "[undecided] public T b(Inner);"),
        Fixture.section(manifest, "p.T.Inner"));
  }

  @Test
  @DisplayName("JAPI-115: every type outside java.lang is imported, also one of a package below the type's own")
  void importsNameThePackage() throws IOException {
    final String[] sources = {
        "package p; public interface T { q.X a(); p.q.Y b(); java.util.List<String> c(); Z d(); }",
        "package q; public interface X {}", "package p.q; public interface Y {}", "package p; public interface Z {}"};
    assertEquals(List.of("import java.util.List;", "import p.Z;", "import p.q.Y;", "import q.X;"), imports(sources));
    assertEquals(List.of("public interface T", "X a();", "Y b();", "List<String> c();", "Z d();"), signatures(sources));
  }

  @Test
  @DisplayName("JAPI-115: two types with one simple name are both written with their packages")
  void ambiguousSimpleNames() throws IOException {
    assertEquals(List.of("[stable] public interface T", "[undecided] q.X a();", "[undecided] r.X b();"),
        section("package p; public interface T { q.X a(); r.X b(); }", "package q; public interface X {}",
            "package r; public interface X {}"));
  }

  @Test
  @DisplayName("JAPI-115: a nested type hides an imported type of the same name")
  void nestedTypeShadowsImport() throws IOException {
    assertEquals(List.of("[stable] public interface T", "[undecided] X a();", "[undecided] q.X b();"), section(
        "package p; public interface T { X a(); q.X b(); interface X {} }", "package q; public interface X {}"));
  }
}
