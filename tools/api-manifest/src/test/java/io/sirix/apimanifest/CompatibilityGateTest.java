package io.sirix.apimanifest;

import static org.junit.jupiter.api.Assertions.assertEquals;

import io.sirix.spec.Verifies;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.List;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

/** Fixture releases: each is frozen from compiled sources and compared with a changed build. */
@Verifies("JAPI-110")
@Verifies("JAPI-116")
final class CompatibilityGateTest {

  /** One stable, one expert and one internal member. */
  private static final String[] TIERS =
      {"type p.T stable", "stable T()", "stable kept(int)", "expert expert()", "internal internal()"};
  private static final String BASE = """
      package p;
      public class T {
        public T() {}
        public CharSequence kept(int x) { return null; }
        public int expert() { return 1; }
        public int internal() { return 1; }
      }""";

  @TempDir
  Path directory;

  private Path baselines() {
    return directory.resolve("api-baseline");
  }

  private void freeze(final String version, final String[] tiers, final String... sources) throws IOException {
    final ApiClasses classes = Fixture.classes(directory, sources);
    final Tiers parsed = Fixture.tiers(tiers);
    ApiBaseline.freeze(baselines(), version, classes, parsed,
        Manifest.merge(Fixture.emptyManifest(), Fixture.manifest(classes, parsed)));
  }

  private List<String> check(final String[] tiers, final String... sources) throws IOException {
    return CompatibilityGate.check(baselines(), Fixture.classes(directory, sources), Fixture.tiers(tiers), List.of())
                            .stream()
                            .sorted()
                            .toList();
  }

  private static String[] plus(final String[] tiers, final String... more) {
    final String[] all = Arrays.copyOf(tiers, tiers.length + more.length);
    System.arraycopy(more, 0, all, tiers.length, more.length);
    return all;
  }

  private void approve(final String... lines) throws IOException {
    Files.writeString(baselines().resolve("1.0.0").resolve(ApiBaseline.APPROVED), String.join("\n", lines) + '\n');
  }

  // --- the switch ----------------------------------------------------------------------------

  @Test
  @DisplayName("JAPI-116: without a baseline nothing is compared, not even with undecided declarations")
  void offWithoutABaseline() throws IOException {
    assertEquals(List.of(), check(new String[] {"type p.T stable"}, BASE));
    Files.createDirectories(baselines());
    Files.writeString(baselines().resolve("README.md"), "no release yet");
    assertEquals(List.of(), check(new String[] {"type p.T stable"}, BASE));
  }

  @Test
  @DisplayName("JAPI-116: the same API passes, and what is undecided after the freeze does not")
  void unchangedApi() throws IOException {
    freeze("1.0.0", TIERS, BASE);
    assertEquals(List.of(), check(TIERS, BASE));
    assertEquals(List.of("1.0.0: p.T#more(): undecided after the freeze"),
        check(TIERS, BASE.replace("public T()", "public void more() {} public T()")));
  }

  @Test
  @DisplayName("JAPI-116: a package that holds no listed type is no obstacle to a comparison")
  void packageWithoutListedType() throws IOException {
    final String[] tiers = plus(TIERS, "package q", "why the tutorial");
    final String other = "package q; public interface Tutorial {}";
    freeze("1.0.0", tiers, BASE, other);
    assertEquals(List.of(), check(tiers, BASE, other));
    assertEquals(List.of(), check(TIERS, BASE));
  }

  // --- stable members ------------------------------------------------------------------------

  @Test
  @DisplayName("JAPI-110: a removed stable member fails and is named")
  void removedStableMember() throws IOException {
    freeze("1.0.0", TIERS, BASE);
    assertEquals(List.of("1.0.0: p.T#kept(int): METHOD_REMOVED"),
        check(new String[] {"type p.T stable", "stable T()", "expert expert()", "internal internal()"},
            BASE.replace("public CharSequence kept(int x) { return null; }", "")));
  }

  @ParameterizedTest
  @CsvSource(delimiter = '|', textBlock = """
      public String kept(int x) { return null; }                             | METHOD_RETURN_TYPE_CHANGED
      protected CharSequence kept(int x) { return null; }                    | METHOD_LESS_ACCESSIBLE
      public static CharSequence kept(int x) { return null; }                | METHOD_NOW_STATIC
      public final CharSequence kept(int x) { return null; }                 | METHOD_NOW_FINAL
      public CharSequence kept(int x) throws Exception { return null; }      | METHOD_NOW_THROWS_CHECKED_EXCEPTION
      """)
  @DisplayName("JAPI-110: a changed stable member fails and is named with the kind of change")
  void changedStableMember(final String now, final String change) throws IOException {
    freeze("1.0.0", TIERS, BASE);
    assertEquals(List.of("1.0.0: p.T#kept(int): " + change),
        check(TIERS, BASE.replace("public CharSequence kept(int x) { return null; }", now)));
  }

  @Test
  @DisplayName("JAPI-110: a changed parameter is a removed member")
  void changedParameter() throws IOException {
    freeze("1.0.0", TIERS, BASE);
    assertEquals(List.of("1.0.0: p.T#kept(int): METHOD_REMOVED"), check(
        new String[] {"type p.T stable", "stable T()", "stable kept(long)", "expert expert()", "internal internal()"},
        BASE.replace("kept(int x)", "kept(long x)")));
  }

  @Test
  @DisplayName("JAPI-110: changed type arguments of a parameter and of a result fail")
  void changedGenerics() throws IOException {
    final String[] tiers = {"type p.T stable", "stable a(List)", "stable b()"};
    final String base = """
        package p;
        import java.util.List;
        public interface T { void a(List<String> x); List<String> b(); }""";
    freeze("1.0.0", tiers, base);
    assertEquals(List.of("1.0.0: p.T#a(List): GENERICS_CHANGED", "1.0.0: p.T#b(): GENERICS_CHANGED"),
        check(tiers, base.replace("<String>", "<Integer>")));
  }

  @Test
  @DisplayName("JAPI-110: changed type arguments of a field, a constructor and a supertype, and changed bounds fail")
  void changedGenericsElsewhere() throws IOException {
    final String[] own = {"type p.T stable", "stable T(List)", "stable f", "stable m(Object)"};
    final String base = """
        package p;
        import java.util.List;
        public abstract class T<X> implements Comparable<List<String>> {
          public T(List<String> x) {}
          public List<String> f;
          public <Y> void m(Y y) {}
        }""";
    freeze("1.0.0", own, base);
    assertEquals(List.of("1.0.0: p.T#T(List): GENERICS_CHANGED", "1.0.0: p.T#f: GENERICS_CHANGED",
        "1.0.0: p.T: GENERICS_CHANGED"), check(own, base.replace("<String>", "<Integer>")));
    assertEquals(List.of("1.0.0: p.T: GENERICS_CHANGED"), check(own, base.replace("T<X>", "T<X extends Runnable>")));
    assertEquals(List.of("1.0.0: p.T#m(Object): GENERICS_CHANGED"),
        check(own, base.replace("public <Y> void m(Y y)", "public void m(Object y)")));
  }

  @Test
  @DisplayName("JAPI-110: a supertype that loses its type arguments fails, a new supertype does not")
  void supertypeBecomesRaw() throws IOException {
    final String[] tiers = {"type p.T stable"};
    final String base = "package p; public interface T extends Comparable<String> {}";
    freeze("1.0.0", tiers, base);
    assertEquals(List.of("1.0.0: p.T: GENERICS_CHANGED"), check(tiers, base.replace("<String>", "")));
    assertEquals(List.of(), check(tiers, base.replace("<String>", "<String>, java.io.Serializable")));
  }

  @Test
  @DisplayName("JAPI-110: a parameter type replaced by one of the same simple name is a removed member")
  void parameterTypeFromAnotherPackage() throws IOException {
    final String[] tiers = {"type p.T stable", "stable T(X)", "stable a(X)", "type q.X internal", "type r.X internal"};
    final String base = "package p; import q.X; public class T { public T(X x) {} public void a(X x) {} }";
    final String[] others = {"package q; public class X {}", "package r; public class X {}"};
    freeze("1.0.0", tiers, base, others[0], others[1]);
    assertEquals(List.of("1.0.0: p.T#T(X): CONSTRUCTOR_REMOVED", "1.0.0: p.T#a(X): METHOD_REMOVED"),
        check(tiers, base.replace("import q.X", "import r.X"), others[0], others[1]));
  }

  @Test
  @DisplayName("JAPI-110: a changed bound of a type parameter and a changed type argument of it fail")
  void changedBounds() throws IOException {
    final String[] tiers = {"type p.T stable", "stable a(Object)", "stable b(Object)"};
    final String base = "package p; public interface T<X extends Comparable<String>> {"
        + " <Y extends Object & Comparable<String>> void a(Y y); <Z extends Object & Runnable> void b(Z z); }";
    freeze("1.0.0", tiers, base);
    assertEquals(List.of("1.0.0: p.T#a(Object): GENERICS_CHANGED", "1.0.0: p.T: GENERICS_CHANGED"),
        check(tiers, base.replace("<String>", "<Integer>")));
  }

  @Test
  @DisplayName("JAPI-110: a protected stable member is protected like a public one")
  void protectedMember() throws IOException {
    final String[] tiers = {"type p.T stable", "stable T()", "stable a()"};
    final String base = "package p; public class T { public T() {} protected int a() { return 1; } }";
    freeze("1.0.0", tiers, base);
    assertEquals(List.of("1.0.0: p.T#a(): METHOD_RETURN_TYPE_CHANGED"), check(tiers, base.replace("int a", "long a")));
    assertEquals(List.of("1.0.0: p.T#a(): METHOD_REMOVED"),
        check(new String[] {"type p.T stable", "stable T()"}, base.replace("protected int", "int")));
  }

  @Test
  @DisplayName("JAPI-110: a superclass that loses its type arguments fails")
  void superclassBecomesRaw() throws IOException {
    final String[] tiers = {"type p.T stable", "stable T()", "type p.S internal"};
    final String base = "package p; public class T extends S<String> { public T() {} }";
    freeze("1.0.0", tiers, base, "package p; public class S<X> {}");
    assertEquals(List.of("1.0.0: p.T: GENERICS_CHANGED"),
        check(tiers, base.replace("<String>", ""), "package p; public class S<X> {}"));
  }

  @Test
  @DisplayName("JAPI-116: a nested type may be stable while its outer type is in no tier")
  void nestedTypeOfUnlistedOuter() throws IOException {
    final String[] tiers = {"type p.Outer.In stable", "stable a()"};
    final String base = "package p; public class Outer { public interface In { void a(); } }";
    freeze("1.0.0", tiers, base);
    assertEquals(List.of(), check(tiers, base));
    assertEquals(List.of("1.0.0: p.Outer.In#a(): METHOD_REMOVED"),
        check(new String[] {"type p.Outer.In stable"}, base.replace("void a();", "")));
  }

  @Test
  @DisplayName("JAPI-110: removed constructors, fields and enum constants fail")
  void removedConstructorFieldAndConstant() throws IOException {
    freeze("1.0.0",
        new String[] {"type p.T stable", "stable T(int)", "stable f", "type p.E stable", "stable A", "stable B"},
        "package p; public class T { public T(int x) {} public int f; }", "package p; public enum E { A, B }");
    assertEquals(
        List.of("1.0.0: p.E#B: FIELD_REMOVED", "1.0.0: p.T#T(int): CONSTRUCTOR_REMOVED", "1.0.0: p.T#f: FIELD_REMOVED"),
        check(new String[] {"type p.T stable", "type p.E stable", "stable A"},
            "package p; public class T { private T(int x) {} private int f; }", "package p; public enum E { A }"));
  }

  @ParameterizedTest
  @CsvSource(delimiter = '|', textBlock = """
      T<A, B> { A a(); }                              | T<A, B> { B a(); }
      T<A, B> { List<List<A>> a(); }                  | T<A, B> { List<List<B>> a(); }
      T<A, B> { List<? extends Number> a(); }         | T<A, B> { List<? super Number> a(); }
      T<A, B> { List<A> a(); }                        | T<A, B> { List a(); }
      T<A, B> { <C extends Runnable & List<A>> void a(); } | T<A, B> { <C extends Runnable & List<B>> void a(); }
      """)
  @DisplayName("JAPI-110: a generic signature that changes in any place fails")
  void changedGenericSignature(final String before, final String now) throws IOException {
    final String[] tiers = {"type p.T stable", "stable a()"};
    freeze("1.0.0", tiers, "package p; import java.util.List; public interface " + before);
    assertEquals(List.of("1.0.0: p.T#a(): GENERICS_CHANGED"),
        check(tiers, "package p; import java.util.List; public interface " + now));
  }

  @ParameterizedTest
  @CsvSource(delimiter = '|', textBlock = """
      T<A, B> {}                                      | T<A> {}
      T<A extends Runnable & List<String>> {}         | T<A extends Runnable & List<Long>> {}
      T<A extends Runnable & Cloneable> {}            | T<A extends Runnable> {}
      T<A> extends List<List<A>> {}                   | T<A> extends List<List<String>> {}
      """)
  @DisplayName("JAPI-110: a changed type parameter or type argument of a type fails")
  void changedTypeParameters(final String before, final String now) throws IOException {
    final String[] tiers = {"type p.T stable"};
    freeze("1.0.0", tiers, "package p; import java.util.List; public interface " + before);
    assertEquals(List.of("1.0.0: p.T: GENERICS_CHANGED"),
        check(tiers, "package p; import java.util.List; public interface " + now));
  }

  // --- stable types --------------------------------------------------------------------------

  @Test
  @DisplayName("JAPI-110: a removed, moved or renamed stable type fails")
  void removedType() throws IOException {
    freeze("1.0.0", TIERS, BASE);
    assertEquals(List.of("1.0.0: p.T: CLASS_REMOVED"), check(
        new String[] {"type q.T stable", "stable T()", "stable kept(int)", "expert expert()", "internal internal()"},
        BASE.replace("package p;", "package q;")));
  }

  @Test
  @DisplayName("JAPI-110: a stable type that loses a supertype, becomes final or loses its access fails")
  void changedTypeDeclaration() throws IOException {
    final String[] tiers = {"type p.T stable", "stable T()", "type p.S stable", "stable S()"};
    final String base = "package p; public class T extends S implements Runnable { public T() {} }";
    final String supertype = "package p; public class S { public S() {} public void run() {} }";
    final String[] all = plus(tiers, "stable run()");
    freeze("1.0.0", all, base, supertype);
    assertEquals(List.of("1.0.0: p.T: INTERFACE_REMOVED"),
        check(all, base.replace("implements Runnable", ""), supertype));
    assertEquals(List.of("1.0.0: p.T: CLASS_NOW_NOT_EXTENDABLE"),
        check(all, base.replace("public class", "public final class"), supertype));
    assertEquals(List.of("1.0.0: p.T: SUPERCLASS_REMOVED"), check(
        new String[] {"type p.T stable", "stable T()", "stable run()", "type p.S stable", "stable S()", "stable run()"},
        "package p; public class T implements Runnable { public T() {} public void run() {} }", supertype));
  }

  // --- inherited members ---------------------------------------------------------------------

  @Test
  @DisplayName("JAPI-110: a stable member inherited from a type in no tier is protected like an own one")
  void inheritedMember() throws IOException {
    final String[] tiers = {"type p.T stable", "stable T()", "stable inherited()"};
    final String type = "package p; public class T extends Base { public T() {} }";
    freeze("1.0.0", plus(tiers, "type p.Base internal"), type,
        "package p; public class Base { public void inherited() {} }");
    assertEquals(List.of("1.0.0: p.T#inherited(): METHOD_REMOVED"),
        check(new String[] {"type p.T stable", "stable T()", "type p.Base internal"}, type,
            "package p; public class Base { }"));
    assertEquals(List.of("1.0.0: p.T#inherited(): METHOD_RETURN_TYPE_CHANGED"),
        check(plus(tiers, "type p.Base internal"), type,
            "package p; public class Base { public int inherited() { return 1; } }"));
  }

  @Test
  @DisplayName("JAPI-110: a member that moves between a stable type and its supertype is no break")
  void movedToSupertype() throws IOException {
    final String[] tiers = {"type p.T stable", "stable T()", "stable moved()", "type p.Base internal"};
    freeze("1.0.0", tiers, "package p; public class T extends Base { public T() {} public void moved() {} }",
        "package p; public class Base {}");
    assertEquals(List.of(), check(tiers, "package p; public class T extends Base { public T() {} }",
        "package p; public class Base { public void moved() {} }"));
  }

  @Test
  @DisplayName("JAPI-110: a member that moves from the supertype into the stable type is no break")
  void movedFromSupertype() throws IOException {
    final String[] tiers = {"type p.T stable", "stable T()", "stable moved()", "type p.Base internal"};
    freeze("1.0.0", tiers, "package p; public class T extends Base { public T() {} }",
        "package p; public class Base { public void moved() {} }");
    assertEquals(List.of(),
        check(tiers, "package p; public class T extends Base { public T() {} public void moved() {} }",
            "package p; public class Base {}"));
  }

  @Test
  @DisplayName("JAPI-110: a member that changes while it moves between a stable type and its supertype fails")
  void movedAndChanged() throws IOException {
    final String[] tiers = {"type p.T stable", "stable T()", "stable moved()", "type p.Base internal"};
    freeze("1.0.0", tiers, "package p; public class T extends Base { public T() {} }",
        "package p; public class Base { public java.util.Date moved() { return null; } }");
    assertEquals(List.of("1.0.0: p.T#moved(): METHOD_REMOVED"),
        check(tiers,
            "package p; public class T extends Base { public T() {} public java.sql.Date moved() { return null; } }",
            "package p; public class Base {}"));
    freeze("1.1.0", tiers, "package p; public class T extends Base { public T() {} public int moved() { return 1; } }",
        "package p; public class Base {}");
    approve("p.T#moved(): METHOD_REMOVED -- for the other half of this test");
    assertEquals(List.of("1.1.0: p.T#moved(): METHOD_REMOVED"),
        check(tiers, "package p; public class T extends Base { public T() {} }",
            "package p; public class Base { public long moved() { return 1; } }").stream()
                                                                                 .filter(
                                                                                     line -> line.startsWith("1.1.0"))
                                                                                 .toList());
  }

  // --- additions -----------------------------------------------------------------------------

  @Test
  @DisplayName("JAPI-110: compatible additions pass")
  void compatibleAdditions() throws IOException {
    freeze("1.0.0", TIERS, BASE);
    assertEquals(List.of(),
        check(plus(TIERS, "stable added()", "stable kept(long)", "type p.New stable"),
            BASE.replace("public T()", "public void added() {} public void kept(long x) {} public T()"),
            "package p; public interface New {}"));
  }

  @Test
  @DisplayName("JAPI-116: a new abstract method of a stable interface fails, a default or internal one does not")
  void addedAbstractMethod() throws IOException {
    final String[] tiers = {"type p.T stable", "stable a()"};
    freeze("1.0.0", tiers, "package p; public interface T { void a(); }");
    final String both = "package p; public interface T { void a(); void b(); }";
    assertEquals(List.of("1.0.0: p.T#b(): METHOD_ADDED_TO_INTERFACE"), check(plus(tiers, "stable b()"), both));
    assertEquals(List.of(), check(plus(tiers, "internal b()"), both));
    assertEquals(List.of(),
        check(plus(tiers, "stable b()"), "package p; public interface T { void a(); default void b() {} }"));
  }

  @Test
  @DisplayName("JAPI-116: an abstract method gained from a supertype in no tier fails, a default one does not")
  void gainedInheritedMethod() throws IOException {
    final String[] tiers = {"type p.T stable", "stable a()", "type p.Base internal"};
    final String type = "package p; public interface T extends Base { void a(); }";
    freeze("1.0.0", tiers, type, "package p; public interface Base {}");
    assertEquals(List.of("1.0.0: p.T#b(): METHOD_ABSTRACT_ADDED_IN_IMPLEMENTED_INTERFACE"),
        check(new String[] {"type p.T stable", "stable a()", "stable b()", "type p.Base internal"}, type,
            "package p; public interface Base { void b(); }"));
    assertEquals(List.of("1.0.0: p.T#b(): METHOD_ABSTRACT_ADDED_IN_IMPLEMENTED_INTERFACE"),
        check(
            new String[] {"type p.T stable", "stable a()", "stable b()", "type p.Base internal",
                "type p.More internal"},
            type.replace("extends Base", "extends Base, More"), "package p; public interface Base {}",
            "package p; public interface More { void b(); }"));
    assertEquals(List.of(), check(new String[] {"type p.T stable", "stable a()", "stable b()", "type p.Base internal"},
        type, "package p; public interface Base { default void b() {} }"));
  }

  // --- tiers ---------------------------------------------------------------------------------

  @Test
  @DisplayName("JAPI-110: expert and internal members and types may change and go")
  void weakerTiersAreFree() throws IOException {
    final String[] tiers = plus(TIERS, "type p.X expert", "expert x()", "type p.I internal", "type p.Gone internal");
    freeze("1.0.0", tiers, BASE, "package p; public interface X { void x(); }",
        "package p; public interface I { void i(); }", "package p; public interface Gone {}");
    assertEquals(List.of(),
        check(
            new String[] {"type p.T stable", "stable T()", "stable kept(int)", "expert expert()", "type p.X expert",
                "expert x(int)", "type p.I internal"},
            BASE.replace("int expert()", "long expert()").replace("public int internal() { return 1; }", ""),
            "package p; public interface X { void x(int y); }", "package p; public interface I {}"));
  }

  @Test
  @DisplayName("JAPI-116: a stable member or type that is moved to a weaker tier fails")
  void demotion() throws IOException {
    freeze("1.0.0", TIERS, BASE);
    assertEquals(List.of("1.0.0: p.T#kept(int): no longer listed as stable"), check(
        new String[] {"type p.T stable", "stable T()", "expert kept(int)", "expert expert()", "internal internal()"},
        BASE));
    assertEquals(
        List.of("1.0.0: p.T#T(): no longer listed as stable", "1.0.0: p.T#kept(int): no longer listed as stable",
            "1.0.0: p.T: no longer listed as stable"),
        check(
            new String[] {"type p.T expert", "expert T()", "expert kept(int)", "expert expert()", "expert internal()"},
            BASE));
    assertEquals(List.of("1.0.0: p.T: no longer listed as stable"),
        check(new String[] {"type p.U stable"}, BASE, "package p; public interface U {}"));
  }

  @Test
  @DisplayName("JAPI-116: a promotion to stable passes")
  void promotion() throws IOException {
    freeze("1.0.0", TIERS, BASE);
    assertEquals(List.of(), check(
        new String[] {"type p.T stable", "stable T()", "stable kept(int)", "stable expert()", "internal internal()"},
        BASE));
  }

  // --- several releases and approvals --------------------------------------------------------

  @Test
  @DisplayName("JAPI-116: the build is compared with every frozen release")
  void everyBaseline() throws IOException {
    final String[] tiers = {"type p.T stable", "stable a()"};
    freeze("1.0.0", tiers, "package p; public interface T { void a(); }");
    freeze("1.1.0", plus(tiers, "stable b()"), "package p; public interface T { void a(); default void b() {} }");
    assertEquals(List.of("1.1.0: p.T#b(): METHOD_REMOVED"),
        check(tiers, "package p; public interface T { void a(); }"));
    assertEquals(List.of("1.0.0: p.T#a(): METHOD_REMOVED", "1.1.0: p.T#a(): METHOD_REMOVED"),
        check(new String[] {"type p.T stable", "stable b()"}, "package p; public interface T { default void b() {} }"));
  }

  @Test
  @DisplayName("JAPI-116: an approved break passes, and only that one")
  void approval() throws IOException {
    final String[] tiers = {"type p.T stable", "stable a()", "stable b()"};
    freeze("1.0.0", tiers, "package p; public interface T { void a(); void b(); }");
    approve("# breaks", "", "p.T#a(): METHOD_REMOVED -- never worked");
    assertEquals(List.of(), check(new String[] {tiers[0], tiers[2]}, "package p; public interface T { void b(); }"));
    assertEquals(List.of("1.0.0: p.T#b(): METHOD_REMOVED"),
        check(new String[] {tiers[0]}, "package p; public interface T {}"));
  }

  @Test
  @DisplayName("JAPI-116: an approval without a break or without a reason fails")
  void uselessApproval() throws IOException {
    freeze("1.0.0", TIERS, BASE);
    approve("p.T#kept(int): METHOD_REMOVED -- gone", "p.T#T(): CONSTRUCTOR_REMOVED",
        "p.T#T(): CONSTRUCTOR_REMOVED -- ");
    assertEquals(List.of("1.0.0: approved.txt: approval without a reason: p.T#T(): CONSTRUCTOR_REMOVED",
        "1.0.0: approved.txt: approval without a reason: p.T#T(): CONSTRUCTOR_REMOVED -- ",
        "1.0.0: approved.txt: approves nothing: p.T#kept(int): METHOD_REMOVED -- gone"), check(TIERS, BASE));
  }
}
