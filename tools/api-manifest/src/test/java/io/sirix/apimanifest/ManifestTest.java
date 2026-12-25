package io.sirix.apimanifest;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.sirix.spec.Verifies;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** What the generated part holds beside the signatures, and what a failing comparison names. */
@Verifies("JAPI-115")
final class ManifestTest {

  @TempDir
  Path directory;

  private static String between(final String manifest, final String heading, final String next) {
    final int begin = manifest.indexOf(heading);
    assertTrue(begin >= 0, manifest);
    final int end = manifest.indexOf("\n" + next, begin + heading.length());
    return manifest.substring(begin + heading.length(), end < 0
        ? manifest.length()
        : end).strip();
  }

  // --- tiers ---------------------------------------------------------------------------------

  @Test
  @Verifies("JAPI-109")
  @DisplayName("JAPI-109: a member without a line is undecided, an internal type passes its tier on")
  void tiersOfUnclassifiedDeclarations() throws IOException {
    final ApiClasses classes = Fixture.classes(directory, """
        package p;
        public interface T {
          void known(); void unknown();
          enum Kind { A }
        }""", "package p; public interface I { void x(); enum Nested { B } }");
    final String manifest = Fixture.manifest(classes,
        Fixture.tiers("type p.T stable", "why the core", "expert known() -- a note", "type p.I internal"));

    assertEquals(
        List.of("[stable] public interface T", "[expert] void known(); // a note", "[undecided] void unknown();"),
        Fixture.section(manifest, "p.T"));
    assertEquals(List.of("[undecided] public enum Kind", "[undecided] enum A",
        "[undecided] public static Kind valueOf(String);", "[undecided] public static Kind[] values();"),
        Fixture.section(manifest, "p.T.Kind"));
    assertEquals(List.of("[internal] public interface I", "[internal] void x();"), Fixture.section(manifest, "p.I"));
    assertEquals("[internal] enum B", Fixture.section(manifest, "p.I.Nested").get(1));
    assertEquals(String.join("\n", "- `p.T#unknown()`", "- `p.T.Kind`", "- `p.T.Kind#A`",
        "- `p.T.Kind#valueOf(String)`", "- `p.T.Kind#values()`"),
        between(manifest, "## Undecided declarations (JAPI-109)", "## "));
    assertTrue(manifest.contains("| `p.T` | stable | [T.java](../src/p/T.java) | the core |\n"), manifest);
    assertTrue(manifest.contains("| `p.I` | internal | [I.java](../src/p/I.java) |  |\n"), manifest);
  }

  @Test
  @DisplayName("JAPI-115: values() and valueOf(String) of an enum have its tier, other members do not")
  void enumMethodsFollowTheEnum() throws IOException {
    final String manifest = Fixture.manifest(
        Fixture.classes(directory, "package p; public enum T { A; public static T valueOf(int x) { return A; } }",
            "package p; public class U { public static void values() {} public U() {} }"),
        Fixture.tiers("type p.T stable", "stable A", "type p.U stable", "stable U()"));
    assertEquals(
        List.of("[stable] public enum T", "[stable] enum A", "[stable] public static T valueOf(String);",
            "[undecided] public static T valueOf(int);", "[stable] public static T[] values();"),
        Fixture.section(manifest, "p.T"));
    assertEquals("[undecided] public static void values();", Fixture.section(manifest, "p.U").getLast());
  }

  @Test
  @Verifies("JAPI-109")
  @DisplayName("JAPI-109: nothing undecided is said to be none")
  void nothingUndecided() throws IOException {
    final String manifest = Fixture.manifest(Fixture.classes(directory, "package p; public interface T {}"),
        Fixture.tiers("type p.T stable"));
    assertEquals("None.", between(manifest, "## Undecided declarations (JAPI-109)", "## "));
  }

  // --- inherited members ---------------------------------------------------------------------

  private static final String[] HIERARCHY = {"""
      package p;
      public class T extends Hidden implements Listed, Internal {
        public T() {}
        public void overridden() {}
        public Integer covariant() { return 1; }
        public void listed() {}
      }""", """
      package p;
      class Hidden extends Base {
        public Hidden() {}
        public int field;
        public void inherited() {}
        public void overridden() {}
        public Number covariant() { return 1; }
        void packagePrivate() {}
        public static void utility() {}
      }""", "package p; public class Base extends java.util.ArrayList<String> { public void deep() {} }",
      "package p; public interface Listed { void listed(); default void listedOnly() {} }",
      "package p; public interface Internal { default void weak() {} static void notInherited() {} }"};

  @Test
  @DisplayName("JAPI-115: a member of a supertype in no tier or an internal one is listed with its declaring type")
  void inheritedMembers() throws IOException {
    final String manifest = Fixture.manifest(Fixture.classes(directory, HIERARCHY),
        Fixture.tiers("type p.T stable", "stable inherited()", "type p.Listed stable", "type p.Internal internal"));
    assertEquals(
        List.of("[stable] public class T extends Hidden implements Listed, Internal", "[undecided] public T();",
            "[undecided] public int field; // from p.Hidden", "[undecided] public Integer covariant();",
            "[undecided] public void deep(); // from p.Base", "[stable] public void inherited(); // from p.Hidden",
            "[undecided] public void listed();", "[undecided] public void overridden();",
            "[undecided] public static void utility(); // from p.Hidden",
            "[undecided] default void weak(); // from p.Internal"),
        Fixture.section(manifest, "p.T").stream().filter(line -> !line.startsWith("import")).toList());
  }

  @Test
  @DisplayName("JAPI-115: a generic method that the type overrides is not listed a second time")
  void overriddenGenericMethod() throws IOException {
    final String manifest = Fixture.manifest(
        Fixture.classes(directory, "package p; public class T extends Base<String> { public void set(String x) {} }",
            "package p; class Base<X> { public void set(X x) {} public void other(X x) {} }"),
        Fixture.tiers("type p.T stable"));
    assertEquals(
        List.of("[stable] public class T extends Base<String>", "[undecided] public T();",
            "[undecided] public void other(X); // from p.Base", "[undecided] public void set(String);"),
        Fixture.section(manifest, "p.T").stream().filter(line -> !line.startsWith("import")).toList());
  }

  @Test
  @DisplayName("JAPI-115: an internal type does not repeat what it inherits")
  void internalTypesListTheirOwnMembers() throws IOException {
    final String manifest = Fixture.manifest(Fixture.classes(directory, HIERARCHY), Fixture.tiers("type p.T internal"));
    assertFalse(manifest.contains("// from"), manifest);
  }

  // --- exposed and unlisted types ------------------------------------------------------------

  @Test
  @DisplayName("JAPI-115: every type a signature outside the internal tier exposes is listed")
  void exposedTypes() throws IOException {
    final ApiClasses classes = Fixture.classes(directory, """
        package p;
        import java.util.*;
        public class T extends Super implements Comparable<Argument> {
          public Returned field;
          public <X extends Bound> Map<Key, List<? extends Value[]>> m(Parameter p) throws Thrown { return null; }
          public void weak(ByInternal x) {}
          public Decided decided() { return null; }
          public Weaker weaker() { return null; }
          public javax.tools.Tool library() { return null; }
          @Marker public int compareTo(Argument x) { return 0; }
          void hidden(Unseen x) {}
        }""", "package p; public class Super {}", "package p; public class Argument {}",
        "package p; public class Returned {}", "package p; public interface Bound {}", "package p; public class Key {}",
        "package p; public class Value {}", "package p; public class Parameter {}",
        "package p; public class Thrown extends Exception {}", "package p; public class ByInternal {}",
        "package p; public class Decided {}", "package p; public class Weaker {}", "package p; public class Unseen {}",
        "package p; public @interface Marker {}");
    final String manifest =
        Fixture.manifest(classes, Fixture.tiers("type p.T stable", "stable field", "expert m(Parameter)",
            "internal weak(ByInternal)", "type p.Decided stable", "type p.Weaker expert", "type p.Super internal"));

    assertEquals(
        String.join("\n", "| Type | Its tier | Strongest exposing tier | Exposed by |", "|---|---|---|---|",
            "| `p.Argument` | none | stable | `p.T`, `p.T#compareTo(Argument)` |",
            "| `p.Bound` | none | expert | `p.T#m(Parameter)` |", "| `p.Key` | none | expert | `p.T#m(Parameter)` |",
            "| `p.Parameter` | none | expert | `p.T#m(Parameter)` |", "| `p.Returned` | none | stable | `p.T#field` |",
            "| `p.Super` | internal | stable | `p.T` |", "| `p.Thrown` | none | expert | `p.T#m(Parameter)` |",
            "| `p.Value` | none | expert | `p.T#m(Parameter)` |"),
        between(manifest, "a signature that exposes them", "### "));
    assertEquals("- `javax.tools.Tool`", between(manifest, "### Library types", "### "));
    assertEquals(String.join("\n", "- `java.lang.Comparable`", "- `java.util.List`", "- `java.util.Map`"),
        between(manifest, "### JDK types", "## "));
  }

  @Test
  @DisplayName("JAPI-115: a stable signature that exposes an expert type shows both tiers")
  void weakerExposedType() throws IOException {
    final String manifest = Fixture.manifest(
        Fixture.classes(directory, "package p; public interface T { E a(); E b(); }",
            "package p; public interface E { E c(); }"),
        Fixture.tiers("type p.T stable", "expert a()", "stable b()", "type p.E expert", "expert c()"));
    assertTrue(manifest.contains("| `p.E` | expert | stable | `p.E#c()`, `p.T#a()`, `p.T#b()` |\n"), manifest);
  }

  @Test
  @DisplayName("JAPI-115: the strongest exposing tier is stable, then undecided, then expert")
  void strongestExposure() throws IOException {
    final String manifest = Fixture.manifest(
        Fixture.classes(directory,
            "package p; public interface T { A a(); A b(); B c(); B d(); C e(); C f(); D g(); D h(); }",
            "package p; public class A {}", "package p; public class B {}", "package p; public class C {}",
            "package p; public class D {}"),
        Fixture.tiers("type p.T stable", "expert a()", "undecided b()", "undecided c()", "expert d()", "undecided e()",
            "stable f()", "expert g()", "expert h()"));
    assertTrue(manifest.contains("| `p.A` | none | undecided |"), manifest);
    assertTrue(manifest.contains("| `p.B` | none | undecided |"), manifest);
    assertTrue(manifest.contains("| `p.C` | none | stable |"), manifest);
    assertTrue(manifest.contains("| `p.D` | none | expert |"), manifest);
  }

  @Test
  @DisplayName("JAPI-115: public types in no tier are listed for the packages users import from, and only for them")
  void unlistedTypes() throws IOException {
    final ApiClasses classes = Fixture.classes(directory, "package p; public interface T {}",
        "package p; public interface New { interface Nested {} }",
        "package p; class Hidden { public static class In {} }", "package q; public interface Tutorial {}",
        "package r; public interface I {}", "package r; public interface Other {}",
        "package s; public interface Elsewhere {}");
    final String manifest = Fixture.manifest(classes,
        Fixture.tiers("package q", "why the tutorial", "type p.T expert", "type r.I internal"));
    assertEquals(
        String.join("\n", "### Package p", "", "Import package: holds a listed type.", "", "- `p.New`",
            "- `p.New.Nested`", "", "### Package q", "", "Import package: the tutorial.", "", "- `q.Tutorial`"),
        between(manifest, "## Public types in no tier (JAPI-115)", "## "));
  }

  // --- order ---------------------------------------------------------------------------------

  @Test
  @DisplayName("JAPI-115: the order depends on names only, not on the order of declarations or files")
  void orderIsIndependentOfDeclarationOrder() throws IOException {
    final Tiers tiers = Fixture.tiers("type p.T stable", "type p.U stable");
    final String one = Fixture.manifest(Fixture.classes(directory,
        "package p; public interface T { void b(); void a(int x); void a(); int Z = 1; int A = 2; }",
        "package p; public enum U { Y, X }"), tiers);
    final String other = Fixture.manifest(Fixture.classes(directory, "package p; public enum U { X, Y }",
        "package p; public interface T { int A = 2; void a(); int Z = 1; void a(int x); void b(); }"), tiers);
    assertEquals(one, other);
  }

  // --- merging and comparing -----------------------------------------------------------------

  @Test
  @DisplayName("JAPI-115: the generated part replaces the old one and leaves the text around it alone")
  void merge() {
    final String first = Manifest.merge(Fixture.emptyManifest(), "one\n");
    assertTrue(first.startsWith("# Title\n\n<!-- BEGIN GENERATED"), first);
    assertTrue(first.endsWith("one\n<!-- END GENERATED -->\n\n## After\n"), first);
    assertEquals(Manifest.merge(Fixture.emptyManifest(), "two\n"), Manifest.merge(first, "two\n"));
  }

  @Test
  @DisplayName("JAPI-115: a manifest without its markers is refused")
  void missingMarkers() {
    assertThrows(IllegalArgumentException.class, () -> Manifest.merge("# Title\n", "x\n"));
    assertThrows(IllegalArgumentException.class,
        () -> Manifest.merge("<!-- END GENERATED -->\n<!-- BEGIN GENERATED: " + Manifest.UPDATE + " -->\n", "x\n"));
  }

  private List<String> differences(final Tiers tiers, final List<String> before, final List<String> after)
      throws IOException {
    final String committed = Manifest.merge(Fixture.emptyManifest(),
        Fixture.manifest(Fixture.classes(directory, before.toArray(String[]::new)), tiers));
    return Manifest.differences(committed,
        Fixture.manifest(Fixture.classes(directory, after.toArray(String[]::new)), tiers));
  }

  @Test
  @DisplayName("JAPI-115: equal classes give no difference")
  void upToDate() throws IOException {
    final List<String> sources = List.of("package p; public interface T { void a(); }");
    assertEquals(List.of(), differences(Fixture.tiers("type p.T stable"), sources, sources));
  }

  @Test
  @DisplayName("JAPI-115: a failure names each member that was added, removed or changed")
  void differencesNameTheMember() throws IOException {
    final List<String> differences = differences(Fixture.tiers("type p.T internal"), List.of(
        "package p; public interface T { void gone(); int changed(int x); void same(); void over(int x); int C = 1; }"),
        List.of("""
            package p;
            public interface T {
              void added(); long changed(int x); void same(); void over(long x); void over(int x);
              @Deprecated(since = "2") int C = 2;
            }"""));
    assertEquals(
        List.of("p.T: changed: [internal] int changed(int);  ->  [internal] long changed(int);",
            "p.T: changed: [internal] static final int C = 1;  ->  "
                + "[internal] @Deprecated(since = \"2\") static final int C = 2;",
            "p.T: in the code and not in the manifest: [internal] void added();",
            "p.T: in the code and not in the manifest: [internal] void over(long);",
            "p.T: in the manifest and not in the code: [internal] void gone();"),
        differences.stream().sorted().toList());
  }

  @Test
  @DisplayName("JAPI-115: a changed overload is shown as one removed and one added member")
  void changedOverload() throws IOException {
    assertEquals(
        List.of("p.T: in the code and not in the manifest: [internal] void a(byte);",
            "p.T: in the manifest and not in the code: [internal] void a(int);",
            "p.T: in the manifest and not in the code: [internal] void a(long);"),
        differences(Fixture.tiers("type p.T internal"),
            List.of("package p; public interface T { void a(int x); void a(long x); }"),
            List.of("package p; public interface T { void a(byte x); }")).stream().sorted().toList());
  }

  @Test
  @DisplayName("JAPI-115: a type that moves to another package names the member that mentions it")
  void movedType() throws IOException {
    assertEquals(List.of("p.T: changed: [internal] q.X a();  ->  [internal] r.X a();"),
        differences(Fixture.tiers("type p.T internal"),
            List.of("package p; import q.X; public interface T { X a(); }", "package q; public interface X {}"),
            List.of("package p; import r.X; public interface T { X a(); }", "package r; public interface X {}")));
  }

  @Test
  @DisplayName("JAPI-115: an import of one type does not change the names in another")
  void importsBelongToOneType() throws IOException {
    final String other = "package p; public interface U { X a(); interface X {} }";
    assertEquals(List.of("p.T: changed: [internal] q.X a();  ->  [internal] r.X a();"), differences(
        Fixture.tiers("type p.T internal", "type p.U internal"),
        List.of("package p; import q.X; public interface T { X a(); }", "package q; public interface X {}", other),
        List.of("package p; import r.X; public interface T { X a(); }", "package r; public interface X {}", other)));
  }

  @Test
  @DisplayName("JAPI-115: a renamed type in no tier is one that went and one that came")
  void renamedUnlistedType() throws IOException {
    assertEquals(
        List.of("Package p: in the manifest and not in the code: - `p.Old`",
            "Package p: in the code and not in the manifest: - `p.New`"),
        differences(Fixture.tiers("type p.T expert"),
            List.of("package p; public interface T {}", "package p; public interface Old {}"),
            List.of("package p; public interface T {}", "package p; public interface New {}")));
  }

  @Test
  @DisplayName("JAPI-115: a listed enum constant, a header and an unlisted public type are named, too")
  void otherDifferences() throws IOException {
    final List<String> differences =
        differences(Fixture.tiers("type p.T expert"), List.of("package p; public enum T { A, B }"),
            List.of("package p; public enum T implements Runnable { A; public void run() {} }",
                "package p; public interface New {}"));
    assertTrue(differences.contains("p.T: in the manifest and not in the code: [undecided] enum B"),
        differences.toString());
    assertTrue(differences.contains("p.T: in the code and not in the manifest: [undecided] public void run();"),
        differences.toString());
    assertTrue(
        differences.contains("p.T: changed: [expert] public enum T  ->  [expert] public enum T implements Runnable"),
        differences.toString());
    assertTrue(differences.contains("Package p: not in the manifest"), differences.toString());
    assertTrue(differences.contains("Package p: in the code and not in the manifest: - `p.New`"),
        differences.toString());
  }

  @Test
  @DisplayName("JAPI-115: a section for a type that is gone and a changed order are reported")
  void removedSectionAndOrder() {
    final String committed = Manifest.merge(Fixture.emptyManifest(), "### p.A\n\na\nb\n\n### p.Gone\n\nc\n");
    assertEquals(
        List.of("p.Gone: in the manifest and no longer in the code", "p.Gone: in the manifest and not in the code: c"),
        Manifest.differences(committed, "### p.A\n\na\nb\n"));
    assertEquals(List.of("The order or the layout of the generated part differs"),
        Manifest.differences(committed, "### p.A\n\nb\na\n\n### p.Gone\n\nc\n"));
  }

  // --- commands ------------------------------------------------------------------------------

  @Test
  @DisplayName("JAPI-115: update writes the generated part and never the tier file")
  void updateCommand() throws IOException {
    final Path classes = Fixture.compile(directory, "package p; public interface T { void a(); }");
    Files.createDirectories(directory.resolve("spec"));
    final Path manifest = directory.resolve(Main.MANIFEST);
    final Path tiers = directory.resolve(Main.TIERS);
    Files.writeString(manifest, Fixture.emptyManifest());
    Files.writeString(tiers, "type p.T stable\n");

    Main.main(new String[] {"update", directory.toString(), "src=" + classes});

    assertEquals("type p.T stable\n", Files.readString(tiers));
    assertEquals(List.of("[stable] public interface T", "[undecided] void a();"),
        Fixture.section(Files.readString(manifest), "p.T"));
    assertTrue(Files.readString(manifest).endsWith("## After\n"));
    assertThrows(IllegalArgumentException.class, () -> Main.main(new String[] {"other", directory.toString()}));
  }

  @Test
  @DisplayName("JAPI-115: a root without classes is refused rather than read as an empty API")
  void noClasses() {
    assertThrows(IOException.class, () -> Fixture.read(directory));
  }
}
