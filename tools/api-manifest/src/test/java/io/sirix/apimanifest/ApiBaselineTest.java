package io.sirix.apimanifest;

import static java.util.Objects.requireNonNull;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;

import io.sirix.apimanifest.ApiClasses.ApiClass;
import io.sirix.apimanifest.ApiClasses.Root;
import io.sirix.spec.Verifies;
import java.io.IOException;
import java.io.OutputStream;
import java.lang.classfile.Attributes;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.stream.Stream;
import java.util.zip.ZipFile;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** What a freeze writes, and when it refuses to. */
@Verifies("JAPI-116")
final class ApiBaselineTest {

  private static final String TYPE = """
      package p;
      public class T extends Hidden implements Comparable<T> {
        public static final int MAX = 7;
        private int secret;
        public T() { secret = 1; }
        @Deprecated public Mentioned[] a(int x) throws Failure { return null; }
        public int compareTo(T other) { return secret; }
        private void internal(Unused x) {}
        public static class Nested<X extends Runnable> { public Nested() {} }
      }""";
  private static final String[] REST = {"package p; class Hidden { public void inherited() {} }",
      "package p; public class Mentioned extends Above { public void notListed() {} }",
      "package p; public class Above {}", "package p; public class Failure extends Exception {}",
      "package p; public class Unused {}"};
  private static final String[] TIERS = {"# text", "type p.T stable", "why the core", "stable T()", "stable MAX",
      "stable a(int)", "stable compareTo(T)", "expert inherited()", "type p.T.Nested stable", "stable Nested()",
      "type p.Mentioned internal", "type p.Failure expert", "expert Failure()", "type p.Above internal"};

  @TempDir
  Path directory;

  private ApiClasses classes() throws IOException {
    return Fixture.classes(directory, Stream.concat(Stream.of(TYPE), Stream.of(REST)).toArray(String[]::new));
  }

  private Path baselines() {
    return directory.resolve("api-baseline");
  }

  private static String upToDate(final ApiClasses classes, final Tiers tiers) {
    return Manifest.merge(Fixture.emptyManifest(), Fixture.manifest(classes, tiers));
  }

  private String refusal(final String version, final ApiClasses classes, final Tiers tiers, final String manifest) {
    return requireNonNull(assertThrows(IllegalArgumentException.class,
        () -> ApiBaseline.freeze(baselines(), version, classes, tiers, manifest)).getMessage());
  }

  @Test
  @DisplayName("JAPI-116: a frozen release has the inventory of the build it was made from")
  void frozenInventoryEqualsTheOriginal() throws IOException {
    final ApiClasses classes = classes();
    final Tiers tiers = Fixture.tiers(TIERS);
    final Path baseline = ApiBaseline.freeze(baselines(), "1.0.0", classes, tiers, upToDate(classes, tiers));

    assertEquals(baselines().resolve("1.0.0"), baseline);
    assertEquals(String.join("\n", TIERS) + '\n', Files.readString(baseline.resolve(ApiBaseline.TIERS)));
    final ApiClasses frozen = ApiClasses.read(List.of(new Root(baseline.resolve(ApiBaseline.JAR), "src")));
    for (final String type : List.of("p.T", "p.T.Nested", "p.Mentioned", "p.Failure", "p.Above")) {
      assertEquals(Fixture.section(Fixture.manifest(classes, tiers), type),
          Fixture.section(Fixture.manifest(frozen, tiers), type));
    }
    assertEquals(List.of(baseline), ApiBaseline.all(baselines()));
  }

  @Test
  @DisplayName("JAPI-116: the jar holds declarations only, and only of the types a comparison needs")
  void jarHoldsNoCode() throws IOException {
    final ApiClasses classes = classes();
    final Tiers tiers = Fixture.tiers(TIERS);
    final Path baseline = ApiBaseline.freeze(baselines(), "1.0.0", classes, tiers, upToDate(classes, tiers));
    final ApiClasses frozen = ApiClasses.read(List.of(new Root(baseline.resolve(ApiBaseline.JAR), "")));

    assertEquals(List.of("p.Above", "p.Failure", "p.Hidden", "p.Mentioned", "p.T", "p.T.Nested"),
        frozen.all().stream().map(ApiClass::name).toList());
    for (final ApiClass type : frozen.all()) {
      assertFalse(type.model().methods().stream().anyMatch(method -> method.code().isPresent()), type.name());
      assertFalse(type.model().findAttribute(Attributes.sourceFile()).isPresent(), type.name());
    }
    final ApiClass type = requireNonNull(frozen.find("p.T"));
    assertEquals(List.of("MAX"), type.model().fields().stream().map(field -> field.fieldName().stringValue()).toList());
    assertFalse(type.model().methods().stream().anyMatch(method -> method.methodName().equalsString("internal")));
  }

  @Test
  @DisplayName("JAPI-116: a type that is only mentioned is held without its members")
  void mentionedTypesAreEmpty() throws IOException {
    final Path jar = directory.resolve("one.jar");
    try (OutputStream target = Files.newOutputStream(jar)) {
      ApiJar.write(classes(), List.of("p.T", "p.none"), target);
    }
    final ApiClasses frozen = ApiClasses.read(List.of(new Root(jar, "")));
    assertEquals(List.of("p.Above", "p.Failure", "p.Hidden", "p.Mentioned", "p.T"),
        frozen.all().stream().map(ApiClass::name).toList());
    assertEquals(List.of(), requireNonNull(frozen.find("p.Mentioned")).model().methods());
    assertEquals("inherited",
        requireNonNull(frozen.find("p.Hidden")).model().methods().getFirst().methodName().stringValue());
  }

  @Test
  @DisplayName("JAPI-116: the types of fields, parameters and results are held, those of private members are not")
  void mentionedTypes() throws IOException {
    final Path jar = directory.resolve("one.jar");
    final ApiClasses classes = Fixture.classes(directory,
        "package p; public interface T extends I { F[] f = null; R a(P x); }", "package p; interface I {}",
        "package p; public class F {}", "package p; public class R {}", "package p; public class P {}",
        "package p; public class U { private V v; }", "package p; public class V {}");
    try (OutputStream target = Files.newOutputStream(jar)) {
      ApiJar.write(classes, List.of("p.T", "p.U"), target);
    }
    assertEquals(List.of("p.F", "p.I", "p.P", "p.R", "p.T", "p.U"),
        ApiClasses.read(List.of(new Root(jar, ""))).all().stream().map(ApiClass::name).toList());
    try (ZipFile zip = new ZipFile(jar.toFile())) {
      // The time of the freeze is no part of the bytes.
      assertEquals(List.of(0L), zip.stream().map(entry -> entry.getLastModifiedTime().toMillis()).distinct().toList());
    }
  }

  @Test
  @DisplayName("JAPI-116: equal classes and tiers give equal bytes")
  void reproducible() throws IOException {
    final Tiers tiers = Fixture.tiers(TIERS);
    final ApiClasses one = classes();
    final ApiClasses other = classes();
    final Path first = ApiBaseline.freeze(baselines(), "1.0.0", one, tiers, upToDate(one, tiers));
    final Path second = ApiBaseline.freeze(baselines(), "1.0.1", other, tiers, upToDate(other, tiers));
    assertArrayEquals(Files.readAllBytes(first.resolve(ApiBaseline.JAR)),
        Files.readAllBytes(second.resolve(ApiBaseline.JAR)));
  }

  @Test
  @DisplayName("JAPI-116: undecided declarations, exposed types in no tier and an old manifest refuse the freeze")
  void refusalsNameEveryCause() throws IOException {
    final ApiClasses classes =
        Fixture.classes(directory, "package p; public interface T { U a(); X b(); void c(); I d(); }",
            "package p; public interface U {}", "package p; public interface X {}", "package p; public interface I {}");
    final Tiers tiers = Fixture.tiers("type p.T stable", "stable a()", "expert b()", "stable d()", "type p.I internal");

    assertEquals(
        String.join("\n", "Undecided: p.T#c()", "A stable signature exposes p.U, which is in no tier: p.T#a()",
            "The manifest is not up to date; run ./gradlew :sirix-api-manifest:updateApiManifest"),
        refusal("1.0.0", classes, tiers, Fixture.emptyManifest()));
    assertFalse(Files.exists(baselines()));
  }

  @Test
  @DisplayName("JAPI-116: a supertype that nobody can name needs no tier, a public one does")
  void packagePrivateSupertype() throws IOException {
    final Tiers tiers = Fixture.tiers("type p.T stable", "stable T()");
    final String type = "package p; public class T extends S { public T() {} }";
    final ApiClasses hidden = Fixture.classes(directory, type, "package p; class S {}");
    final ApiClasses open = Fixture.classes(directory, type, "package p; public class S {}");
    assertEquals("A stable signature exposes p.S, which is in no tier: p.T",
        refusal("1.0.0", open, tiers, upToDate(open, tiers)));
    ApiBaseline.freeze(baselines(), "1.0.0", hidden, tiers, upToDate(hidden, tiers));
  }

  @Test
  @DisplayName("JAPI-116: a version that is no release is refused and leaves nothing behind")
  void malformedVersion() throws IOException {
    final ApiClasses classes = classes();
    final Tiers tiers = Fixture.tiers(TIERS);
    for (final String version : List.of("", "1", "1.0", "1.0.0-alpha1", "01.0.0", "1.0.0/..", "../x", "v1.0.0")) {
      assertEquals("Not a release version (major.minor.patch): " + version,
          refusal(version, classes, tiers, upToDate(classes, tiers)));
    }
    assertFalse(Files.exists(baselines()));
  }

  @Test
  @DisplayName("JAPI-116: a frozen release is never overwritten")
  void frozenOnce() throws IOException {
    final ApiClasses classes = classes();
    final Tiers tiers = Fixture.tiers(TIERS);
    final Path jar =
        ApiBaseline.freeze(baselines(), "1.0.0", classes, tiers, upToDate(classes, tiers)).resolve(ApiBaseline.JAR);
    Files.write(jar, new byte[] {1});
    assertEquals("The baseline 1.0.0 exists; a frozen release is never frozen again",
        refusal("1.0.0", classes, tiers, upToDate(classes, tiers)));
    assertArrayEquals(new byte[] {1}, Files.readAllBytes(jar));
  }

  @Test
  @DisplayName("JAPI-116: the freeze command reads the repository's own files")
  void freezeCommand() throws IOException {
    final Path classes = Fixture.compile(directory, "package p; public interface T { void a(); }");
    Files.createDirectories(directory.resolve("spec"));
    Files.writeString(directory.resolve(Main.MANIFEST), Fixture.emptyManifest());
    Files.writeString(directory.resolve(Main.TIERS), "type p.T stable\nstable a()\n");
    final String root = "src=" + classes;
    Main.main(new String[] {"update", directory.toString(), root});
    Main.main(new String[] {"freeze", "1.0.0", directory.toString(), root});

    assertEquals(List.of(directory.resolve(Main.BASELINES).resolve("1.0.0")),
        ApiBaseline.all(directory.resolve(Main.BASELINES)));
  }
}
