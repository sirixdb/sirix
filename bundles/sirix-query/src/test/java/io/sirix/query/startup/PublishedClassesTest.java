package io.sirix.query.startup;

import io.sirix.access.Databases;
import io.sirix.query.SirixQueryContext;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.lang.classfile.ClassFile;
import java.lang.classfile.ClassModel;
import java.lang.classfile.constantpool.ClassEntry;
import java.lang.classfile.constantpool.PoolEntry;
import java.net.URI;
import java.net.URL;
import java.nio.file.FileSystem;
import java.nio.file.FileSystems;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Consumer;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** What the class files and resources of the two library modules ask of a JVM and of a program. */
final class PublishedClassesTest {

  private static final Map<String, Module> MODULE_OF_PACKAGE = packagesOfTheJdk();

  @Test
  @Verifies("JAPI-114")
  void noClassDependsOnAPreviewFeature() {
    final List<String> preview = new ArrayList<>();
    final int classes = forEachClass(model -> {
      if (model.minorVersion() == ClassFile.PREVIEW_MINOR_VERSION) {
        preview.add(model.thisClass().asInternalName());
      }
    });
    assertEquals(List.of(), preview);
    assertTrue(classes > 1_000, "both modules were read: " + classes);
  }

  @Test
  @Verifies("JAPI-114")
  void noClassNamesATypeTheJdkDoesNotExport() {
    final List<String> hidden = new ArrayList<>();
    forEachClass(model -> {
      for (final PoolEntry entry : model.constantPool()) {
        if (entry instanceof ClassEntry type && !isExported(type.asInternalName())) {
          hidden.add(model.thisClass().asInternalName() + " -> " + type.asInternalName());
        }
      }
    });
    assertEquals(List.of(), hidden);
    assertFalse(isExported("sun/nio/ch/DirectBuffer"), "the check knows a hidden package");
    assertTrue(isExported("jdk/incubator/vector/LongVector"), "the check knows an exported package");
  }

  @Test
  @Verifies("JAPI-116")
  void theLibrariesShipOneLoggingConfiguration() throws IOException {
    int shipped = 0;
    for (final URL resource : getClass().getClassLoader().resources("logback.xml").toList()) {
      if (resource.toString().contains("/sirix-")) {
        shipped++;
      }
    }
    assertEquals(1, shipped);
  }

  private static boolean isExported(final String internalName) {
    final String element = internalName.replaceFirst("^\\[+L", "").replace('/', '.');
    final int end = element.lastIndexOf('.');
    final Module module = end < 0
        ? null
        : MODULE_OF_PACKAGE.get(element.substring(0, end));
    return module == null || module.isExported(element.substring(0, end));
  }

  private static Map<String, Module> packagesOfTheJdk() {
    final Map<String, Module> modules = new HashMap<>();
    for (final Module module : ModuleLayer.boot().modules()) {
      for (final String name : module.getPackages()) {
        modules.put(name, module);
      }
    }
    return modules;
  }

  /** Reads every class of sirix-core and sirix-query, from a jar or a class directory. */
  private static int forEachClass(final Consumer<ClassModel> visitor) {
    int classes = 0;
    for (final Class<?> member : List.of(Databases.class, SirixQueryContext.class)) {
      try {
        final URI location = member.getProtectionDomain().getCodeSource().getLocation().toURI();
        final Path path = Path.of(location);
        if (Files.isDirectory(path)) {
          classes += visit(path, visitor);
        } else {
          try (final FileSystem jar = FileSystems.newFileSystem(path)) {
            classes += visit(jar.getPath("/"), visitor);
          }
        }
      } catch (final Exception failure) {
        throw new IllegalStateException("cannot read the classes of " + member, failure);
      }
    }
    return classes;
  }

  private static int visit(final Path root, final Consumer<ClassModel> visitor) throws IOException {
    try (final Stream<Path> files = Files.walk(root)) {
      final List<Path> classes = files.filter(file -> file.toString().endsWith(".class")).toList();
      for (final Path file : classes) {
        try {
          visitor.accept(ClassFile.of().parse(file));
        } catch (final IOException failure) {
          throw new UncheckedIOException(failure);
        }
      }
      return classes.size();
    }
  }
}
