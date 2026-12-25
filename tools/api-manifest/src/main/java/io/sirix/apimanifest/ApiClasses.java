package io.sirix.apimanifest;

import java.io.IOException;
import java.lang.classfile.Attributes;
import java.lang.classfile.ClassFile;
import java.lang.classfile.ClassModel;
import java.lang.classfile.CodeModel;
import java.lang.classfile.Instruction;
import java.lang.classfile.MethodModel;
import java.lang.classfile.Opcode;
import java.lang.classfile.attribute.InnerClassInfo;
import java.lang.classfile.attribute.InnerClassesAttribute;
import java.lang.constant.ClassDesc;
import java.lang.reflect.AccessFlag;
import java.nio.file.FileSystem;
import java.nio.file.FileSystems;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Collection;
import java.util.List;
import java.util.SortedMap;
import java.util.TreeMap;
import java.util.stream.Stream;
import org.jspecify.annotations.Nullable;

/** The compiled classes of the engine, found by the name a Java source file uses for them. */
final class ApiClasses {

  /**
   * One place to read classes from.
   *
   * @param classes a class directory or a jar
   * @param sources the source directory the classes come from, relative to the repository
   */
  record Root(Path classes, String sources) {
  }

  /**
   * One class.
   *
   * @param name the name in source form, {@code a.b.Outer.Inner}
   * @param model the class file
   * @param sources the source directory of its root
   */
  record ApiClass(String name, ClassModel model, String sources) {

    ClassDesc desc() {
      return model.thisClass().asSymbol();
    }

    String packageName() {
      return desc().packageName();
    }

    /** The nesting of this class, or null for a top-level class. */
    @Nullable
    InnerClassInfo nesting() {
      return model.findAttribute(Attributes.innerClasses()).map(found -> infoOf(found, desc())).orElse(null);
    }

    private static @Nullable InnerClassInfo infoOf(final InnerClassesAttribute nesting, final ClassDesc type) {
      return nesting.classes()
                    .stream()
                    .filter(info -> info.innerClass().asSymbol().equals(type))
                    .findFirst()
                    .orElse(null);
    }
  }

  private final SortedMap<String, ApiClass> byName = new TreeMap<>();

  private ApiClasses() {}

  /** Reads every class below the {@code roots}. */
  static ApiClasses read(final List<Root> roots) throws IOException {
    final ApiClasses classes = new ApiClasses();
    for (final Root root : roots) {
      if (Files.isDirectory(root.classes())) {
        classes.readTree(root.classes(), root.sources());
      } else {
        try (FileSystem jar = FileSystems.newFileSystem(root.classes())) {
          classes.readTree(jar.getPath("/"), root.sources());
        }
      }
    }
    if (classes.byName.isEmpty()) {
      throw new IOException("No class found below " + roots);
    }
    return classes;
  }

  private void readTree(final Path directory, final String sources) throws IOException {
    final List<Path> files;
    try (Stream<Path> tree = Files.walk(directory)) {
      files = tree.filter(file -> file.toString().endsWith(".class")).toList();
    }
    for (final Path file : files) {
      final ClassModel model = ClassFile.of().parse(Files.readAllBytes(file));
      if (!model.isModuleInfo()) {
        final String name = sourceName(model.thisClass().asSymbol());
        byName.put(name, new ApiClass(name, model, sources));
      }
    }
  }

  @Nullable
  ApiClass find(final String name) {
    return byName.get(name);
  }

  @Nullable
  ApiClass find(final ClassDesc type) {
    return byName.get(sourceName(type));
  }

  /** Every class, ordered by name. */
  Collection<ApiClass> all() {
    return byName.values();
  }

  /** Whether a class outside the package can name {@code type}: it and every type around it. */
  boolean accessible(final ApiClass type) {
    final InnerClassInfo nesting = type.nesting();
    if (nesting == null) {
      return type.model().flags().has(AccessFlag.PUBLIC);
    }
    if (nesting.outerClass().isEmpty() || !(nesting.has(AccessFlag.PUBLIC) || nesting.has(AccessFlag.PROTECTED))) {
      return false;
    }
    final ApiClass outer = find(nesting.outerClass().get().asSymbol());
    return outer != null && accessible(outer);
  }

  /**
   * Whether the compiler added {@code method} only to make an inherited method of a class nobody else
   * can name callable. It calls the inherited method, where a bridge for an override calls the
   * override.
   */
  static boolean isVisibilityBridge(final MethodModel method) {
    return method.flags().has(AccessFlag.SYNTHETIC)
        && method.code()
                 .stream()
                 .flatMap(CodeModel::elementStream)
                 .anyMatch(
                     element -> element instanceof final Instruction call && call.opcode() == Opcode.INVOKESPECIAL);
  }

  /** {@code a.b.Outer.Inner} for the class or interface {@code type}. */
  static String sourceName(final ClassDesc type) {
    final String simple = type.displayName().replace('$', '.');
    return type.packageName().isEmpty()
        ? simple
        : type.packageName() + '.' + simple;
  }
}
