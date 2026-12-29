package io.sirix.format.corpus;

import io.sirix.access.ResourceConfiguration;
import io.sirix.page.PageKind;

import java.io.IOException;
import java.lang.classfile.AccessFlags;
import java.lang.classfile.Attributes;
import java.lang.classfile.ClassFile;
import java.lang.classfile.ClassModel;
import java.lang.classfile.FieldModel;
import java.lang.reflect.AccessFlag;
import java.lang.reflect.Field;
import java.net.URISyntaxException;
import java.nio.file.FileSystem;
import java.nio.file.FileSystems;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.NavigableMap;
import java.util.Set;
import java.util.TreeMap;
import java.util.regex.Pattern;
import java.util.stream.Stream;

/**
 * Everything the code declares that may be the identifier of a stored form (FMT-405).
 *
 * <p>
 * The compiled classes of the format packages are read as class files and never initialised. Taken
 * are the constants of every enum and every {@code static final} integral constant whose name says
 * that it identifies a form. The rule is wide on purpose: a constant that identifies nothing stored
 * costs one line in the inventory, a form nobody listed costs a store no later release can read.
 */
final class DeclaredForms {

  private static final List<String> PACKAGES = List.of("io/sirix/page/", "io/sirix/node/", "io/sirix/index/",
      "io/sirix/io/", "io/sirix/settings/", "io/sirix/access/ResourceConfiguration",
      "io/sirix/access/trx/node/HashType", "io/sirix/diff/JsonDiff", "io/sirix/BinaryEncodingVersion");

  /** The words that mark a constant as an identifier; a word is a part between underscores. */
  private static final Pattern IDENTIFIER = Pattern.compile(
      "(.*_)?(ENC|CODEC|KIND|LAYOUT|VERSION|FLAG|TAG|FORM|FORMAT|SCHEME|MODE|TYPE|MAGIC|MARKER|SELECTOR)(_.*)?");

  /** Classes whose integral constants are all identifiers, whatever their names. */
  private static final Set<String> WHOLE_CLASSES = Set.of("HOTLeafBody", "PageExtensions", "StoreFeatures",
      "ValueClass");

  private static final Set<String> INTEGRAL = Set.of("B", "S", "I", "J", "C");

  /** Name of the form, for example {@code RegionTable.KIND_NUMBER}, to its value; enums have none. */
  private final NavigableMap<String, Long> values;

  private DeclaredForms(final NavigableMap<String, Long> values) {
    this.values = values;
  }

  /** Reads the classes the running engine is loaded from, and the settings it knows. */
  static DeclaredForms ofRunningEngine() throws IOException {
    final DeclaredForms forms = ofRunningClasses();
    try {
      final Field names = ResourceConfiguration.class.getDeclaredField("JSONNAMES");
      names.setAccessible(true);
      for (final String name : (String[]) names.get(null)) {
        forms.values.put("setting:" + name, null);
      }
    } catch (final ReflectiveOperationException e) {
      throw new IllegalStateException("The settings of a resource are no longer listed in JSONNAMES", e);
    }
    return forms;
  }

  private static DeclaredForms ofRunningClasses() throws IOException {
    final Path location;
    try {
      location = Path.of(PageKind.class.getProtectionDomain().getCodeSource().getLocation().toURI());
    } catch (final URISyntaxException e) {
      throw new IOException(e);
    }
    if (Files.isDirectory(location)) {
      return of(location);
    }
    try (FileSystem jar = FileSystems.newFileSystem(location)) {
      return of(jar.getPath("/"));
    }
  }

  /** Reads every class below {@code root} that belongs to a format package. */
  static DeclaredForms of(final Path root) throws IOException {
    final NavigableMap<String, Long> values = new TreeMap<>();
    try (Stream<Path> files = Files.walk(root)) {
      for (final Path file : (Iterable<Path>) files::iterator) {
        final String name = root.relativize(file).toString().replace('\\', '/');
        if (name.endsWith(".class") && PACKAGES.stream().anyMatch(name::startsWith)) {
          declare(ClassFile.of().parse(Files.readAllBytes(file)), values);
        }
      }
    }
    return new DeclaredForms(values);
  }

  private static void declare(final ClassModel type, final Map<String, Long> values) {
    final String binaryName = type.thisClass().asInternalName();
    final String name = binaryName.substring(binaryName.lastIndexOf('/') + 1).replace('$', '.');
    for (final FieldModel field : type.fields()) {
      final AccessFlags flags = field.flags();
      final String constant = field.fieldName().stringValue();
      if (flags.has(AccessFlag.ENUM)) {
        values.put(name + '.' + constant, null);
      } else if (flags.has(AccessFlag.STATIC) && flags.has(AccessFlag.FINAL)
          && INTEGRAL.contains(field.fieldType().stringValue())
          && (WHOLE_CLASSES.contains(name) || IDENTIFIER.matcher(constant).matches())) {
        field.findAttribute(Attributes.constantValue())
             .ifPresent(
                 value -> values.put(name + '.' + constant, ((Number) value.constant().constantValue()).longValue()));
      }
    }
  }

  /** The names of all declared forms, sorted. */
  Set<String> names() {
    return values.navigableKeySet();
  }

  /** The identifier the code assigns to a form. */
  long value(final String form) {
    final Long value = values.get(form);
    if (value == null) {
      throw new IllegalArgumentException("The code declares no identifier " + form);
    }
    return value;
  }

  /**
   * The form a stored identifier stands for.
   *
   * @param prefix class and beginning of the constant, for example {@code RegionTable.KIND_}
   * @throws IllegalStateException if no constant with that prefix has the value: the store holds a
   *         form the code does not name
   */
  String named(final String prefix, final long value) {
    for (final Map.Entry<String, Long> form : values.tailMap(prefix, true).entrySet()) {
      if (!form.getKey().startsWith(prefix)) {
        break;
      }
      if (form.getValue() != null && form.getValue() == value) {
        return form.getKey();
      }
    }
    throw new IllegalStateException("No constant " + prefix + "* has the stored identifier " + value);
  }
}
