package io.sirix.apimanifest;

import io.sirix.apimanifest.ApiClasses.Root;
import java.io.IOException;
import java.io.StringWriter;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Stream;
import javax.tools.JavaCompiler;
import javax.tools.JavaFileObject;
import javax.tools.SimpleJavaFileObject;
import javax.tools.ToolProvider;

/** Compiles small sources and reads them back as the tool reads the engine. */
final class Fixture {

  private static final JavaCompiler COMPILER = ToolProvider.getSystemJavaCompiler();
  private static final Pattern PACKAGE = Pattern.compile("package ([\\w.]+);");
  private static final Pattern TYPE = Pattern.compile("(?:class|interface|enum|record) (\\w+)");

  private Fixture() {}

  /** Compiles each source, a compilation unit named after its first type, into a new directory. */
  static Path compile(final Path directory, final String... sources) throws IOException {
    final Path classes = Files.createTempDirectory(directory, "classes");
    final List<JavaFileObject> units = new ArrayList<>();
    for (final String source : sources) {
      final Matcher type = TYPE.matcher(source.replaceAll("(?m)^\\s*(//|@|import).*$", ""));
      if (!type.find()) {
        throw new IllegalArgumentException(source);
      }
      final Matcher name = PACKAGE.matcher(source);
      final String path = (name.find()
          ? name.group(1).replace('.', '/') + '/'
          : "") + type.group(1) + ".java";
      units.add(new SimpleJavaFileObject(URI.create("string:///" + path), JavaFileObject.Kind.SOURCE) {
        @Override
        public CharSequence getCharContent(final boolean ignoreEncodingErrors) {
          return source;
        }
      });
    }
    final StringWriter messages = new StringWriter();
    final List<String> options =
        List.of("-d", classes.toString(), "-proc:none", "-classpath", System.getProperty("java.class.path"));
    if (!COMPILER.getTask(messages, null, null, options, null, units).call()) {
      throw new IllegalArgumentException(messages.toString());
    }
    return classes;
  }

  static ApiClasses read(final Path classes) throws IOException {
    return ApiClasses.read(List.of(new Root(classes, "src")));
  }

  static ApiClasses classes(final Path directory, final String... sources) throws IOException {
    return read(compile(directory, sources));
  }

  static Tiers tiers(final String... lines) {
    return Tiers.parse(String.join("\n", lines) + '\n', "tiers");
  }

  /** An empty manifest: the text a person wrote around the generated part. */
  static String emptyManifest() {
    return "# Title\n\n<!-- BEGIN GENERATED: " + Manifest.UPDATE + " -->\n<!-- END GENERATED -->\n\n## After\n";
  }

  static String manifest(final ApiClasses classes, final Tiers tiers) {
    return Manifest.generate(ApiInventory.of(classes, tiers));
  }

  /** The lines of the code block of the section of {@code type}. */
  static List<String> section(final String manifest, final String type) {
    final String heading = "### " + type + "\n\n```text\n";
    final int begin = manifest.indexOf(heading);
    if (begin < 0) {
      throw new IllegalArgumentException("No section " + type + " in\n" + manifest);
    }
    final int start = begin + heading.length();
    return Arrays.asList(manifest.substring(start, manifest.indexOf("```", start)).split("\n"));
  }

  /** Deletes {@code directory} and what it holds. */
  static void delete(final Path directory) throws IOException {
    final List<Path> files;
    try (Stream<Path> tree = Files.walk(directory)) {
      files = new ArrayList<>(tree.toList());
    }
    for (final Path file : files.reversed()) {
      Files.delete(file);
    }
  }
}
