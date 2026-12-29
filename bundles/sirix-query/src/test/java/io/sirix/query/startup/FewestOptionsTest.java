package io.sirix.query.startup;

import io.brackit.query.Query;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.io.StorageType;
import io.sirix.query.SirixCompileChain;
import io.sirix.query.SirixQueryContext;
import io.sirix.query.json.BasicJsonDBStore;
import io.sirix.query.node.BasicXmlDBStore;
import io.sirix.service.json.serialize.JsonSerializer;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.service.xml.shredder.XmlShredder;
import io.sirix.settings.VersioningType;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.ByteArrayOutputStream;
import java.io.File;
import java.io.IOException;
import java.io.PrintStream;
import java.io.StringWriter;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * JAPI-114 and JAPI-116: a program with the one required option, on the class path a user has, for
 * each versioning type and storage type. Only a child JVM has neither the options nor the test
 * logging configuration of the build.
 */
@Verifies("JAPI-114")
@Verifies("JAPI-116")
final class FewestOptionsTest {

  private static final List<StorageType> STORAGES =
      List.of(StorageType.IN_MEMORY, StorageType.FILE_CHANNEL, StorageType.MEMORY_MAPPED);

  @TempDir
  Path directory;

  @Test
  void oneOptionRunsEveryOperationAndPrintsNothingElse() throws Exception {
    final List<String> expected = new ArrayList<>();
    for (final VersioningType versioning : VersioningType.values()) {
      for (final StorageType storage : STORAGES) {
        expected.add(versioning + " " + storage + " json {\"price\":100} {\"price\":95} {\"price\":90}"
            + " | 100 95 90 | changed");
        expected.add(versioning + " " + storage + " xml 22 23 24 | 22 23 24 | changed");
      }
    }
    assertEquals(expected, child(List.of("--add-modules=jdk.incubator.vector")));
    assertTrue(errors().contains("--enable-native-access=ALL-UNNAMED"), "the JVM's own warning names the option");
    assertEquals(expected, child(List.of("--add-modules=jdk.incubator.vector", "--enable-native-access=ALL-UNNAMED")));
    assertFalse(errors().contains("--enable-native-access"), "the second option removes that warning");
  }

  private String errors() throws IOException {
    return Files.readString(directory.resolve("stderr"));
  }

  private List<String> child(final List<String> options) throws IOException, InterruptedException {
    final Path data = Files.createTempDirectory(directory, "data");
    final List<String> command = new ArrayList<>();
    command.add(Path.of(System.getProperty("java.home"), "bin", "java").toString());
    command.add("-Xmx512m");
    command.addAll(options);
    command.addAll(List.of("-cp", classPathOfAUser(), Program.class.getName(), data.toString()));
    final ProcessBuilder builder = new ProcessBuilder(command);
    builder.environment().remove("JDK_JAVA_OPTIONS");
    builder.environment().remove("JAVA_TOOL_OPTIONS");
    builder.redirectError(directory.resolve("stderr").toFile());
    builder.redirectOutput(directory.resolve("stdout").toFile());
    final Process process = builder.start();
    assertTrue(process.waitFor(120, TimeUnit.SECONDS));
    assertEquals(0, process.exitValue(), errors());
    return Files.readAllLines(directory.resolve("stdout"));
  }

  /** The class path of this test without the logging configurations that only the tests have. */
  private static String classPathOfAUser() {
    final String testResources = Path.of("resources", "test").toString();
    return Stream.of(System.getProperty("java.class.path").split(File.pathSeparator))
                 .filter(entry -> !entry.endsWith(testResources) && !entry.contains("-tests"))
                 .collect(Collectors.joining(File.pathSeparator));
  }

  /**
   * What a user's program does: store, change, import, read each revision, compare, ask for history.
   */
  static final class Program {

    public static void main(final String[] arguments) throws Exception {
      final Path root = Path.of(arguments[0]);
      for (final VersioningType versioning : VersioningType.values()) {
        for (final StorageType storage : STORAGES) {
          final Path location = Files.createDirectory(root.resolve(versioning + "-" + storage));
          System.out.println(versioning + " " + storage + " json " + json(location, versioning, storage));
          System.out.println(versioning + " " + storage + " xml " + xml(location, versioning, storage));
        }
      }
    }

    private static ResourceConfiguration resource(final VersioningType versioning, final StorageType storage) {
      return ResourceConfiguration.newBuilder("doc")
                                  .versioningApproach(versioning)
                                  .storageType(storage)
                                  .buildPathSummary(true)
                                  .build();
    }

    private static String json(final Path location, final VersioningType versioning, final StorageType storage)
        throws IOException {
      final Path path = location.resolve("json");
      Databases.createJsonDatabase(new DatabaseConfiguration(path));
      try (final var database = Databases.openJsonDatabase(path)) {
        database.createResource(resource(versioning, storage));
        try (final var session = database.beginResourceSession("doc")) {
          try (final var writer = session.beginNodeTrx()) {
            writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader("{\"price\":100}"));
          }
          final StringBuilder result = new StringBuilder();
          try (final var store = BasicJsonDBStore.newBuilder().location(location).build()) {
            query(store, "replace json value of jn:doc('json','doc').price with 95");
            query(store, "jn:import('json','doc','{\"price\":90}')");
            for (int revision = 1; revision <= 3; revision++) {
              final StringWriter text = new StringWriter();
              JsonSerializer.newBuilder(session, text).revisions(new int[] {revision}).build().call();
              result.append(text).append(' ');
            }
            result.append("| ").append(query(store, "for $v in jn:all-times(jn:doc('json','doc')) return $v.price"));
            result.append(query(store, "jn:diff('json','doc',1,2)").contains("95")
                ? " | changed"
                : " | lost");
          }
          return result.toString();
        }
      }
    }

    private static String query(final BasicJsonDBStore store, final String text) {
      final ByteArrayOutputStream output = new ByteArrayOutputStream();
      try (final var context = SirixQueryContext.createWithJsonStore(store);
          final PrintStream print = new PrintStream(output, false, StandardCharsets.UTF_8)) {
        new Query(SirixCompileChain.createWithJsonStore(store), text).serialize(context, print);
      }
      return output.toString(StandardCharsets.UTF_8);
    }

    private static String xml(final Path location, final VersioningType versioning, final StorageType storage) {
      final Path path = location.resolve("xml");
      Databases.createXmlDatabase(new DatabaseConfiguration(path));
      try (final var database = Databases.openXmlDatabase(path)) {
        database.createResource(resource(versioning, storage));
        try (final var session = database.beginResourceSession("doc")) {
          try (final var writer = session.beginNodeTrx()) {
            writer.insertSubtreeAsFirstChild(XmlShredder.createStringReader("<law><hour>22</hour></law>"));
          }
          final StringBuilder result = new StringBuilder();
          try (final var store = BasicXmlDBStore.newBuilder().location(location).build()) {
            query(store, "replace value of node xn:doc('xml','doc')/law/hour with '23'");
            query(store, "xn:import('xml','doc','<law><hour>24</hour></law>')");
            for (int revision = 1; revision <= 3; revision++) {
              result.append(query(store, "string(xn:doc('xml','doc'," + revision + "))")).append(' ');
            }
            result.append("| ")
                  .append(query(store, "for $v in xn:doc('xml','doc')/all-times::node() return string($v)"));
            result.append(query(store, "xn:diff('xml','doc',1,2)").contains("23")
                ? " | changed"
                : " | lost");
          }
          return result.toString();
        }
      }
    }

    private static String query(final BasicXmlDBStore store, final String text) {
      final ByteArrayOutputStream output = new ByteArrayOutputStream();
      try (final var context = SirixQueryContext.createWithNodeStore(store);
          final PrintStream print = new PrintStream(output, false, StandardCharsets.UTF_8)) {
        new Query(SirixCompileChain.createWithNodeStore(store), text).serialize(context, print);
      }
      return output.toString(StandardCharsets.UTF_8);
    }
  }
}
