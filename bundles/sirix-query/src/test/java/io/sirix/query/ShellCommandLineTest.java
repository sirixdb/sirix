package io.sirix.query;

import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.spec.Verifies;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.io.PrintStream;
import java.nio.channels.FileChannel;
import java.nio.channels.FileLock;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.stream.Stream;
import org.jline.utils.NonCloseableOutputStream;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Points 6 to 9 and 11 of {@code docs/shell-presentation.md}: what the command prints and says when
 * it cannot go on.
 */
final class ShellCommandLineTest {
  private static final String NL = System.lineSeparator();

  @TempDir
  Path directory;

  private record Printed(int status, String output, String errors) {
  }

  /**
   * The whole process with the logging set-up of the class path, which names several configurations.
   */
  @Test
  void standardOutputHoldsTheResultAlone() throws Exception {
    final Path output = directory.resolve("out.txt");
    final Path errors = directory.resolve("err.txt");
    final Process process =
        new ProcessBuilder(Path.of(System.getProperty("java.home"), "bin", "java").toString(), "--enable-preview",
            "--add-modules=jdk.incubator.vector", "--enable-native-access=ALL-UNNAMED", "-Xmx128m", "-Duser.home="
                + directory,
            "-cp", System.getProperty("java.class.path"), Main.class.getName(), "-q", "1+1").redirectOutput(
                output.toFile()).redirectError(errors.toFile()).start();
    try {
      assertTrue(process.waitFor(60, TimeUnit.SECONDS), Files.readString(errors));
      assertEquals(0, process.exitValue(), Files.readString(errors));
      assertEquals(NL + "Query result" + NL + "2" + NL + NL, Files.readString(output));
    } finally {
      process.destroyForcibly().waitFor();
    }
  }

  /**
   * JLine's stream for the system terminal; one write for each byte costs one system call for each.
   */
  @Test
  void aBlockForTheTerminalIsWrittenAtOnce() throws IOException {
    final int[] writes = {0};
    final ByteArrayOutputStream terminal = new ByteArrayOutputStream();
    final OutputStream counting = new OutputStream() {
      @Override
      public void write(final int value) {
        writes[0]++;
        terminal.write(value);
      }

      @Override
      public void write(final byte[] bytes, final int offset, final int length) {
        writes[0]++;
        terminal.write(bytes, offset, length);
      }
    };
    final String text = "result ".repeat(100);
    new NonCloseableOutputStream(counting).write(text.getBytes(StandardCharsets.UTF_8));
    assertEquals(text, terminal.toString(StandardCharsets.UTF_8));
    assertEquals(1, writes[0]);
  }

  @ParameterizedTest
  @CsvSource({"jn, '''{}'''", "xn, <a/>"})
  void aDatabaseAnotherProcessOwnsIsReportedAsSuch(final String prefix, final String content) throws Exception {
    final String name = "owned-" + UUID.randomUUID();
    final Path database = Path.of(System.getProperty("user.home"), "sirix-data", name);
    try {
      assertEquals(0, run("-q", prefix + ":store('" + name + "','r'," + content + ")").status());
      try (
          final FileChannel lockFile = FileChannel.open(
              database.resolve(DatabaseConfiguration.DatabasePaths.LOCK.getFile()), StandardOpenOption.WRITE);
          final FileLock owned = lockFile.lock(0, 1, false)) {
        assertTrue(owned.isValid());
        final Printed refused = run("-q", prefix + ":doc('" + name + "','r')");
        assertEquals(-1, refused.status());
        assertTrue(refused.errors().contains("Database is already owned by another process: "), refused.errors());
        assertTrue(refused.errors().contains(name), refused.errors());
        assertEquals(1, refused.errors().lines().count());
      }
    } finally {
      Databases.removeDatabase(database);
    }
  }

  @ParameterizedTest
  @ValueSource(strings = {"-q", "-qf", "-iqf", "-f", "-fType"})
  void aParameterWithoutItsValueIsNamed(final String parameter) {
    final Printed printed = run("--no-color", parameter);
    assertEquals(-1, printed.status());
    assertEquals("Error: Missing value of parameter: " + parameter + NL, printed.errors());
  }

  /** A session is one query context, but the clock stands still for one query only. */
  @Test
  void eachQueryOfASessionReadsTheClockAnew() throws Exception {
    final String name = "clock-" + UUID.randomUUID();
    final Path script = directory.resolve("script.xq");
    Files.writeString(script,
        String.join("\n\n", "jn:store('$db','r','{\"a\":1}')", "current-dateTime()",
            "replace json value of jn:doc('$db','r').a with 2", "jn:open('$db','r',current-dateTime()).a",
            "for $i in 1 to 3 where current-dateTime() eq current-dateTime() return 7").replace("$db", name));
    try {
      final Printed printed = run("-iqf", script.toString());
      assertEquals("", printed.errors());
      final List<String> results = printed.output().lines().filter(line -> !line.isEmpty()).toList();
      assertEquals(List.of("2", "Query result", "7 7 7"), results.subList(results.size() - 3, results.size()));
    } finally {
      Databases.removeDatabase(Path.of(System.getProperty("user.home"), "sirix-data", name));
    }
  }

  /** The document of -f names a definition outside itself; the option loads it without. */
  @Test
  @Verifies("JAPI-320")
  void theDefaultDocumentCanBeLoadedWithoutItsExternalDefinitions() throws Exception {
    final Path file = directory.resolve("default-" + UUID.randomUUID() + ".xml");
    Files.writeString(file, "<!DOCTYPE p SYSTEM 'p.dtd'><p>a<b> </b></p>");
    final String source = file.toUri().toString();
    final Path database = Path.of(System.getProperty("user.home"), "sirix-data", file.getFileName().toString());
    try {
      final Printed refused = run("-f", source, "-q", "/p");
      assertEquals(-1, refused.status());
      assertTrue(refused.errors().contains("--ignore-external-definitions"), refused.errors());
      final String load = "xn:load('" + file.getFileName() + "','r','" + file + "'";
      final Printed refusedLoad = run("-q", load + ")");
      assertEquals(-1, refusedLoad.status());
      assertTrue(refusedLoad.errors().contains("ignoreExternalDefinitions"), refusedLoad.errors());
      final Printed loadedByQuery = run("-q", load + ",{'ignoreExternalDefinitions':true()})");
      assertEquals(0, loadedByQuery.status(), loadedByQuery.errors());
      Databases.removeDatabase(database);
      final Printed loaded = run("-f", source, "--ignore-external-definitions", "-q", "/p");
      assertEquals(0, loaded.status(), loaded.errors());
      assertTrue(loaded.output().contains("<p>a<b> </b></p>"), loaded.output());
      assertEquals("<!DOCTYPE p SYSTEM 'p.dtd'><p>a<b> </b></p>", Files.readString(file));
    } finally {
      Databases.removeDatabase(database);
    }
  }

  /** The type may stand before or after the document, which is a path or a URI, for both types. */
  @ParameterizedTest
  @Verifies("QRY-807")
  @CsvSource({"json, false, false", "json, false, true", "json, true, false", "json, true, true", "xml, false, false",
      "xml, false, true", "xml, true, false", "xml, true, true", ", false, false", ", true, false"})
  void theDefaultDocumentIsLoadedAsTheNamedType(final @Nullable String type, final boolean uri, final boolean typeFirst)
      throws Exception {
    final boolean json = "json".equals(type);
    final String content = json
        ? "{\"a\":[1,\"é\"]}"
        : "<p>é<b/></p>";
    // No ending says what it is: the type is never guessed.
    final Path file = directory.resolve("default " + UUID.randomUUID());
    Files.writeString(file, content);
    final Path database = Path.of(System.getProperty("user.home"), "sirix-data", file.getFileName().toString());
    final List<String> arguments = new ArrayList<>(List.of("-f", uri
        ? file.toUri().toString()
        : file.toString()));
    if (type != null) {
      arguments.addAll(typeFirst
          ? 0
          : 2, List.of("-fType", type));
    }
    arguments.addAll(List.of("-q", json
        ? "$$.a[1]"
        : "/p"));
    try {
      final Printed printed = run(arguments.toArray(String[]::new));
      assertEquals(0, printed.status(), printed.errors());
      assertEquals(NL + "Query result" + NL + (json
          ? "\"é\""
          : content) + NL + NL, printed.output());
      assertTrue(Databases.existsDatabase(database), "a database named after the file");
      assertEquals(content, Files.readString(file));
      try (final Stream<Path> files = Files.list(directory)) {
        assertEquals(List.of(file), files.toList(), "nothing beside the file");
      }
    } finally {
      Databases.removeDatabase(database);
    }
  }

  @ParameterizedTest
  @Verifies("QRY-807")
  @ValueSource(strings = {"JSON", "yaml", ""})
  void anUnknownTypeOfTheDefaultDocumentIsNamed(final String type) throws Exception {
    final Path file = directory.resolve("default-" + UUID.randomUUID() + ".json");
    Files.writeString(file, "{}");
    final Printed printed = run("-fType", type, "-f", file.toString(), "-q", "1");
    assertEquals(-1, printed.status());
    assertEquals("Error: Unknown value of parameter -fType: '" + type + "'. It is xml or json." + NL, printed.errors());
    assertFalse(Databases.existsDatabase(
        Path.of(System.getProperty("user.home"), "sirix-data", file.getFileName().toString())));
  }

  @ParameterizedTest
  @Verifies("QRY-811")
  @CsvSource(delimiter = '|', quoteCharacter = '`',
      value = {"sdb:select-item($$, 0)|{\"a\":[1]}", "{\"k\": sdb:select-item($$, 0)}|{\"k\":{\"a\":[1]}}"})
  void aJsonDocumentNodeIsPrinted(final String query, final String expected) throws Exception {
    final Path file = directory.resolve("default-" + UUID.randomUUID());
    Files.writeString(file, "{\"a\":[1]}");
    final Path database = Path.of(System.getProperty("user.home"), "sirix-data", file.getFileName().toString());
    try {
      final Printed printed = run("-fType", "json", "-f", file.toString(), "-q", query);
      assertEquals(0, printed.status(), printed.errors());
      // The shell prints a heading above the result.
      assertEquals("Queryresult" + expected, printed.output().replaceAll("\\s", ""));
    } finally {
      Databases.removeDatabase(database);
    }
  }

  /** A document of the other type is refused, and no database stays behind. */
  @ParameterizedTest
  @Verifies("QRY-807")
  @CsvSource({"json, <p/>", "xml, {}", ", {}"})
  void aDocumentOfTheOtherTypeIsRefused(final @Nullable String type, final String content) throws Exception {
    final Path file = directory.resolve("default-" + UUID.randomUUID());
    Files.writeString(file, content);
    final Path database = Path.of(System.getProperty("user.home"), "sirix-data", file.getFileName().toString());
    final Printed printed = type == null
        ? run("-f", file.toString(), "-q", "1")
        : run("-f", file.toString(), "-fType", type, "-q", "1");
    assertEquals(-1, printed.status(), printed.output());
    assertTrue(printed.errors().startsWith("Error"), printed.errors());
    assertFalse(Databases.existsDatabase(database), "no database stays behind");
  }

  @ParameterizedTest
  @Verifies("QRY-807")
  @ValueSource(strings = {"/", "", "http://localhost", "file:/"})
  void aDocumentWithoutANameIsRefused(final String document) {
    for (final String type : List.of("xml", "json")) {
      final Printed printed = run("-f", document, "-fType", type, "-q", "1");
      assertEquals(-1, printed.status(), printed.output());
      assertEquals("Error: Parameter -f names no document: '" + document + "'" + NL, printed.errors());
    }
  }

  @Test
  void anUnknownParameterIsNamedAfterTheUsage() {
    final Printed printed = run("-unknown");
    assertEquals(-1, printed.status());
    assertEquals("Error: Invalid parameter: -unknown" + NL, printed.errors());
    final List<String> usage = printed.output().lines().toList();
    assertTrue(usage.getFirst().startsWith("Usage: "), printed.output());
    assertTrue(usage.stream().anyMatch(line -> line.startsWith(" -iqf <param>")), printed.output());
  }

  private static Printed run(final String... arguments) {
    final PrintStream standardOutput = System.out;
    final PrintStream standardError = System.err;
    final ByteArrayOutputStream output = new ByteArrayOutputStream();
    final ByteArrayOutputStream errors = new ByteArrayOutputStream();
    try (final PrintStream out = new PrintStream(output, true, StandardCharsets.UTF_8);
        final PrintStream err = new PrintStream(errors, true, StandardCharsets.UTF_8)) {
      System.setOut(out);
      System.setErr(err);
      final int status = Main.run(arguments, null);
      return new Printed(status, output.toString(StandardCharsets.UTF_8), errors.toString(StandardCharsets.UTF_8));
    } finally {
      System.setOut(standardOutput);
      System.setErr(standardError);
    }
  }
}
