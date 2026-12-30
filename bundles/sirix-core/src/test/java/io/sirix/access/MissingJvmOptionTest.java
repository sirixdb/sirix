package io.sirix.access;

import io.sirix.exception.SirixUsageException;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * JAPI-115 in a JVM that really lacks the option. A child JVM is the only place where the module is
 * absent; it loads unmutated classes, so {@link RuntimeRequirementsTest} covers the same rules in
 * process.
 */
@Verifies("JAPI-115")
final class MissingJvmOptionTest {

  private static final String VECTOR = "--add-modules=jdk.incubator.vector";

  private static final String NATIVE = "--enable-native-access=ALL-UNNAMED";

  @TempDir
  Path directory;

  @Test
  void theFirstCallNamesTheMissingModuleAndCreatesNothing() throws Exception {
    final List<String> lines = child(List.of(NATIVE));
    assertRefusals(lines, VECTOR, NATIVE);
  }

  @Test
  void theFirstCallNamesDeniedNativeAccess() throws Exception {
    final List<String> lines = child(List.of(VECTOR, "--illegal-native-access=deny"));
    assertRefusals(lines, NATIVE, VECTOR);
  }

  @Test
  void theModuleAloneIsEnough() throws Exception {
    assertEquals(List.of("created=true", "opened", "buffers"), child(List.of(VECTOR)));
  }

  private void assertRefusals(final List<String> lines, final String missing, final String present) {
    assertEquals(3, lines.size(), lines::toString);
    for (final String line : lines) {
      assertTrue(line.startsWith(SirixUsageException.class.getName() + ": "), line);
      assertTrue(line.contains(missing), line);
      assertFalse(line.contains(present), line);
    }
    assertFalse(Files.exists(directory.resolve("database")), "a refused call leaves nothing behind");
  }

  private List<String> child(final List<String> options) throws IOException, InterruptedException {
    final List<String> command = new ArrayList<>();
    command.add(Path.of(System.getProperty("java.home"), "bin", "java").toString());
    command.add("-Xmx256m");
    command.addAll(options);
    command.addAll(List.of("-cp", System.getProperty("java.class.path"), Calls.class.getName(),
        directory.resolve("database").toString()));
    final ProcessBuilder builder = new ProcessBuilder(command);
    builder.environment().remove("JDK_JAVA_OPTIONS");
    builder.redirectError(directory.resolve("stderr").toFile());
    final Process process = builder.start();
    final String output = new String(process.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
    assertTrue(process.waitFor(60, TimeUnit.SECONDS));
    assertEquals(0, process.exitValue(), () -> output);
    return output.lines().filter(line -> line.startsWith("> ")).map(line -> line.substring(2)).toList();
  }

  /** Runs three guarded calls and prints one line for each. */
  static final class Calls {

    public static void main(final String[] arguments) {
      final Path path = Path.of(arguments[0]);
      report(() -> "created=" + Databases.createJsonDatabase(new DatabaseConfiguration(path)));
      report(() -> {
        try (final var database = Databases.openJsonDatabase(path)) {
          return "opened";
        }
      });
      report(() -> {
        Databases.getGlobalBufferManager();
        return "buffers";
      });
    }

    private static void report(final Supplier<String> call) {
      String line;
      try {
        line = call.get();
      } catch (final Throwable failure) {
        line = failure.toString().replace('\n', ' ');
      }
      System.out.println("> " + line);
    }
  }
}
