package io.sirix.mcp;

import io.sirix.spec.Verifies;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * JAPI-115: a server without the vector module ends at once and names the option. A client would
 * otherwise read "Operation failed" from each tool, without the reason.
 */
@Verifies("JAPI-115")
final class McpMissingJvmOptionTest {

  @TempDir
  Path directory;

  @Test
  void theServerNamesTheOptionInsteadOfWaitingForAClient() throws IOException, InterruptedException {
    final Path output = directory.resolve("output");
    final Path errors = directory.resolve("errors");
    final Path data = directory.resolve("data");
    final ProcessBuilder builder =
        new ProcessBuilder(Path.of(System.getProperty("java.home"), "bin", "java").toString(), "-Xmx256m", "-cp",
            System.getProperty("sirix.mcp.runtimeClasspath"), SirixMcpServer.class.getName(), "--database-path",
            data.toString(), "--read-write");
    builder.environment().remove("JDK_JAVA_OPTIONS");
    builder.redirectOutput(output.toFile()).redirectError(errors.toFile());
    final Process process = builder.start();
    try {
      assertTrue(process.waitFor(60, TimeUnit.SECONDS), "the server still runs");
      final String text = Files.readString(errors);
      assertNotEquals(0, process.exitValue(), text);
      assertTrue(text.contains("SirixDB needs the JVM option --add-modules=jdk.incubator.vector"), text);
      assertEquals("", Files.readString(output), "standard output belongs to the protocol");
      assertFalse(Files.exists(data), "nothing is created");
    } finally {
      process.destroyForcibly().waitFor();
    }
  }
}
