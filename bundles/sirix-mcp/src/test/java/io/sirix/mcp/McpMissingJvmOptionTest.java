package io.sirix.mcp;

import io.sirix.access.RuntimeRequirements;
import io.sirix.exception.SirixUsageException;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import tools.jackson.databind.json.JsonMapper;
import tools.jackson.databind.node.ObjectNode;

import java.io.IOException;
import java.io.PrintStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mockStatic;

/**
 * JAPI-115: a server without the vector module ends at once and names the option. A client would
 * otherwise read "Operation failed" from each tool, without the reason.
 */
@Verifies("JAPI-115")
final class McpMissingJvmOptionTest {

  @TempDir
  Path directory;

  @Test
  void runtimeRefusalPrecedesTransportAndStorageStartup() throws IOException {
    final Path data = directory.resolve("data");
    // A real unusable audit destination makes bypassed admission fail promptly, not wait for a client.
    final Path blocker = directory.resolve("not-a-directory");
    Files.writeString(blocker, "occupied");
    final var mapper = JsonMapper.builder().build();
    final ObjectNode config = mapper.valueToTree(McpServerConfig.defaults(data));
    config.put("auditLogPath", blocker.resolve("audit.log").toString());
    final Path configuration = directory.resolve("config.json");
    Files.writeString(configuration, mapper.writeValueAsString(config));
    final PrintStream output = System.out;
    final var refusal = new SirixUsageException("SirixDB needs the JVM option --add-modules=jdk.incubator.vector");
    try (final var runtime = mockStatic(RuntimeRequirements.class)) {
      runtime.when(RuntimeRequirements::check).thenThrow(refusal);
      assertSame(refusal, assertThrows(SirixUsageException.class,
          () -> SirixMcpServer.main(new String[] {"--config", configuration.toString()})));
      assertFalse(Files.exists(data), "a refused server creates no database directory");
    } finally {
      System.setOut(output);
    }
  }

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
