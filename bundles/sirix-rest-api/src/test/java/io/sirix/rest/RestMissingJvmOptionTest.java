package io.sirix.rest;

import io.sirix.spec.Verifies;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** JAPI-115: a server without the vector module ends at once and names the option. */
@Tag("offline")
@Verifies("JAPI-115")
final class RestMissingJvmOptionTest {

  @TempDir
  Path directory;

  @Test
  void theServerNamesTheOptionInsteadOfListening() throws Exception {
    final Path output = directory.resolve("output");
    final Path configuration = directory.resolve("conf.json");
    Files.writeString(configuration, "{\"use.http\": true, \"port\": 0, \"auth.mode\": \"none\"}");
    final ProcessBuilder builder =
        new ProcessBuilder(List.of(Path.of(System.getProperty("java.home"), "bin", "java").toString(), "-Xmx256m",
            "-Duser.home=" + directory, "-cp", System.getProperty("java.class.path"),
            "io.vertx.launcher.application.VertxApplication", "io.sirix.rest.SirixVerticle", "-conf",
            configuration.toString()));
    builder.directory(directory.toFile());
    builder.environment().remove("JDK_JAVA_OPTIONS");
    builder.redirectErrorStream(true).redirectOutput(output.toFile());
    final Process process = builder.start();
    try {
      assertTrue(process.waitFor(60, TimeUnit.SECONDS), () -> "the server still runs");
      final String text = Files.readString(output);
      assertNotEquals(0, process.exitValue(), text);
      assertTrue(text.contains("SirixDB needs the JVM option --add-modules=jdk.incubator.vector"), text);
    } finally {
      process.destroyForcibly().waitFor();
    }
  }
}
