package io.sirix.access.trx.node;

import io.sirix.spec.Verifies;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Isolated;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** A clean heap, so the bound includes the live caches but no other tests' fixtures. */
@Verifies("MEM-204")
@Isolated
final class OverflowHistoryHeapTest {
  @TempDir
  Path directory;

  @Test
  void manySmallCommitsOfLargeRecordsFitInHeap() throws Exception {
    final Path output = directory.resolve("history.log");
    final List<String> command = List.of(Path.of(System.getProperty("java.home"), "bin", "java").toString(), "-Xmx1g",
        "-XX:+UseSerialGC", "--enable-preview", "--enable-native-access=ALL-UNNAMED",
        "--add-modules=jdk.incubator.vector", "-Dsirix.allocator.maxSize=2048M", "-Djava.io.tmpdir=" + directory, "-cp",
        System.getProperty("java.class.path"), Child.class.getName());
    final Process child = new ProcessBuilder(command).redirectErrorStream(true).redirectOutput(output.toFile()).start();
    try {
      assertTrue(child.waitFor(300, TimeUnit.SECONDS), () -> "History did not finish: " + readOutput(output));
      assertEquals(0, child.exitValue(), () -> readOutput(output));
    } finally {
      child.destroyForcibly();
      child.waitFor(10, TimeUnit.SECONDS);
    }
  }

  private static String readOutput(final Path output) {
    try {
      return Files.readString(output);
    } catch (final IOException e) {
      return e.toString();
    }
  }

  public static final class Child {
    public static void main(final String[] args) throws IOException {
      FullPageWritePropertyTest.runOverflowHeapRegression();
    }
  }
}
