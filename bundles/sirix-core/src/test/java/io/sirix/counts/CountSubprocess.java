/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.counts;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Runs a {@code main} class in a clean JVM, so a {@code static final} default resolved from a
 * system property at class initialization (CONF-104's {@code DEFAULT_HASH_TYPE}) is observed
 * exactly as a fresh process sees it. The child prints its verdict on standard output; its standard
 * error goes to a log file beside the fixture.
 */
public final class CountSubprocess {

  private CountSubprocess() {
    throw new AssertionError("no instances");
  }

  /**
   * Runs {@code main} with the extra JVM {@code properties} (each {@code -Dname=value}); returns
   * stdout.
   */
  public static String run(final Path directory, final Class<?> main, final List<String> properties,
      final String... arguments) throws IOException, InterruptedException {
    final String java = Path.of(System.getProperty("java.home"), "bin", "java").toString();
    final List<String> command =
        new ArrayList<>(List.of(java, "-Xmx512m", "--enable-preview", "--enable-native-access=ALL-UNNAMED",
            "--add-modules", "jdk.incubator.vector", "-Dsirix.allocator.maxSize=64M", "-Djava.io.tmpdir=" + directory));
    command.addAll(properties);
    command.addAll(List.of("-cp", System.getProperty("java.class.path"), main.getName()));
    command.addAll(List.of(arguments));
    final Path log = directory.resolve("child-" + System.nanoTime() + ".log");
    final Process process = new ProcessBuilder(command).redirectError(log.toFile()).start();
    final byte[] out = process.getInputStream().readAllBytes();
    assertTrue(process.waitFor(300, TimeUnit.SECONDS), "the child JVM did not finish");
    assertEquals(0, process.exitValue(), () -> "the child JVM failed; its log: " + readQuietly(log) + "\nits output: "
        + new String(out, StandardCharsets.UTF_8));
    return new String(out, StandardCharsets.UTF_8).trim();
  }

  private static String readQuietly(final Path log) {
    try {
      return Files.readString(log);
    } catch (final IOException unreadable) {
      return "<unreadable: " + unreadable + ">";
    }
  }
}
