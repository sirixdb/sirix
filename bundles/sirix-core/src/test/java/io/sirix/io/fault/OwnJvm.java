/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.io.fault;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;

/** Runs a test program in its own JVM, because it damages what the threads of a process share. */
public final class OwnJvm {

  private OwnJvm() {
    throw new AssertionError("static utility");
  }

  /**
   * The command that starts a program on the class path of the running test.
   *
   * @param main the class with the main method
   * @param options options of the JVM beside those that the product needs
   * @param arguments arguments of the program
   * @return a builder whose error stream goes to its output
   */
  public static ProcessBuilder command(final Class<?> main, final List<String> options, final String... arguments) {
    final List<String> command =
        new ArrayList<>(List.of(Path.of(System.getProperty("java.home"), "bin", "java").toString(), "-Xmx1g", "-ea",
            "--enable-preview", "--enable-native-access=ALL-UNNAMED", "--add-modules", "jdk.incubator.vector",
            "--add-opens", "java.base/sun.nio.ch=ALL-UNNAMED", "--add-opens", "java.base/java.nio=ALL-UNNAMED",
            "--add-opens", "java.base/java.util.concurrent=ALL-UNNAMED"));
    command.addAll(options);
    command.addAll(List.of("-cp", System.getProperty("java.class.path"), main.getName()));
    command.addAll(List.of(arguments));
    return new ProcessBuilder(command).redirectErrorStream(true);
  }

  /**
   * Runs a program to its end.
   *
   * @param directory where its output is kept
   * @param seconds how long it may take
   * @param command the command, see {@link #command}
   * @return what it printed
   * @throws IOException if it cannot be started
   * @throws InterruptedException if the wait is interrupted
   */
  public static String run(final Path directory, final long seconds, final ProcessBuilder command)
      throws IOException, InterruptedException {
    final Path output = directory.resolve("output.log");
    final Process child = command.redirectOutput(output.toFile()).start();
    try {
      if (!child.waitFor(seconds, TimeUnit.SECONDS)) {
        throw new AssertionError("the program hangs: " + Files.readString(output));
      }
      if (child.exitValue() != 0) {
        throw new AssertionError("exit code " + child.exitValue() + ": " + Files.readString(output));
      }
      return Files.readString(output);
    } finally {
      child.destroyForcibly();
      child.waitFor(10, TimeUnit.SECONDS);
    }
  }
}
