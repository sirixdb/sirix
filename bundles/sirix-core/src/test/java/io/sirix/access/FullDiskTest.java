/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.access;

import io.sirix.io.fault.FaultedStore;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.condition.EnabledOnOs;
import org.junit.jupiter.api.condition.OS;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

/**
 * The program of issue 1695 against a disk that is really full ({@code spec: TXN-706}): one process
 * commits until the kernel answers {@code ENOSPC}, space is freed, and a new process opens the
 * store.
 *
 * <p>
 * The disk is a {@code tmpfs} of 16 MiB in a mount namespace of its own, which ends with the
 * processes. A machine that lets no user create one skips the test.
 */
@EnabledOnOs(OS.LINUX)
@Timeout(300)
@Verifies("TXN-706")
final class FullDiskTest {

  private static final String MOUNT = "mount -t tmpfs -o size=16m tmpfs \"$0\"";

  private static final Pattern RESULT =
      Pattern.compile("returned (\\d+) (failed|unknown|none)\\s+reopened (\\d+)\\s*", Pattern.DOTALL);

  private Path work;

  @BeforeEach
  void setUp() throws IOException, InterruptedException {
    work = Files.createTempDirectory("sirix-full-disk");
    Files.createDirectory(work.resolve("disk"));
    assumeTrue(run(MOUNT).exit() == 0, "this machine lets no user mount a tmpfs");
  }

  @AfterEach
  void tearDown() throws IOException {
    FaultedStore.deleteRecursive(work);
  }

  @ParameterizedTest
  @CsvSource({"FILE_CHANNEL, appends", "MEMORY_MAPPED, appends", "FILE_CHANNEL, index", "MEMORY_MAPPED, index"})
  void everyRevisionWhoseCommitReturnedIsThereAfterTheDiskWasFull(final String storage, final String program)
      throws IOException, InterruptedException {
    final String java = "\"" + Path.of(System.getProperty("java.home"), "bin", "java")
        + "\" -Xmx512m --enable-preview --enable-native-access=ALL-UNNAMED --add-modules jdk.incubator.vector"
        + " --add-opens java.base/sun.nio.ch=ALL-UNNAMED --add-opens java.base/java.nio=ALL-UNNAMED"
        + " -Dsirix.allocator.maxSize=64M -cp \"$1\" " + FullDiskMain.class.getName();
    final Output output =
        run(MOUNT + " && " + java + " fill \"$0\" " + storage + " " + program + " && " + java + " check \"$0\"",
            System.getProperty("java.class.path"));
    final Matcher result = RESULT.matcher(output.text());
    assertTrue(output.exit() == 0 && result.matches(), output::toString);
    final int returned = Integer.parseInt(result.group(1));
    final int reopened = Integer.parseInt(result.group(3));
    assertNotEquals("none", result.group(2), () -> "the disk was never full: " + output);
    assertTrue(!program.equals("appends") || returned > 2, () -> "no commit before the full disk: " + output);
    if (reopened != returned + 1 || !result.group(2).equals("unknown")) {
      assertEquals(returned, reopened, output::toString);
    }
  }

  private record Output(int exit, String text, String errors) {
  }

  /**
   * Runs a shell command in new mount and user namespaces with the disk's directory as {@code $0}.
   */
  private Output run(final String command, final String... arguments) throws IOException, InterruptedException {
    final Path errors = work.resolve("errors");
    final List<String> line = new ArrayList<>(
        List.of("unshare", "--map-root-user", "--mount", "sh", "-c", command, work.resolve("disk").toString()));
    line.addAll(List.of(arguments));
    final Process process;
    try {
      process = new ProcessBuilder(line).redirectError(errors.toFile()).start();
    } catch (final IOException missing) {
      return new Output(-1, "", missing.toString());
    }
    final String text = new String(process.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
    return new Output(process.waitFor(), text, Files.readString(errors));
  }
}
