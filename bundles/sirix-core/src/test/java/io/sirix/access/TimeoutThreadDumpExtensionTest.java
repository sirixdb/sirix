/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.access;

import java.io.BufferedOutputStream;
import java.io.FileDescriptor;
import java.io.FileOutputStream;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.ReentrantLock;
import org.junit.jupiter.api.Disabled;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.Timeout.ThreadMode;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.api.io.TempDir;
import org.junit.platform.launcher.core.LauncherDiscoveryRequestBuilder;
import org.junit.platform.launcher.core.LauncherFactory;
import org.junit.platform.launcher.listeners.SummaryGeneratingListener;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.platform.engine.discovery.DiscoverySelectors.selectMethod;

/**
 * Executable timeout contract: flush full live diagnostics and halt, even with an uninterruptible
 * test and a blocked shutdown hook. The dump is intentional public diagnostic output; held locks
 * and a deep stack are the independent oracle. The successful sibling must return without a dump.
 */
final class TimeoutThreadDumpExtensionTest {
  @TempDir
  Path directory;

  @Test
  void timeoutPrintsTheLiveStallAndHaltsWithoutRunningShutdownHooks() throws Exception {
    final String output = runChild("blocksDespiteInterrupts", 1);
    assertTrue(output.contains(StalledCase.class.getName() + "#blocksDespiteInterrupts"), output);
    assertTrue(output.contains("\"main\""), "the dump must include other threads");
    final String monitor = output.lines()
                                 .filter(line -> line.startsWith("MONITOR="))
                                 .findFirst()
                                 .orElseThrow()
                                 .substring("MONITOR=".length());
    assertTrue(output.contains("- locked <" + monitor + ">"), output);
    assertTrue(output.contains("java.util.concurrent.locks.ReentrantLock$"), output);
    assertTrue(output.lines().filter(line -> line.contains(".awaitReleaseDeeply(")).count() >= 13,
        "frames beyond ThreadInfo.toString's abbreviated prefix must be printed");
    assertTrue(output.contains("PENDING STDOUT"), "stdout must be flushed before halt");
    assertTrue(output.contains("PENDING STDERR"), "stderr must be flushed before halt");
    assertFalse(output.contains("SHUTDOWN HOOK RAN"), "halt must bypass potentially blocked hooks");
  }

  @Test
  void successfulInvocationReturnsWithoutADump() throws Exception {
    final String output = runChild("completes", 0);
    assertFalse(output.contains("Test timed out:"), output);
  }

  private String runChild(final String method, final int expectedExit) throws Exception {
    final Path output = directory.resolve(method + ".log");
    final List<String> command = List.of(Path.of(System.getProperty("java.home"), "bin", "java").toString(),
        "--enable-preview", "-cp", System.getProperty("java.class.path"), Child.class.getName(), method);
    final Process child = new ProcessBuilder(command).redirectErrorStream(true).redirectOutput(output.toFile()).start();
    try {
      assertTrue(child.waitFor(30, TimeUnit.SECONDS), "timeout diagnostics failed to halt child: " + output);
      assertEquals(expectedExit, child.exitValue(), () -> {
        try {
          return Files.readString(output);
        } catch (final Exception failure) {
          return failure.toString();
        }
      });
      return Files.readString(output);
    } finally {
      child.destroyForcibly();
      child.waitFor(10, TimeUnit.SECONDS);
    }
  }

  public static final class Child {
    public static void main(final String[] arguments) {
      // Leave both streams buffered to prove the timeout boundary flushes them before halt.
      System.setOut(new PrintStream(new BufferedOutputStream(new FileOutputStream(FileDescriptor.out)), false,
          StandardCharsets.UTF_8));
      System.setErr(new PrintStream(new BufferedOutputStream(new FileOutputStream(FileDescriptor.err)), false,
          StandardCharsets.UTF_8));
      if (arguments[0].equals("blocksDespiteInterrupts")) {
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
          System.err.println("SHUTDOWN HOOK RAN");
          System.err.flush();
          StalledCase.awaitReleaseDeeply(0);
        }));
      }
      final SummaryGeneratingListener summary = new SummaryGeneratingListener();
      LauncherFactory.create()
                     .execute(
                         LauncherDiscoveryRequestBuilder.request()
                                                        .selectors(selectMethod(StalledCase.class, arguments[0]))
                                                        .configurationParameter("junit.jupiter.execution.timeout.mode",
                                                            "enabled")
                                                        .configurationParameter("junit.jupiter.conditions.deactivate",
                                                            "org.junit.jupiter.engine.extension.DisabledCondition")
                                                        .build(),
                         summary);
      assertEquals(1, summary.getSummary().getTestsSucceededCount());
    }
  }

  @Disabled("Artificial fixture, executed only in the enclosing test's child JVM")
  @ExtendWith(TimeoutThreadDumpExtension.class)
  static final class StalledCase {
    private static final Object monitor = new Object();
    private static final ReentrantLock lock = new ReentrantLock();
    private static final CountDownLatch release = new CountDownLatch(1);

    @Test
    @Timeout(value = 1, unit = TimeUnit.SECONDS, threadMode = ThreadMode.SEPARATE_THREAD)
    void blocksDespiteInterrupts() {
      System.out.println("\nMONITOR=" + Integer.toHexString(System.identityHashCode(monitor)));
      System.out.print("PENDING STDOUT");
      System.err.print("PENDING STDERR");
      lock.lock();
      try {
        synchronized (monitor) {
          awaitReleaseDeeply(12);
        }
      } finally {
        lock.unlock();
      }
    }

    private static void awaitReleaseDeeply(final int depth) {
      if (depth > 0) {
        awaitReleaseDeeply(depth - 1);
        return;
      }
      while (true) {
        try {
          release.await();
        } catch (final InterruptedException ignored) {
          // Model an engine path that remains parked after JUnit interrupts the test thread.
        }
      }
    }

    @Test
    @Timeout(value = 2, unit = TimeUnit.MINUTES, threadMode = ThreadMode.SEPARATE_THREAD)
    void completes() {
      // Ordinary successful invocation of the same extension.
    }
  }
}
