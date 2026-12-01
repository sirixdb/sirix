/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.access;

import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.ReentrantLock;
import org.junit.jupiter.api.Disabled;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.Timeout.ThreadMode;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.platform.launcher.core.LauncherDiscoveryRequestBuilder;
import org.junit.platform.launcher.core.LauncherFactory;
import org.junit.platform.launcher.listeners.SummaryGeneratingListener;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.platform.engine.discovery.DiscoverySelectors.selectMethod;

/**
 * Timeout diagnostics contract: report failure while an interrupt-ignoring test is still blocked,
 * with its name, all stack frames, owned monitors and synchronizers in the emitted dump. This
 * executes Jupiter; the oracle is the deliberately held locks and blocked fixture, not source text.
 */
final class TimeoutThreadDumpExtensionTest {
  @Test
  void timeoutPrintsTheLiveStallAndFailsWithoutWaitingForTheTestToReturn() throws Exception {
    final SummaryGeneratingListener summary = new SummaryGeneratingListener();
    final String callerName = Thread.currentThread().getName();
    try {
      assertTimeoutPreemptively(Duration.ofSeconds(10),
          () -> LauncherFactory.create()
                               .execute(
                                   LauncherDiscoveryRequestBuilder.request()
                                                                  .selectors(selectMethod(StalledCase.class,
                                                                      "blocksDespiteInterrupts"))
                                                                  .configurationParameter(
                                                                      "junit.jupiter.execution.timeout.mode", "enabled")
                                                                  .configurationParameter(
                                                                      "junit.jupiter.conditions.deactivate",
                                                                      "org.junit.jupiter.engine.extension.DisabledCondition")
                                                                  .build(),
                                   summary));

      assertEquals(1, summary.getSummary().getTestsFailedCount());
      assertInstanceOf(TimeoutException.class, summary.getSummary().getFailures().getFirst().getException());
      assertEquals(0, StalledCase.entered.getCount(), "the fixture must have reached the stall");
      assertEquals(1, StalledCase.finished.getCount(), "failure must be reported while the stall is live");
      assertNotNull(StalledCase.worker.get());
      assertTrue(StalledCase.worker.get().isAlive());
      final String dump = StalledCase.bytes.toString(StandardCharsets.UTF_8);
      assertTrue(dump.contains(StalledCase.class.getName() + "#blocksDespiteInterrupts"), dump);
      assertTrue(dump.contains("\"" + StalledCase.worker.get().getName() + "\""), dump);
      assertTrue(dump.contains("\"" + callerName + "\""), "the dump must include other threads");
      assertTrue(dump.contains("- locked <" + Integer.toHexString(System.identityHashCode(StalledCase.monitor)) + ">"),
          dump);
      assertTrue(dump.contains("java.util.concurrent.locks.ReentrantLock$"), dump);
      assertTrue(dump.lines().filter(line -> line.contains(".awaitReleaseDeeply(")).count() >= 13,
          "stack frames beyond ThreadInfo.toString's abbreviated prefix must be printed");
    } finally {
      StalledCase.release.countDown();
      assertTrue(StalledCase.finished.await(5, TimeUnit.SECONDS));
      StalledCase.worker.get().join(5000);
      assertFalse(StalledCase.worker.get().isAlive(), "the regression fixture must not leak its worker");
    }

    StalledCase.bytes.reset();
    final SummaryGeneratingListener success = new SummaryGeneratingListener();
    LauncherFactory.create()
                   .execute(
                       LauncherDiscoveryRequestBuilder.request()
                                                      .selectors(selectMethod(StalledCase.class, "completes"))
                                                      .configurationParameter("junit.jupiter.conditions.deactivate",
                                                          "org.junit.jupiter.engine.extension.DisabledCondition")
                                                      .build(),
                       success);
    assertEquals(1, success.getSummary().getTestsSucceededCount());
    assertEquals("", StalledCase.bytes.toString(StandardCharsets.UTF_8), "successful tests need no dump");
  }

  // Both launcher requests enable this artificial fixture; it is not a standalone suite test.
  @Disabled("Artificial timeout fixture, executed and asserted by the enclosing launcher test")
  static final class StalledCase {
    private static final ByteArrayOutputStream bytes = new ByteArrayOutputStream();
    private static final Object monitor = new Object();
    private static final ReentrantLock lock = new ReentrantLock();
    private static final CountDownLatch entered = new CountDownLatch(1);
    private static final CountDownLatch release = new CountDownLatch(1);
    private static final CountDownLatch finished = new CountDownLatch(1);
    private static final AtomicReference<Thread> worker = new AtomicReference<>();

    @RegisterExtension
    static final TimeoutThreadDumpExtension diagnostics =
        new TimeoutThreadDumpExtension(new PrintStream(bytes, true, StandardCharsets.UTF_8));

    @Test
    @Timeout(value = 1, unit = TimeUnit.SECONDS, threadMode = ThreadMode.SEPARATE_THREAD)
    void blocksDespiteInterrupts() {
      worker.set(Thread.currentThread());
      lock.lock();
      try {
        synchronized (monitor) {
          entered.countDown();
          awaitReleaseDeeply(12);
        }
      } finally {
        lock.unlock();
        finished.countDown();
      }
    }

    private void awaitReleaseDeeply(final int depth) {
      if (depth > 0) {
        awaitReleaseDeeply(depth - 1);
        return;
      }
      boolean released = false;
      while (!released) {
        try {
          release.await();
          released = true;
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
