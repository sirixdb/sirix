/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.access;

import java.lang.management.LockInfo;
import java.lang.management.ManagementFactory;
import java.lang.management.MonitorInfo;
import java.lang.management.ThreadInfo;
import org.junit.jupiter.api.extension.ExtensionContext;
import org.junit.jupiter.api.extension.PreInterruptCallback;
import org.junit.jupiter.api.extension.PreInterruptContext;

/**
 * Prints the live stall before JUnit interrupts a timed-out test. Same-thread timeouts cannot
 * report an interrupt-ignoring engine stall until the method returns; use SEPARATE_THREAD and
 * collect evidence and halt the process rather than waiting for test completion. The executable
 * regression in {@link TimeoutThreadDumpExtensionTest} holds both kinds of lock while ignoring
 * interruption.
 */
public final class TimeoutThreadDumpExtension implements PreInterruptCallback {
  @Override
  public void beforeThreadInterrupt(final PreInterruptContext interruptContext, final ExtensionContext context) {
    final StringBuilder dump = new StringBuilder();
    dump.append("Test timed out: ")
        .append(context.getRequiredTestClass().getName())
        .append('#')
        .append(context.getRequiredTestMethod().getName())
        .append(" [")
        .append(context.getDisplayName())
        .append("]\n");
    for (final ThreadInfo thread : ManagementFactory.getThreadMXBean().dumpAllThreads(true, true)) {
      dump.append('\n')
          .append('"')
          .append(thread.getThreadName())
          .append("\" Id=")
          .append(thread.getThreadId())
          .append(' ')
          .append(thread.getThreadState());
      if (thread.getLockInfo() != null) {
        dump.append(" on ").append(thread.getLockInfo());
      }
      if (thread.getLockOwnerName() != null) {
        dump.append(" owned by \"").append(thread.getLockOwnerName()).append("\" Id=").append(thread.getLockOwnerId());
      }
      dump.append('\n');
      // ThreadInfo.toString() truncates the stack; every frame is needed to diagnose the stall.
      final StackTraceElement[] frames = thread.getStackTrace();
      final MonitorInfo[] monitors = thread.getLockedMonitors();
      for (int depth = 0; depth < frames.length; depth++) {
        dump.append("\tat ").append(frames[depth]).append('\n');
        for (final MonitorInfo monitor : monitors) {
          if (monitor.getLockedStackDepth() == depth) {
            dump.append("\t- locked ");
            appendLock(dump, monitor);
          }
        }
      }
      for (final MonitorInfo monitor : monitors) {
        if (monitor.getLockedStackDepth() < 0) {
          dump.append("\t- locked (no stack frame) ");
          appendLock(dump, monitor);
        }
      }
      final LockInfo[] synchronizers = thread.getLockedSynchronizers();
      dump.append("\tLocked ownable synchronizers: ").append(synchronizers.length).append('\n');
      for (final LockInfo synchronizer : synchronizers) {
        dump.append("\t- locked ");
        appendLock(dump, synchronizer);
      }
    }
    System.err.print(dump);
    System.out.flush();
    System.err.flush();
    // Interrupts and shutdown hooks can park on the same product locks as the timed-out test.
    Runtime.getRuntime().halt(1);
  }

  private static void appendLock(final StringBuilder dump, final LockInfo lock) {
    dump.append('<')
        .append(Integer.toHexString(lock.getIdentityHashCode()))
        .append("> (a ")
        .append(lock.getClassName())
        .append(")\n");
  }
}
