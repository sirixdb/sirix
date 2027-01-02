/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.access.trx.node;

import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Holds every background commit of {@link AfterCommitState#KEEP_OPEN_ASYNC_COMMIT} before its first
 * write, until the test lets it go. What the transaction changes in between belongs to the next
 * commit, so the two run into each other each time and not only on a slow disk.
 *
 * <p>
 * The hook belongs to the process: a test class with this must be isolated.
 */
public final class HeldCommits implements AutoCloseable {

  private static final int LONGEST_WAIT_SECONDS = 60;

  private final Semaphore allowed = new Semaphore(0);
  private final AtomicInteger begun = new AtomicInteger();

  public HeldCommits() {
    AbstractNodeTrxImpl.asyncCommitTestHook = stage -> {
      if ("before-harden".equals(stage)) {
        begun.incrementAndGet();
        try {
          if (!allowed.tryAcquire(LONGEST_WAIT_SECONDS, TimeUnit.SECONDS)) {
            throw new IllegalStateException("The test did not let the commit go.");
          }
        } catch (final InterruptedException e) {
          Thread.currentThread().interrupt();
          throw new IllegalStateException(e);
        }
      }
    };
  }

  /** Lets one commit go. */
  public void letOneGo() {
    allowed.release();
  }

  /** How many commits came to their first write. */
  public int begun() {
    return begun.get();
  }

  @Override
  public void close() {
    AbstractNodeTrxImpl.asyncCommitTestHook = null;
    allowed.release(1 << 20);
  }
}
