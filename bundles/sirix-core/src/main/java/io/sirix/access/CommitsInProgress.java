package io.sirix.access;

import org.jspecify.annotations.Nullable;

import java.util.concurrent.atomic.AtomicIntegerArray;
import java.util.concurrent.locks.LockSupport;
import java.util.function.BooleanSupplier;

/**
 * The commits of one database that are on their way to their syncs or in them (TXN-617). A commit
 * announces itself and never waits. The database's derived maintainer waits for the commits that
 * were announced before it asked, and for no later one, so back-to-back commits cannot starve it.
 *
 * <p>
 * Commits are counted in two phases. A wait closes the current phase, which sends every later
 * commit to the other one, and then waits for the closed phase to run empty.
 */
public final class CommitsInProgress {
  private final AtomicIntegerArray announced = new AtomicIntegerArray(2);
  private volatile int openPhase;
  private volatile @Nullable Thread waiter;

  /**
   * Announces a commit.
   *
   * @return the phase to pass to {@link #release(int)}
   */
  public int announce() {
    final int phase = openPhase;
    announced.incrementAndGet(phase);
    return phase;
  }

  /**
   * Ends a commit, whatever its outcome.
   *
   * @param phase what {@link #announce()} returned for this commit
   */
  public void release(final int phase) {
    if (announced.decrementAndGet(phase) == 0) {
      final Thread waiting = waiter;
      if (waiting != null) {
        LockSupport.unpark(waiting);
      }
    }
  }

  /**
   * Waits until every commit announced before this call has been released. One thread at a time may
   * wait.
   *
   * @param abandoned ends the wait early when it answers {@code true}; whoever changes its answer
   *        unparks the waiting thread
   */
  public void awaitAnnounced(final BooleanSupplier abandoned) {
    waiter = Thread.currentThread();
    try {
      final int phase = openPhase;
      // The other phase still holds commits if the previous wait was abandoned, or if a commit read the
      // open phase just before that wait closed it. It takes new commits once those have ended: a
      // phase that is waited for must not be open.
      if (awaitEmpty(phase ^ 1, abandoned)) {
        openPhase = phase ^ 1;
        awaitEmpty(phase, abandoned);
      }
    } finally {
      waiter = null;
    }
  }

  /** @return whether the phase ran empty; otherwise the wait was abandoned */
  private boolean awaitEmpty(final int phase, final BooleanSupplier abandoned) {
    while (announced.get(phase) != 0) {
      if (abandoned.getAsBoolean()) {
        return false;
      }
      LockSupport.park(this);
    }
    return true;
  }
}
