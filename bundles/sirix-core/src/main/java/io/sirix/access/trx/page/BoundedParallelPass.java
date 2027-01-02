/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.access.trx.page;

import io.sirix.exception.SirixIOException;
import org.jspecify.annotations.Nullable;

import java.util.concurrent.Executor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.LockSupport;
import java.util.function.IntConsumer;

import static java.util.Objects.requireNonNull;

/**
 * One pass over the numbers below a size that the calling thread shares with helpers from a pool,
 * for a commit or a flush that must not depend on them. {@code spec: TXN-707} clause 6,
 * {@code TXN-708}
 *
 * <p>
 * A parallel stream waits for every task it has split off. A pool thread that dies under memory
 * pressure takes its task along, and the terminal operation then waits forever. Here the threads
 * take one element after the other, the calling thread included, so an element that no thread has
 * taken is always taken by the caller, and the caller waits only for helpers that are inside the
 * pass. A stream also reports a failure while its other tasks still run; this pass reports the
 * first failure after every helper has left.
 *
 * <p>
 * The thread that makes the pass either calls {@link #run()} or, to do something else while the
 * helpers begin, {@link #start} and then {@link #finish} or {@link #abandon}.
 */
public final class BoundedParallelPass implements Runnable {

  /** Set in {@link #helpers} once no further helper may enter. */
  private static final int CLOSED = Integer.MIN_VALUE;

  private final int size;

  private final Thread caller = Thread.currentThread();

  /** Let go of at the end: a pool may keep a helper that it never ran. */
  private volatile @Nullable IntConsumer action;

  private final AtomicInteger next = new AtomicInteger();

  /** The number of helpers inside the pass, and {@link #CLOSED}. */
  private final AtomicInteger helpers = new AtomicInteger();

  private final AtomicReference<@Nullable Throwable> firstFailure = new AtomicReference<>();

  /**
   * @param size the number of elements
   * @param action called once for each number from 0 to below {@code size}, by any of the threads
   */
  public BoundedParallelPass(final int size, final IntConsumer action) {
    if (size < 0) {
      throw new IllegalArgumentException("size must not be negative: " + size);
    }
    this.size = size;
    this.action = requireNonNull(action, "action");
  }

  /**
   * Runs the pass. Called once, by the thread that made it.
   *
   * @param pool runs the helpers; whatever it does with them, the pass ends
   * @param maxHelpers how many threads of the pool may take part
   * @throws SirixIOException as {@link #finish}, after the stall time of a commit
   */
  public void run(final Executor pool, final int maxHelpers) {
    start(pool, Math.min(maxHelpers, size - 1));
    finish(CommitStallTime.nanos());
  }

  /**
   * Lets helpers begin. Called at most once, by the thread that made the pass.
   *
   * @param pool runs the helpers; whatever it does with them, the pass ends
   * @param maxHelpers how many threads of the pool may take part
   */
  // An Error of the pool must not end the pass: its helpers may be inside.
  @SuppressWarnings("java:S1181")
  void start(final Executor pool, final int maxHelpers) {
    final int wanted = Math.min(maxHelpers, size);
    try {
      for (int helper = 0; helper < wanted; helper++) {
        pool.execute(this);
      }
    } catch (final RuntimeException | Error _) {
      // The pool takes no more helpers: the caller does what they would have done.
    }
  }

  /**
   * Does what no helper has taken, and waits for the helpers that are inside. Called at most once, by
   * the thread that made the pass.
   *
   * @param stallNanos how long the helpers inside may take without one of them leaving
   * @throws SirixIOException if they took longer; {@link #isQuiescent()} then tells when all have
   *         left
   */
  void finish(final long stallNanos) {
    takeElements(requireNonNull(action));
    closeAndAwaitHelpers(stallNanos);
    final Throwable failure = firstFailure.get();
    if (failure instanceof final RuntimeException exception) {
      throw exception;
    }
    if (failure instanceof final Error error) {
      throw error;
    }
    if (failure != null) {
      throw new SirixIOException(failure);
    }
  }

  /**
   * Ends a pass whose result nobody needs any more: no further element is taken. It reports no
   * failure of an element. Without an effect after {@link #finish}.
   *
   * @param stallNanos as for {@link #finish}
   * @throws SirixIOException as {@link #finish}, for helpers that do not leave
   */
  void abandon(final long stallNanos) {
    if (helpers.get() >= 0) {
      next.set(size);
      closeAndAwaitHelpers(stallNanos);
    }
  }

  private void closeAndAwaitHelpers(final long stallNanos) {
    helpers.getAndAdd(CLOSED);
    awaitHelpers(stallNanos);
    action = null;
  }

  /** One helper. */
  @Override
  public void run() {
    int inside = helpers.get();
    while (inside >= 0) {
      if (helpers.compareAndSet(inside, inside + 1)) {
        try {
          takeElements(requireNonNull(action));
        } finally {
          helpers.getAndDecrement();
          LockSupport.unpark(caller);
        }
        return;
      }
      inside = helpers.get();
    }
  }

  // Whatever the action throws is the failure of the pass.
  @SuppressWarnings("java:S1181")
  private void takeElements(final IntConsumer taken) {
    try {
      while (firstFailure.get() == null) {
        final int index = next.getAndIncrement();
        if (index >= size) {
          return;
        }
        taken.accept(index);
      }
    } catch (final Throwable failure) {
      firstFailure.compareAndSet(null, failure);
    }
  }

  /**
   * Every element is taken: each helper inside has at most one left, so progress is one that leaves.
   * Each of them wakes the caller, which therefore sleeps up to the end of the stall time.
   */
  private void awaitHelpers(final long stallNanos) {
    int inside = helpersInside();
    if (inside == 0) {
      return;
    }
    long progressNanos = System.nanoTime();
    long remainingNanos = stallNanos;
    boolean interrupted = false;
    try {
      while (inside != 0) {
        if (remainingNanos <= 0L) {
          throw new SirixIOException(inside + " threads of a parallel pass made no progress for "
              + TimeUnit.NANOSECONDS.toMillis(stallNanos) + " ms", firstFailure.get());
        }
        LockSupport.parkNanos(this, remainingNanos);
        interrupted |= Thread.interrupted();
        final int now = helpersInside();
        final long wokenNanos = System.nanoTime();
        if (now != inside) {
          inside = now;
          progressNanos = wokenNanos;
        }
        remainingNanos = stallNanos - (wokenNanos - progressNanos);
      }
    } finally {
      if (interrupted) {
        caller.interrupt();
      }
    }
  }

  private int helpersInside() {
    return helpers.get() & ~CLOSED;
  }

  /** Whether no helper is inside the pass and none can enter it. */
  boolean isQuiescent() {
    return helpers.get() == CLOSED;
  }
}
