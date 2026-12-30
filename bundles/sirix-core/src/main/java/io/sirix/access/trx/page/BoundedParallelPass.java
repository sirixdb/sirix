/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.access.trx.page;

import io.sirix.exception.SirixIOException;
import org.jspecify.annotations.Nullable;

import java.util.List;
import java.util.concurrent.Executor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.LockSupport;
import java.util.function.Consumer;

import static java.util.Objects.requireNonNull;

/**
 * One pass over a list that the calling thread shares with helpers from a pool, for a commit that
 * must not depend on them. {@code spec: TXN-707} clause 6
 *
 * <p>
 * A parallel stream waits for every task it has split off. A pool thread that dies under memory
 * pressure takes its task along, and the terminal operation then waits forever. Here the threads
 * take one element after the other, the calling thread included, so an element that no thread has
 * taken is always taken by the caller, and the caller waits only for helpers that are inside the
 * pass. A stream also reports a failure while its other tasks still run; this pass reports the
 * first failure after every helper has left.
 *
 * @param <T> the type of the elements
 */
final class BoundedParallelPass<T> implements Runnable {

  /** Set in {@link #helpers} once no further helper may enter. */
  private static final int CLOSED = Integer.MIN_VALUE;

  private final Consumer<? super T> action;

  private final int size;

  private final Thread caller = Thread.currentThread();

  /** Let go of at the end: a pool may keep a helper that it never ran. */
  private volatile @Nullable List<? extends T> elements;

  private final AtomicInteger next = new AtomicInteger();

  /** The number of helpers inside the pass, and {@link #CLOSED}. */
  private final AtomicInteger helpers = new AtomicInteger();

  private final AtomicReference<@Nullable Throwable> firstFailure = new AtomicReference<>();

  /**
   * @param elements the elements, which must be readable by several threads at their indexes
   * @param action called once for each element, by any of the threads
   */
  BoundedParallelPass(final List<? extends T> elements, final Consumer<? super T> action) {
    this.elements = requireNonNull(elements, "elements");
    this.action = requireNonNull(action, "action");
    this.size = elements.size();
  }

  /**
   * Runs the pass. Called once, by the thread that made it.
   *
   * @param pool runs the helpers; whatever it does with them, the pass ends
   * @param maxHelpers how many threads of the pool may take part
   * @throws SirixIOException if a helper is inside the pass and none has left it for the stall time;
   *         {@link #isQuiescent()} then tells when all have left
   */
  // An Error of a helper or of the pool ends the pass like an exception; it is rethrown unwrapped.
  @SuppressWarnings("java:S1181")
  void run(final Executor pool, final int maxHelpers) {
    final int wanted = Math.min(maxHelpers, size - 1);
    try {
      for (int helper = 0; helper < wanted; helper++) {
        pool.execute(this);
      }
    } catch (final RuntimeException | Error _) {
      // The pool takes no more helpers: this thread does what they would have done.
    }
    takeElements(requireNonNull(elements));
    helpers.getAndAdd(CLOSED);
    awaitHelpers();
    elements = null;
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

  /** One helper. */
  @Override
  public void run() {
    int inside = helpers.get();
    while (inside >= 0) {
      if (helpers.compareAndSet(inside, inside + 1)) {
        try {
          takeElements(requireNonNull(elements));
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
  private void takeElements(final List<? extends T> source) {
    try {
      while (firstFailure.get() == null) {
        final int index = next.getAndIncrement();
        if (index >= size) {
          return;
        }
        action.accept(source.get(index));
      }
    } catch (final Throwable failure) {
      firstFailure.compareAndSet(null, failure);
    }
  }

  /**
   * Every element is taken: each helper inside has at most one left, so progress is one that leaves.
   */
  private void awaitHelpers() {
    int inside = helpersInside();
    if (inside == 0) {
      return;
    }
    final long stallNanos = CommitStallTime.nanos();
    final long lookNanos = CommitStallTime.lookNanos(stallNanos);
    long progressNanos = System.nanoTime();
    boolean interrupted = false;
    try {
      while (inside != 0) {
        LockSupport.parkNanos(this, lookNanos);
        interrupted |= Thread.interrupted();
        final int now = helpersInside();
        if (now != inside) {
          inside = now;
          progressNanos = System.nanoTime();
        } else if (System.nanoTime() - progressNanos >= stallNanos) {
          throw new SirixIOException(inside + " threads of a parallel pass made no progress for "
              + TimeUnit.NANOSECONDS.toMillis(stallNanos) + " ms", firstFailure.get());
        }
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
