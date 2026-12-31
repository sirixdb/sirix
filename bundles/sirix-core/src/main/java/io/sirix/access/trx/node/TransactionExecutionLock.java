package io.sirix.access.trx.node;

import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.LockSupport;

/**
 * Orders the changes of one write transaction against its timed commits and its close.
 * {@code spec: TXN-506}
 *
 * <p>
 * One word says which thread holds the lock. The outermost change takes it with one compare-and-set
 * and gives it back with a release store, without a second atomic instruction. That is why nobody
 * is woken: a thread that has to wait looks again after short pauses, so waiting costs only the
 * thread that waits. A thread that waits is announced in a second word, and a change that begins
 * later lets it go first. So a writer that inserts without a break cannot hold up a close.
 * </p>
 *
 * <p>
 * A close ends the lock for good: whoever takes it afterwards gets an
 * {@link IllegalStateException}.
 * </p>
 */
public final class TransactionExecutionLock {

  /** Thread identifiers are positive. */
  private static final long NOBODY = 0L;
  private static final long CLOSED = Long.MIN_VALUE;

  private static final long SHORTEST_PAUSE_NANOS = TimeUnit.MICROSECONDS.toNanos(5);
  private static final long LONGEST_PAUSE_NANOS = TimeUnit.MILLISECONDS.toNanos(1);

  private static final VarHandle HOLDER;
  private static final VarHandle NEXT;

  static {
    try {
      final MethodHandles.Lookup lookup = MethodHandles.lookup();
      HOLDER = lookup.findVarHandle(TransactionExecutionLock.class, "holder", long.class);
      NEXT = lookup.findVarHandle(TransactionExecutionLock.class, "next", long.class);
    } catch (final ReflectiveOperationException e) {
      throw new ExceptionInInitializerError(e);
    }
  }

  /**
   * The identifier of the thread that holds the lock, {@link #NOBODY} or {@link #CLOSED}. It is
   * negative while that thread waits for the input of its change; then a close can take the lock.
   */
  private volatile long holder;

  /** The identifier of the waiting thread whose turn is next, or {@link #NOBODY}. */
  private volatile long next;

  /** How often the holder has taken the lock again. Only the holder reads or writes it. */
  private int nested;

  /** What a close found when it took the lock from a change that waits for its input. */
  private long pausedHolder;
  private int pausedNested;

  /**
   * Takes the lock, and waits for it if another thread holds it.
   *
   * @throws IllegalStateException if the transaction is closed
   */
  public void lock() {
    final long self = Thread.currentThread().threadId();
    // Only this thread writes its own identifier, so an old value of another thread cannot match.
    if ((long) HOLDER.getOpaque(this) == self) {
      nested++;
    } else if (next != NOBODY || !HOLDER.compareAndSet(this, NOBODY, self)) {
      waitForTurn(self);
    }
  }

  /**
   * Takes the lock if that is possible at once.
   *
   * @return whether the calling thread holds the lock now
   */
  public boolean tryLock() {
    final long self = Thread.currentThread().threadId();
    if (holder == self) {
      nested++;
      return true;
    }
    return next == NOBODY && HOLDER.compareAndSet(this, NOBODY, self);
  }

  /**
   * Takes the lock for the end of a phase of the transaction, and waits for a limited time.
   *
   * @param nanos the longest time to wait
   * @return what came of it
   * @throws InterruptedException if the thread is interrupted while it waits
   */
  Admission tryLock(final long nanos) throws InterruptedException {
    return await(nanos, false);
  }

  /**
   * Takes the lock for a close, also from a change that waits for its input. {@link #close()} or
   * {@link #endClose()} has to follow.
   *
   * @param nanos the longest time to wait
   * @return what came of it
   * @throws InterruptedException if the thread is interrupted while it waits
   */
  Admission tryLockToClose(final long nanos) throws InterruptedException {
    return await(nanos, true);
  }

  private Admission await(final long nanos, final boolean toClose) throws InterruptedException {
    if (tryLock()) {
      return Admission.TAKEN;
    }
    final long self = Thread.currentThread().threadId();
    refuseFromItsInput(self);
    final long start = System.nanoTime();
    long pause = SHORTEST_PAUSE_NANOS;
    try {
      while (true) {
        if (toClose && takeFromPaused(self) || takeTurn(self)) {
          return Admission.TAKEN;
        }
        if (holder == CLOSED) {
          return Admission.CLOSED;
        }
        final long left = nanos - (System.nanoTime() - start);
        if (left <= 0) {
          return Admission.TIMED_OUT;
        }
        LockSupport.parkNanos(this, Math.min(pause, left));
        pause = longer(pause);
        if (Thread.interrupted()) {
          throw new InterruptedException();
        }
      }
    } finally {
      NEXT.compareAndSet(this, self, NOBODY);
    }
  }

  /**
   * Gives the lock back once; the last time makes it free. After a close went first inside the change
   * there is nothing to give back.
   */
  public void unlock() {
    if (!isHeldByCurrentThread()) {
      if (holder == CLOSED) {
        return;
      }
      throw new IllegalMonitorStateException("The transaction is not locked by this thread");
    }
    if (nested > 0) {
      nested--;
    } else {
      HOLDER.setRelease(this, NOBODY);
    }
  }

  /**
   * Gives the lock back and takes it again if another thread waits for it, and nothing if not. A long
   * change calls it where it could end as well. What a change calls keeps the lock.
   *
   * @throws IllegalStateException if the transaction was closed meanwhile; then the lock is not held
   */
  void letWaitingGoFirst() {
    if (next != NOBODY && nested == 0) {
      unlock();
      lock();
    }
  }

  /**
   * Lets a close, and nothing else, take the lock while the calling thread waits for the input of its
   * change.
   *
   * @return whether the calling thread held the lock; then {@link #resume()} has to follow
   */
  boolean pause() {
    if (!isHeldByCurrentThread()) {
      return false;
    }
    HOLDER.setRelease(this, -Thread.currentThread().threadId());
    return true;
  }

  /**
   * Goes on with the change after {@link #pause()}, and waits for a close that is under way.
   *
   * @throws IllegalStateException if the transaction was closed meanwhile; then the lock is not held
   */
  void resume() {
    final long self = Thread.currentThread().threadId();
    boolean interrupted = false;
    long pause = SHORTEST_PAUSE_NANOS;
    while (!HOLDER.compareAndSet(this, -self, self)) {
      if (holder == CLOSED) {
        throw new IllegalStateException("Transaction is already closed.");
      }
      LockSupport.parkNanos(this, pause);
      pause = longer(pause);
      interrupted |= Thread.interrupted();
    }
    if (interrupted) {
      Thread.currentThread().interrupt();
    }
  }

  /**
   * Ends a close that has not closed the transaction. A change that waits for its input can go on.
   */
  void endClose() {
    if (pausedHolder == NOBODY) {
      unlock();
      return;
    }
    final long change = pausedHolder;
    pausedHolder = NOBODY;
    nested = pausedNested;
    HOLDER.setRelease(this, change);
  }

  /** Gives the lock back for good, after the transaction was closed. Nobody takes it again. */
  void close() {
    if (!isHeldByCurrentThread() || nested > 0) {
      throw new IllegalMonitorStateException("The transaction is not locked by this close alone");
    }
    holder = CLOSED;
  }

  public boolean isHeldByCurrentThread() {
    return (long) HOLDER.getOpaque(this) == Thread.currentThread().threadId();
  }

  /** Whether a thread waits for the lock and gets it before a change that begins later. */
  public boolean isAwaited() {
    return next != NOBODY;
  }

  public void assertCanClose() {
    if (Math.abs(holder) == Thread.currentThread().threadId()) {
      throw new IllegalStateException("Lifecycle close must run outside transaction execution");
    }
  }

  public ScheduledExecutorService newScheduler(final ThreadFactory factory) {
    return Executors.newSingleThreadScheduledExecutor(factory);
  }

  /**
   * Waits without a limit; an interrupt is kept for the caller, as a change cannot be interrupted.
   */
  private void waitForTurn(final long self) {
    refuseFromItsInput(self);
    boolean interrupted = false;
    long pause = SHORTEST_PAUSE_NANOS;
    try {
      while (!takeTurn(self)) {
        if (holder == CLOSED) {
          throw new IllegalStateException("Transaction is already closed.");
        }
        LockSupport.parkNanos(this, pause);
        pause = longer(pause);
        interrupted |= Thread.interrupted();
      }
    } finally {
      NEXT.compareAndSet(this, self, NOBODY);
      if (interrupted) {
        Thread.currentThread().interrupt();
      }
    }
  }

  /**
   * Announces this thread unless another one is announced, and takes the lock if it is this one's
   * turn.
   */
  private boolean takeTurn(final long self) {
    return (next == self || NEXT.compareAndSet(this, NOBODY, self)) && HOLDER.compareAndSet(this, NOBODY, self);
  }

  /** The change that waits stays as it is; {@link #endClose()} gives it the lock back. */
  private boolean takeFromPaused(final long self) {
    final long change = holder;
    if (change >= NOBODY || change == CLOSED || !HOLDER.compareAndSet(this, change, self)) {
      return false;
    }
    pausedHolder = change;
    pausedNested = nested;
    nested = 0;
    return true;
  }

  /** The input of a change would wait for that change. */
  private void refuseFromItsInput(final long self) {
    if (holder == -self) {
      throw new IllegalStateException("The input of a change cannot change the same transaction");
    }
  }

  private static long longer(final long pause) {
    return Math.min(2 * pause, LONGEST_PAUSE_NANOS);
  }

  /** What came of a limited wait. */
  enum Admission {
    TAKEN,

    TIMED_OUT,

    /** The transaction was closed meanwhile. */
    CLOSED
  }
}
