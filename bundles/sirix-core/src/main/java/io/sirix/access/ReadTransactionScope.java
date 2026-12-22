package io.sirix.access;

import java.util.ArrayList;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Supplier;
import org.jspecify.annotations.Nullable;

/**
 * The node read transactions one query opens, so that a failed query can release them (QRY-802).
 *
 * <p>
 * A resource session records every read transaction begun while the scope is bound. Nothing happens
 * to them unless {@link #release} is called: a scope that is simply dropped leaves its transactions
 * open. State that outlives the query opens its transactions through {@link #outside}. A task the
 * query starts on another thread joins the scope through {@link #carry(Runnable)}; pooled workers
 * that do not join it own their transactions themselves.
 */
public final class ReadTransactionScope {
  private static final ScopedValue<@Nullable ReadTransactionScope> CURRENT = ScopedValue.newInstance();

  /** A session holding transactions begun in a scope. */
  public interface Participant {
    /**
     * Closes the read transactions of {@code scope} this participant still holds. A transaction that
     * fails to close is suppressed on {@code failure} and does not keep the others open.
     */
    void closeReadOnlyTrxs(ReadTransactionScope scope, Throwable failure);
  }

  private final ReentrantLock lock = new ReentrantLock();
  /** Signalled by every task of this scope that finishes. */
  private final Condition taskFinished = lock.newCondition();
  private final Set<Participant> participants = Collections.newSetFromMap(new IdentityHashMap<>(2));
  private int runningTasks;
  private boolean released;

  /** The scope bound to the calling thread, or {@code null}. */
  public static @Nullable ReadTransactionScope current() {
    return CURRENT.isBound()
        ? CURRENT.get()
        : null;
  }

  /** Runs {@code operation} with this scope bound. */
  public void run(final Runnable operation) {
    ScopedValue.where(CURRENT, this).run(Objects.requireNonNull(operation));
  }

  /**
   * Runs {@code operation} in no scope: the transactions it begins belong to a longer-lived holder.
   */
  public static <T> T outside(final Supplier<T> operation) {
    Objects.requireNonNull(operation);
    return current() == null
        ? operation.get()
        : ScopedValue.where(CURRENT, null).call(operation::get);
  }

  /**
   * {@code task}, joined to the calling thread's scope wherever it runs. {@link #release} waits for
   * it once it runs, and it fails with an {@link IllegalStateException} instead of starting
   * afterwards.
   */
  public static <T> Supplier<T> carry(final Supplier<T> task) {
    Objects.requireNonNull(task);
    final ReadTransactionScope scope = current();
    return scope == null
        ? task
        : () -> scope.runTask(task);
  }

  /** {@link #carry(Supplier)} for a task without a result. */
  public static Runnable carry(final Runnable task) {
    Objects.requireNonNull(task);
    final Supplier<@Nullable Void> carried = carry(() -> {
      task.run();
      return null;
    });
    return carried::get;
  }

  private <T> T runTask(final Supplier<T> task) {
    lock.lock();
    try {
      if (released) {
        throw new IllegalStateException("The query this task belongs to has failed");
      }
      runningTasks++;
    } finally {
      lock.unlock();
    }
    try {
      return ScopedValue.where(CURRENT, this).call(task::get);
    } finally {
      lock.lock();
      try {
        runningTasks--;
        taskFinished.signalAll();
      } finally {
        lock.unlock();
      }
    }
  }

  /** Records that {@code participant} holds a transaction begun in this scope. */
  public void enlist(final Participant participant) {
    Objects.requireNonNull(participant);
    lock.lock();
    try {
      participants.add(participant);
    } finally {
      lock.unlock();
    }
  }

  /**
   * Closes every read transaction begun in this scope that is still open. Waits first for the running
   * tasks of the scope, which may be using one.
   *
   * @param failure what ended the query; a failure to close a transaction is suppressed on it
   */
  public void release(final Throwable failure) {
    Objects.requireNonNull(failure);
    final List<Participant> holders;
    lock.lock();
    try {
      released = true;
      while (runningTasks > 0) {
        // Uninterruptible: a transaction a running task still reads through must not be closed under
        // it. An interrupt that arrives meanwhile is handed back to the caller once the wait ends.
        taskFinished.awaitUninterruptibly();
      }
      holders = new ArrayList<>(participants);
    } finally {
      lock.unlock();
    }
    for (final Participant holder : holders) {
      holder.closeReadOnlyTrxs(this, failure);
    }
  }
}
