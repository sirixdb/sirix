package io.sirix.access;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;
import org.jspecify.annotations.Nullable;

/**
 * The node read transactions one query opens, so that a failed query can release them (QRY-802).
 *
 * <p>
 * A resource session records every read transaction begun while the scope is bound. Nothing happens
 * to them unless {@link #release} is called: a scope that is simply dropped leaves its transactions
 * open. State that outlives the query opens its transactions through {@link #outside}. A task the
 * query starts on another thread joins the scope through {@link #carry}; pooled workers that do not
 * join it own their transactions themselves.
 *
 * <p>
 * Nobody waits for such a task longer than the scope's bound (QRY-806). A task that outlasts it
 * keeps every transaction of the query, and the last one to end closes them.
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

  /** One read on another thread, which this scope waits for once it runs. */
  private final class Task<T> implements Supplier<T>, Runnable {
    private final String purpose;
    private final int revision;
    private final ResourceConfiguration resource;
    private final Supplier<T> read;

    Task(final String purpose, final int revision, final ResourceConfiguration resource, final Supplier<T> read) {
      this.purpose = Objects.requireNonNull(purpose);
      this.revision = revision;
      this.resource = Objects.requireNonNull(resource);
      this.read = read;
    }

    @Override
    public T get() {
      begin(this);
      try {
        return ScopedValue.where(CURRENT, ReadTransactionScope.this).call(read::get);
      } finally {
        end(this);
      }
    }

    @Override
    public void run() {
      get();
    }

    @Override
    public String toString() {
      return purpose + " of revision " + revision + " of resource '" + resource.getName() + "'";
    }
  }

  private final long boundNanos;
  private final Set<Participant> participants = Collections.newSetFromMap(new IdentityHashMap<>(2));
  /** The tasks that run, and the last one also while it closes what the query opened. */
  private final Set<Task<?>> running = Collections.newSetFromMap(new IdentityHashMap<>(8));
  /** Why the query ended, once {@link #release} has begun. */
  private @Nullable Throwable failure;
  /** Whether a wait for the tasks has reached the bound. */
  private boolean expired;
  /** Whether {@link #release} left the closing to the last running task. */
  private boolean leftToTasks;

  /**
   * @param bound the longest time anybody waits for the tasks of the query, not negative
   */
  public ReadTransactionScope(final Duration bound) {
    if (bound.isNegative()) {
      throw new IllegalArgumentException("bound must not be negative: " + bound);
    }
    boundNanos = bound.toNanos();
  }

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
   * {@code read}, joined to the calling thread's scope wherever it runs. {@link #release} waits for
   * it once it runs, and it fails with an {@link IllegalStateException} instead of starting
   * afterwards.
   *
   * @param purpose what the read is for, as a user should read it
   * @param revision the revision it reads
   * @param resource the resource it reads
   */
  public static <T> Supplier<T> carry(final String purpose, final int revision, final ResourceConfiguration resource,
      final Supplier<T> read) {
    Objects.requireNonNull(read);
    final ReadTransactionScope scope = current();
    return scope == null
        ? read
        : scope.new Task<>(purpose, revision, resource, read);
  }

  /** {@link #carry(String, int, ResourceConfiguration, Supplier)} for a read without a result. */
  public static Runnable carry(final String purpose, final int revision, final ResourceConfiguration resource,
      final Runnable read) {
    Objects.requireNonNull(read);
    final ReadTransactionScope scope = current();
    return scope == null
        ? read
        : scope.new Task<>(purpose, revision, resource, () -> {
          read.run();
          return null;
        });
  }

  @SuppressWarnings("java:S3398") // changes the state of the scope under its monitor, not that of the task
  private synchronized void begin(final Task<?> task) {
    if (failure != null) {
      throw new IllegalStateException("The query this task belongs to has failed");
    }
    running.add(task);
  }

  @SuppressWarnings("java:S3398") // changes the state of the scope under its monitor, not that of the task
  private void end(final Task<?> task) {
    final Throwable ended;
    synchronized (this) {
      if (!leftToTasks || running.size() > 1) {
        remove(task);
        return;
      }
      ended = failure;
    }
    // The task stays in the set until everything is closed, so that no wait ends before that.
    try {
      closeTransactions(ended);
    } finally {
      remove(task);
    }
  }

  private synchronized void remove(final Task<?> task) {
    running.remove(task);
    if (running.isEmpty()) {
      expired = false;
      notifyAll();
    }
  }

  /**
   * How long a wait for tasks of this scope may last: nothing once one wait has reached the bound,
   * until the tasks it waited for have ended.
   */
  public synchronized long remainingWaitNanos() {
    return expired
        ? 0
        : boundNanos;
  }

  /** Records that a wait of {@link #remainingWaitNanos()} ended with a task still running. */
  public synchronized void waitExpired() {
    expired = !running.isEmpty();
  }

  /** Records that {@code participant} holds a transaction begun in this scope. */
  public synchronized void enlist(final Participant participant) {
    participants.add(Objects.requireNonNull(participant));
  }

  /**
   * Closes every read transaction begun in this scope that is still open. Waits first for the running
   * tasks of the scope, which may be using one, but not beyond the bound. If a task still runs then,
   * nothing is closed yet: the last of them closes everything when it ends.
   *
   * @param failure what ended the query; a failure to close a transaction is suppressed on it
   * @return what still runs, one description for each task; empty when everything is closed
   */
  public List<String> release(final Throwable failure) {
    Objects.requireNonNull(failure);
    synchronized (this) {
      this.failure = failure;
      final List<String> outlasting = awaitTasks(remainingWaitNanos());
      if (!outlasting.isEmpty()) {
        leftToTasks = true;
        return outlasting;
      }
    }
    closeTransactions(failure);
    return List.of();
  }

  /**
   * Waits for the running tasks, and for the last one to close what {@link #release} left to it.
   * Uninterruptible: a transaction a running task still reads through must not be closed under it. An
   * interrupt that arrives meanwhile is handed back to the caller once the wait ends.
   *
   * @param nanos the longest time to wait
   * @return what still runs, one description for each task
   */
  @SuppressWarnings("java:S2142") // the interrupt is handed back after the loop: a rethrow would end the wait early
  public synchronized List<String> awaitTasks(final long nanos) {
    final long started = System.nanoTime();
    boolean interrupted = false;
    long remaining = nanos;
    while (!running.isEmpty() && remaining > 0) {
      try {
        TimeUnit.NANOSECONDS.timedWait(this, remaining);
      } catch (final InterruptedException _) {
        interrupted = true;
      }
      remaining = nanos - (System.nanoTime() - started);
    }
    if (interrupted) {
      Thread.currentThread().interrupt();
    }
    return running.stream().map(Task::toString).sorted().toList();
  }

  private void closeTransactions(final Throwable failure) {
    final List<Participant> holders;
    synchronized (this) {
      holders = new ArrayList<>(participants);
    }
    for (final Participant holder : holders) {
      holder.closeReadOnlyTrxs(this, failure);
    }
  }
}
