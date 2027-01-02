/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.access.trx.node;

import io.sirix.api.PostCommitHook;
import io.sirix.api.StorageEngineWriter;
import io.sirix.page.UberPage;
import org.jspecify.annotations.Nullable;

import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;
import java.util.List;
import java.util.function.Consumer;

import static java.util.Objects.requireNonNull;

/**
 * The part of one pipelined commit that another thread may do: hardening, publication and cleanup.
 * {@code spec: TXN-707}
 *
 * <p>
 * It says who runs the part, so that it runs at most once and a waiting call can run it itself when
 * no thread has started it, and which step it has reached, so that a call that gives up waiting
 * knows what became of the commit. Giving up and going on to the next step exclude each other: a
 * part that was given up before the hardening never hardens, and one that was given up while
 * hardening never publishes. Nothing here waits or allocates.
 */
final class BackgroundCommit implements Runnable {

  /** How far the part has come. */
  enum Step {
    /** The hardening has not begun: the revision is known not to be committed. */
    BEFORE_HARDENING,
    /** A durability barrier may have been issued, and the commit point is not known crossed. */
    HARDENING,
    /** The commit point is crossed. */
    DURABLE
  }

  /** In place of an announcement that was withdrawn, or never made. */
  static final int WITHDRAWN = -1;

  private static final VarHandle RUNNER;

  private static final VarHandle ANNOUNCEMENT;

  static {
    try {
      ANNOUNCEMENT = MethodHandles.lookup().findVarHandle(BackgroundCommit.class, "announcement", int.class);
      RUNNER = MethodHandles.lookup().findVarHandle(BackgroundCommit.class, "runner", Thread.class);
    } catch (final ReflectiveOperationException failure) {
      throw new ExceptionInInitializerError(failure);
    }
  }

  private final Consumer<BackgroundCommit> part;

  private @Nullable StorageEngineWriter committingWriter;

  private @Nullable UberPage pendingUberPage;

  private @Nullable Runnable publishUpdateDiffs;

  private @Nullable List<PostCommitHook> hooks;

  private final int revision;

  private final long commitTimestampMicros;

  /** Taken once, by whoever withdraws it. */
  private volatile int announcement;

  /** The thread that runs the part, {@code null} while none has started it. */
  private volatile @Nullable Thread runner;

  /** Guarded by this object, as is {@link #givenUp}. */
  private Step step = Step.BEFORE_HARDENING;

  private boolean givenUp;

  private volatile boolean finished;

  /**
   * @param part does the work; it calls {@link #startHardening()}, {@link #reachCommitPoint()} and
   *        {@link #finish()}
   * @param committingWriter the storage writer of the epoch, owned by the part
   * @param pendingUberPage the root of the epoch
   * @param commitTimestampMicros the commit timestamp of the epoch in epoch microseconds
   * @param announcement the announcement of the commit to its database
   * @param publishUpdateDiffs publishes the update diffs of the epoch, or {@code null}
   * @param hooks the hooks to run after the commit
   */
  BackgroundCommit(final Consumer<BackgroundCommit> part, final StorageEngineWriter committingWriter,
      final UberPage pendingUberPage, final long commitTimestampMicros, final int announcement,
      final @Nullable Runnable publishUpdateDiffs, final List<PostCommitHook> hooks) {
    this.part = requireNonNull(part, "part");
    this.committingWriter = requireNonNull(committingWriter, "committingWriter");
    this.pendingUberPage = requireNonNull(pendingUberPage, "pendingUberPage");
    this.revision = pendingUberPage.getRevisionNumber();
    this.commitTimestampMicros = commitTimestampMicros;
    this.announcement = announcement;
    this.publishUpdateDiffs = publishUpdateDiffs;
    this.hooks = requireNonNull(hooks, "hooks");
  }

  /** Runs the part unless some thread has started it. */
  @Override
  public void run() {
    if (claim()) {
      part.accept(this);
    }
  }

  /**
   * Makes the calling thread the one that runs the part.
   *
   * @return {@code false} if a thread has started it
   */
  boolean claim() {
    return RUNNER.compareAndSet(this, null, Thread.currentThread());
  }

  /**
   * Whether a thread is inside the part and can still touch what the commit owns.
   *
   * @return {@code false} if none has started it, or the one that did has finished or ended
   */
  boolean isRunning() {
    final Thread thread = runner;
    return thread != null && !finished && thread.isAlive();
  }

  /**
   * Whether the thread that started the part has ended without finishing it, so that nobody else goes
   * on with it. That is no negation of {@link #isRunning()}: a part that has just finished does not
   * run any more, and its thread is about to give the slot back. {@code spec: TXN-707} clause 3
   */
  boolean isAbandoned() {
    final Thread thread = runner;
    // In this order: what a thread did is visible to whoever sees that it has ended.
    return thread != null && !thread.isAlive() && !finished;
  }

  /**
   * Goes on to the hardening.
   *
   * @return {@code false} if the part was given up; it then must not harden
   */
  synchronized boolean startHardening() {
    if (givenUp) {
      return false;
    }
    step = Step.HARDENING;
    return true;
  }

  /**
   * Goes on behind the commit point.
   *
   * @return {@code false} if the part was given up; the outcome was reported as unknown, and the
   *         revision must not be published
   */
  synchronized boolean reachCommitPoint() {
    if (givenUp) {
      return false;
    }
    step = Step.DURABLE;
    return true;
  }

  /** The step the part has reached, or the one it was given up in. */
  synchronized Step step() {
    return step;
  }

  /**
   * Stops waiting for the part if it is still in the step whose time has run out. It then goes on to
   * no further step. {@code spec: TXN-707} clause 3
   *
   * @param stalled the step the caller has waited for
   * @return {@code false} if the part has finished or gone on meanwhile; nothing has changed then
   */
  synchronized boolean giveUp(final Step stalled) {
    if (finished || step != stalled) {
      return false;
    }
    givenUp = true;
    return true;
  }

  synchronized boolean isGivenUp() {
    return givenUp;
  }

  /**
   * The thread that runs the part has left it. Lets go of everything the commit held but a storage
   * writer that could not be closed.
   */
  void finish() {
    pendingUberPage = null;
    publishUpdateDiffs = null;
    hooks = null;
    synchronized (this) {
      // Against giveUp: a part is given up or finished first, never both at once.
      finished = true;
    }
  }

  /**
   * Hands over the announcement to the one caller that withdraws it: the part behind its hardening,
   * or the call that gives the part up.
   *
   * @return {@link #WITHDRAWN} if it was handed over before
   */
  int takeAnnouncement() {
    return (int) ANNOUNCEMENT.getAndSet(this, WITHDRAWN);
  }

  /** Whether {@link #finish()} was called. */
  boolean isFinished() {
    return finished;
  }

  int revision() {
    return revision;
  }

  long commitTimestampMicros() {
    return commitTimestampMicros;
  }

  /**
   * The storage writer of the epoch, {@code null} once {@link #takeCommittingWriter()} was called.
   */
  synchronized @Nullable StorageEngineWriter committingWriter() {
    return committingWriter;
  }

  /** Hands over the storage writer to the one caller that closes it. */
  synchronized @Nullable StorageEngineWriter takeCommittingWriter() {
    final StorageEngineWriter writer = committingWriter;
    committingWriter = null;
    return writer;
  }

  UberPage pendingUberPage() {
    return requireNonNull(pendingUberPage);
  }

  @Nullable
  Runnable publishUpdateDiffs() {
    return publishUpdateDiffs;
  }

  List<PostCommitHook> hooks() {
    return requireNonNull(hooks);
  }
}
