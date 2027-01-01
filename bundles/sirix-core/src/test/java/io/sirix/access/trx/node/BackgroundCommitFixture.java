/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.access.trx.node;

import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.Database;
import io.sirix.api.NodeTrx;
import io.sirix.api.ResourceSession;
import io.sirix.cache.Allocators;
import io.sirix.exception.CommitOutcomeUnknownException;
import io.sirix.exception.SirixIOException;
import io.sirix.io.StorageType;
import io.sirix.io.fault.FaultedStore;
import io.sirix.io.fault.FaultedStore.Flavor;
import io.sirix.io.fault.OpenFiles;
import io.sirix.settings.VersioningType;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.LockSupport;
import java.util.function.Consumer;
import java.util.stream.Stream;

import org.junit.jupiter.api.function.Executable;
import org.mockito.MockedStatic;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.CALLS_REAL_METHODS;
import static org.mockito.Mockito.mockStatic;

/**
 * One resource, one pipelined writer and a plain model of what every revision holds: the values
 * that were inserted before its commit was handed over, the newest first ({@code spec: TXN-707}).
 */
final class BackgroundCommitFixture implements AutoCloseable {

  /** A step of the background part, by the name of its test hook, and what a failure there means. */
  enum Step {
    BEFORE_HARDENING("before-harden", Outcome.NOT_COMMITTED), HARDENING_STARTED("hardening-started",
        Outcome.UNKNOWN), HARDENED("hardened", Outcome.UNKNOWN), PUBLISHED("after-publication",
            Outcome.DURABLE), PENDING_ROOT_CLEANUP("before-pending-root-cleanup",
                Outcome.DURABLE), DIFF_PUBLICATION("before-diff-publication", Outcome.DURABLE);

    final String hook;

    final Outcome outcome;

    Step(final String hook, final Outcome outcome) {
      this.hook = hook;
      this.outcome = outcome;
    }
  }

  /**
   * The steps a pipelined commit of a document model has: only JSON publishes update diffs with it.
   */
  static List<Step> steps(final Flavor flavor) {
    final List<Step> steps = new ArrayList<>(List.of(Step.values()));
    if (flavor == Flavor.XML) {
      steps.remove(Step.DIFF_PUBLICATION);
    }
    return steps;
  }

  /** What the caller may learn (TXN-305, TXN-705, TXN-307). */
  enum Outcome {
    NOT_COMMITTED, UNKNOWN, DURABLE
  }

  /** What becomes of the task that is given to the executor. */
  enum Executor {
    /** The common pool runs it. */
    HEALTHY,
    /** It is accepted and never run. */
    DROPPED,
    /** A thread takes it and ends before it runs it. */
    THREAD_ENDS,
    /** It is refused. */
    REJECTED,
    /** It is run, and then reported as refused. */
    RUN_AND_REJECTED
  }

  static final int NODE_LIMIT = 3;

  private final long lentBefore = lentBuffers();

  private final Path root;

  private final Flavor flavor;

  private final Path database;

  private final AtomicInteger hardenings = new AtomicInteger();

  /** The model: element {@code r} is the content of revision {@code r + 1}. */
  final List<String> revisions = new ArrayList<>();

  private final List<Integer> values = new ArrayList<>();

  Database<? extends ResourceSession<?, ?>> db;

  ResourceSession<?, ?> session;

  NodeTrx wtx;

  private volatile Consumer<String> hook = _ -> {
  };

  /** The number of the pipelined commit that {@link #hook} sees. */
  private volatile int faultyCommit = Integer.MAX_VALUE;

  private int pipelined;

  /**
   * Open once the mutation that handed the faulty commit over has ended. A part that fails before
   * that may refuse this very mutation, which is no fault but leaves the case without its starting
   * point.
   */
  private volatile CountDownLatch handedOver = new CountDownLatch(0);

  BackgroundCommitFixture(final Flavor flavor, final VersioningType versioning, final int nodeLimit)
      throws IOException {
    this.root = Files.createTempDirectory("sirix-background-commit-").toRealPath();
    this.flavor = flavor;
    this.database = root.resolve("database");
    FaultedStore.create(database, flavor,
        ResourceConfiguration.newBuilder(FaultedStore.RESOURCE)
                             .storageType(StorageType.FILE_CHANNEL)
                             .versioningApproach(versioning)
                             .storeDiffs(true));
    revisions.add(modelled());
    open();
    AbstractNodeTrxImpl.asyncCommitTestHook = stage -> {
      if ("before-submission".equals(stage)) {
        // The mutation that made the commit due has not been carried out.
        revisions.add(modelled());
        pipelined++;
      } else if ("before-harden".equals(stage)) {
        if (hardenings.incrementAndGet() == faultyCommit) {
          awaitUninterruptibly(handedOver);
        }
      }
      if (hardenings.get() == faultyCommit) {
        hook.accept(stage);
      }
    };
    wtx = session.beginNodeTrx(nodeLimit, AfterCommitState.KEEP_OPEN_ASYNC_COMMIT);
  }

  /** No storage writer of a transaction that was closed keeps a file open. */
  void assertNoWriterHoldsAFile() throws Exception {
    OpenFiles.assertNoneOfTheResources(database);
  }

  /** A stored diff belongs to a revision that was published. */
  void assertNoDiffOfAnUnpublishedRevision() throws IOException {
    final int newest = session.getMostRecentRevisionNumber();
    try (Stream<Path> files = Files.walk(database)) {
      final List<String> premature = files.map(file -> file.getFileName().toString())
                                          .filter(file -> file.endsWith("toRev" + (newest + 1) + ".json"))
                                          .toList();
      assertEquals(List.of(), premature);
    }
  }

  /** The buffers outside the heap that are lent now. */
  private static long lentBuffers() {
    return Allocators.getInstance().scratchStats().totalLentBuffers();
  }

  void open() {
    db = FaultedStore.open(database, flavor);
    session = db.beginResourceSession(FaultedStore.RESOURCE);
  }

  /** What the resource holds after the values that were inserted so far. */
  private String modelled() {
    final StringBuilder content = new StringBuilder(flavor == Flavor.JSON
        ? "["
        : "<root");
    if (flavor == Flavor.XML && !values.isEmpty()) {
      content.append('>');
    }
    for (int index = values.size() - 1; index >= 0; index--) {
      if (flavor == Flavor.XML) {
        content.append("<v").append(values.get(index)).append("/>");
      } else {
        content.append(values.get(index));
        if (index > 0) {
          content.append(',');
        }
      }
    }
    if (flavor == Flavor.JSON) {
      return content.append(']').toString();
    }
    return content.append(values.isEmpty()
        ? "/>"
        : "</root>").toString();
  }

  /** Lets {@code fault} see every step of the pipelined commit number {@code commit}, from 1. */
  void onCommit(final int commit, final Consumer<String> fault) {
    hook = fault;
    handedOver = new CountDownLatch(1);
    faultyCommit = commit;
  }

  void insert() {
    final int value = values.size();
    try {
      FaultedStore.insert(wtx, value);
    } finally {
      if (pipelined >= faultyCommit) {
        handedOver.countDown();
      }
    }
    values.add(value);
  }

  /** Inserts until {@code commits} commits are in the hands of the background. */
  void insertUntilPipelined(final int commits) {
    while (pipelined < commits) {
      insert();
    }
  }

  /** The same, with the last commit given to an executor that behaves as {@code executor} says. */
  void insertUntilPipelined(final int commits, final Executor executor) {
    insertUntilPipelined(commits - 1);
    if (commits > 1) {
      wtx.awaitPendingAsyncCommit();
    }
    if (executor == Executor.HEALTHY) {
      insertUntilPipelined(commits);
      return;
    }
    try (MockedStatic<CompletableFuture> submission = mockStatic(CompletableFuture.class, CALLS_REAL_METHODS)) {
      submission.when(() -> CompletableFuture.runAsync(any(Runnable.class))).thenAnswer(call -> {
        final Runnable task = call.getArgument(0);
        // The part may run inside the mutation.
        handedOver.countDown();
        switch (executor) {
          case THREAD_ENDS -> {
            final Thread worker = new Thread(() -> {
              throw new OutOfMemoryError("before " + task.getClass().getSimpleName());
            });
            worker.setUncaughtExceptionHandler((_, _) -> {
            });
            worker.start();
            worker.join();
          }
          case REJECTED -> throw new OutOfMemoryError("unable to create native thread");
          case RUN_AND_REJECTED -> {
            final Thread worker = new Thread(task);
            worker.start();
            worker.join();
            throw new OutOfMemoryError("unable to signal another worker");
          }
          default -> {
            // Dropped.
          }
        }
        return new CompletableFuture<Void>();
      });
      insertUntilPipelined(commits);
    }
  }

  /**
   * The slot that a pipelined commit holds from its page writes to the end of its background part.
   */
  Semaphore slot() throws ReflectiveOperationException {
    final var field = AbstractNodeTrxImpl.class.getDeclaredField("asyncCommitPermit");
    field.setAccessible(true);
    return (Semaphore) field.get(wtx);
  }

  /** Lets the calls of the writer wait for {@code commit}. */
  void setBackgroundCommit(final BackgroundCommit commit) throws ReflectiveOperationException {
    final var field = AbstractNodeTrxImpl.class.getDeclaredField("backgroundCommit");
    field.setAccessible(true);
    field.set(wtx, commit);
  }

  /** Waits until nothing holds the async slot, without an operation of the transaction. */
  void awaitBackgroundEnd() throws ReflectiveOperationException, InterruptedException {
    final Semaphore slot = slot();
    slot.acquire();
    slot.release();
  }

  /** Every operation that writes, and the wait for the pipelined commit. */
  List<Executable> writes() {
    return List.of(() -> FaultedStore.insert(wtx, 1_000_000), () -> FaultedStore.mutateInPlace(wtx),
        () -> FaultedStore.bulkInsert(wtx, 2), wtx::commit, wtx::rollback, () -> wtx.revertTo(1),
        () -> wtx.truncateTo(1));
  }

  /** The writer refuses every write with what became of the commit of {@code candidate}. */
  void assertRefuses(final Outcome outcome, final int candidate, final Throwable cause) {
    for (final Executable write : writes()) {
      switch (outcome) {
        case NOT_COMMITTED -> assertSame(cause, assertThrows(SirixIOException.class, write).getCause());
        case UNKNOWN -> {
          final CommitOutcomeUnknownException unknown = assertThrows(CommitOutcomeUnknownException.class, write);
          assertEquals(candidate, unknown.getRevision());
          assertSame(cause, unknown.getCause());
        }
        default -> assertThrows(IllegalStateException.class, write);
      }
    }
  }

  /**
   * The revisions 1 to {@code newest} are published and hold what the model says, and no other is.
   */
  void assertPublished(final int newest) {
    assertEquals(newest, session.getMostRecentRevisionNumber());
    for (int revision = 1; revision <= newest; revision++) {
      final String content = FaultedStore.content(session, revision);
      final String expected = revisions.get(revision - 1);
      assertEquals(expected, content.substring(Math.max(0, content.indexOf(flavor == Flavor.JSON
          ? "["
          : "<root"))).strip(), "revision " + revision);
    }
  }

  /**
   * The next writer is admitted, commits, and the revision it makes is the one behind {@code newest}.
   */
  void assertNextWriterCommits(final int newest) {
    faultyCommit = Integer.MAX_VALUE;
    values.clear();
    final String base = revisions.get(newest - 1);
    try (final NodeTrx next = session.beginNodeTrx()) {
      FaultedStore.insert(next, 7);
      next.commit();
    }
    final String expected;
    if (flavor == Flavor.JSON) {
      expected = "[7" + (base.length() > 2
          ? ","
          : "") + base.substring(1);
    } else {
      expected = base.equals("<root/>")
          ? "<root><v7/></root>"
          : "<root><v7/>" + base.substring("<root>".length());
    }
    while (revisions.size() > newest) {
      revisions.removeLast();
    }
    revisions.add(expected);
    assertPublished(newest + 1);
  }

  /**
   * Closes the database and opens it again, as a new process would, and says how the commit ended.
   */
  void assertReopened(final Outcome outcome, final int candidate) {
    AbstractNodeTrxImpl.asyncCommitTestHook = null;
    session.close();
    db.close();
    assertFalse(db.isOpen());
    Databases.clearGlobalCaches();
    open();
    final int newest = session.getMostRecentRevisionNumber();
    switch (outcome) {
      case NOT_COMMITTED -> assertEquals(candidate - 1, newest);
      case DURABLE -> assertEquals(candidate, newest);
      default -> assertTrue(newest == candidate || newest == candidate - 1, "revision " + newest);
    }
    assertPublished(newest);
    assertNextWriterCommits(newest);
  }

  /** No commit holds the derived maintainer back ({@code spec: TXN-620} clause 1). */
  void assertNothingAnnounced() {
    ((InternalResourceSession<?, ?>) session).getNotifications().getCommitsInProgress().awaitAnnounced(() -> {
      throw new AssertionError("a commit is still announced");
    });
  }

  /** A close that ends the writer; what it throws, or {@code null}. */
  RuntimeException close(final NodeTrx writer) {
    RuntimeException reported = null;
    try {
      writer.close();
    } catch (final RuntimeException failure) {
      reported = failure;
    }
    assertTrue(writer.isClosed(), () -> "the writer must be released");
    return reported;
  }

  /** Repeats the close until the thread that a refused close waited for has left. */
  void closeOnceReleased() throws InterruptedException {
    while (!wtx.isClosed()) {
      try {
        wtx.close();
      } catch (final RuntimeException refused) {
        assertInstanceOf(RuntimeException.class, refused);
        Thread.sleep(5L);
      }
    }
  }

  static void awaitUninterruptibly(final CountDownLatch latch) {
    boolean interrupted = false;
    while (true) {
      try {
        latch.await();
        break;
      } catch (final InterruptedException _) {
        interrupted = true;
      }
    }
    if (interrupted) {
      Thread.currentThread().interrupt();
    }
  }

  @SuppressWarnings("unchecked")
  static <T extends Throwable> void sneakyThrow(final Throwable failure) throws T {
    throw (T) failure;
  }

  @Override
  public void close() throws IOException {
    AbstractNodeTrxImpl.asyncCommitTestHook = null;
    try {
      session.close();
    } finally {
      try {
        db.close();
      } finally {
        Databases.removeDatabase(database);
        FaultedStore.deleteRecursive(root);
      }
    }
    assertBuffersReturned();
  }

  /**
   * Whatever became of the commits, every storage writer has given its buffers back, at the latest
   * when the thread of a part that was given up has left it.
   */
  private void assertBuffersReturned() {
    final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(20L);
    while (lentBuffers() > lentBefore && System.nanoTime() < deadline) {
      LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(5L));
    }
    assertTrue(lentBuffers() <= lentBefore, () -> lentBuffers() - lentBefore + " buffers outside the heap are lost");
  }
}
