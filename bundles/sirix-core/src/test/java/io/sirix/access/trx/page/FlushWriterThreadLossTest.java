/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.access.trx.page;

import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.AfterCommitState;
import io.sirix.access.trx.page.NodeStorageEngineWriter.AdmittedSnapshotAppendTask;
import io.sirix.access.trx.page.NodeStorageEngineWriter.SnapshotAppendExecutor;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.io.StorageType;
import io.sirix.io.fault.FaultedStore;
import io.sirix.io.fault.FaultedStore.Flavor;
import io.sirix.settings.VersioningType;
import io.sirix.spec.Verifies;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.Timeout.ThreadMode;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Isolated;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.lang.reflect.Field;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.LockSupport;
import java.util.function.Consumer;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * A flush whose writing thread is lost before it takes the flush is written by the writer that
 * waits for it (TXN-708). The cases damage the threads that all writers share. The stall time is
 * the default of 120 seconds and a case has less, so a writer that waits for it fails its case.
 */
@Isolated
@Verifies("TXN-708")
@Timeout(value = 60, threadMode = ThreadMode.SEPARATE_THREAD)
final class FlushWriterThreadLossTest {

  private static final int VALUES = 12_000;

  private static final String STALL_TIME = "sirix.asyncFlush.stallTimeoutMillis";

  /** One flush and a rest. */
  private static final int FIRST_FLUSH_VALUES = 1_500;

  /** Two flushes and a rest. */
  private static final int LOST_VALUES = 2_500;

  /**
   * Lost threads never tell the executor that they have gone, so it counts them until the JVM ends.
   */
  private static final AtomicInteger LOST = new AtomicInteger();

  private SnapshotAppendExecutor executor;

  private int threads;

  private ThreadFactory healthy;

  private int admissions;

  @BeforeEach
  void findTheExecutor() throws ReflectiveOperationException {
    final Field field = NodeStorageEngineWriter.class.getDeclaredField("SNAPSHOT_APPEND_EXECUTOR");
    field.setAccessible(true);
    executor = (SnapshotAppendExecutor) field.get(null);
    threads = executor.getCorePoolSize() - LOST.get();
    healthy = executor.getThreadFactory();
    admissions = executor.availableAdmissions();
  }

  @AfterEach
  void repairTheExecutor() {
    replaceThreads(healthy);
    assertEquals(admissions, executor.availableAdmissions(), "every flush gave its place in the queue back");
  }

  /** Whatever becomes of the writing threads, each flush writes its pages and the commit is whole. */
  @ParameterizedTest
  @ValueSource(strings = {"every-one-dies", "the-first-dies", "none-starts", "every-one-is-late"})
  void theWaitingWriterWritesAFlushThatNoThreadStarted(final String fault, @TempDir final Path root) throws Exception {
    commitWith(fault, VersioningType.SLIDING_SNAPSHOT, root);
  }

  /** The same for each way to store the revisions of a page. */
  @ParameterizedTest
  @EnumSource(VersioningType.class)
  void theCommitIsWholeForEveryVersioning(final VersioningType versioning, @TempDir final Path root) throws Exception {
    commitWith("every-one-dies", versioning, root);
  }

  /** A transaction that ends without a commit does not wait either, and the next one is admitted. */
  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void aWriterWithALostFlushEndsAndAdmitsTheNext(final boolean sessionCloses, @TempDir final Path root)
      throws Exception {
    final Path store = create(root, VersioningType.SLIDING_SNAPSHOT);
    replaceThreads("every-one-dies");
    try (final var database = FaultedStore.open(store, Flavor.JSON)) {
      final var lost = (JsonResourceSession) database.beginResourceSession(FaultedStore.RESOURCE);
      final int before = lost.getMostRecentRevisionNumber();
      final JsonNodeTrx writer = lost.beginNodeTrx(1_000, AfterCommitState.KEEP_OPEN_ASYNC_FLUSH);
      FlushSerializerFailureTest.insert(writer, LOST_VALUES);
      if (!sessionCloses) {
        writer.rollback();
        writer.close();
      }
      lost.close();
      try (final var session = (JsonResourceSession) database.beginResourceSession(FaultedStore.RESOURCE)) {
        assertEquals(before, session.getMostRecentRevisionNumber(), "nothing was committed");
        FlushSerializerFailureTest.assertValues(session, 0);
        commit(session);
      }
    }
  }

  /**
   * The only thread of the pool writes the flush of another writer for a while. The flush behind it
   * waits for its turn and is not written by its own writer, which would be one thread more.
   */
  @Test
  void aFlushBehindAnotherOneIsLeftToThePool(@TempDir final Path root) throws Exception {
    final Path first = create(Files.createDirectory(root.resolve("first")), VersioningType.SLIDING_SNAPSHOT);
    final Path second = create(Files.createDirectory(root.resolve("second")), VersioningType.SLIDING_SNAPSHOT);
    executor.setCorePoolSize(1 + LOST.get());
    executor.setMaximumPoolSize(1 + LOST.get());
    final CountDownLatch busy = new CountDownLatch(1);
    final CountDownLatch goOn = new CountDownLatch(1);
    final AtomicInteger flushes = new AtomicInteger();
    final AtomicInteger outsideThePool = new AtomicInteger();
    NodeStorageEngineWriter.asyncFlushFaultHook = (_, site) -> {
      if ("write".equals(site)) {
        if (!NodeStorageEngineWriter.isSnapshotAppendWorkerThread()) {
          outsideThePool.incrementAndGet();
        }
        if (flushes.getAndIncrement() == 0) {
          busy.countDown();
          awaitUninterrupted(goOn);
        }
      }
    };
    try (final var databaseOfFirst = FaultedStore.open(first, Flavor.JSON);
        final var databaseOfSecond = FaultedStore.open(second, Flavor.JSON);
        final var sessionOfFirst = (JsonResourceSession) databaseOfFirst.beginResourceSession(FaultedStore.RESOURCE);
        final var sessionOfSecond = (JsonResourceSession) databaseOfSecond.beginResourceSession(FaultedStore.RESOURCE);
        final ExecutorService writers = Executors.newFixedThreadPool(2)) {
      try {
        final Future<?> blocked = writers.submit(() -> commit(sessionOfFirst));
        busy.await();
        final Future<?> queued = writers.submit(() -> commit(sessionOfSecond));
        // Long enough for the writer to look at its flush several times.
        assertThrows(TimeoutException.class, () -> queued.get(1, TimeUnit.SECONDS));
        goOn.countDown();
        blocked.get();
        queued.get();
      } finally {
        goOn.countDown();
      }
    } finally {
      NodeStorageEngineWriter.asyncFlushFaultHook = null;
    }
    assertEquals(0, outsideThePool.get(), "flushes that a writer wrote itself, of " + flushes.get());
  }

  /**
   * A thread that begins 75 milliseconds after it got its flush is not lost. The machine may stop the
   * one thread or the other for longer, so the pool has to write one of twenty such flushes, not
   * each.
   */
  @Test
  void aFlushWhoseThreadBeginsSoonIsLeftToIt(@TempDir final Path root) throws Exception {
    final Path store = create(root, VersioningType.SLIDING_SNAPSHOT);
    final AtomicInteger flushes = new AtomicInteger();
    final AtomicInteger writtenByThePool = new AtomicInteger();
    NodeStorageEngineWriter.asyncFlushFaultHook = (_, site) -> {
      if ("write".equals(site) && flushes.getAndIncrement() == 0
          && NodeStorageEngineWriter.isSnapshotAppendWorkerThread()) {
        writtenByThePool.incrementAndGet();
      }
    };
    try (final var database = FaultedStore.open(store, Flavor.JSON);
        final var session = (JsonResourceSession) database.beginResourceSession(FaultedStore.RESOURCE)) {
      for (int round = 0; round < 20 && writtenByThePool.get() == 0; round++) {
        replaceThreads("every-one-is-slow");
        flushes.set(0);
        try (final JsonNodeTrx writer = session.beginNodeTrx(1_000, AfterCommitState.KEEP_OPEN_ASYNC_FLUSH)) {
          FlushSerializerFailureTest.insert(writer, LOST_VALUES);
          writer.rollback();
        }
      }
    } finally {
      NodeStorageEngineWriter.asyncFlushFaultHook = null;
    }
    assertEquals(1, writtenByThePool.get(), "first flushes that the thread wrote which got them");
  }

  /**
   * The queue takes longer than the stall time, but the thread in front advances: the flush behind it
   * is neither lost nor given up.
   */
  @Test
  void aFlushBehindAThreadThatAdvancesOutlastsTheStallTime(@TempDir final Path root) throws Exception {
    System.setProperty(STALL_TIME, "600");
    try {
      final List<Boolean> writtenByThePool = commitBehindBusyThreads(root, release -> {
        final Thread other = new Thread(() -> {
          for (int step = 0; step < 20; step++) {
            LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(100L));
            executor.signalProgress();
          }
          release.countDown();
        }, "progress-of-another-flush");
        other.setDaemon(true);
        other.start();
      });
      assertFalse(writtenByThePool.isEmpty());
      assertFalse(writtenByThePool.contains(false), "the writer wrote a flush that only waited for its turn");
    } finally {
      System.clearProperty(STALL_TIME);
    }
  }

  /** Threads that stand still keep a flush behind them for the stall time and not longer. */
  @Test
  void aFlushBehindThreadsThatStandStillIsWrittenByTheWriter(@TempDir final Path root) throws Exception {
    System.setProperty(STALL_TIME, "500");
    try {
      final List<Boolean> writtenByThePool = commitBehindBusyThreads(root, _ -> {
      });
      assertFalse(writtenByThePool.isEmpty());
      assertFalse(writtenByThePool.contains(true), "no thread of the pool was free");
    } finally {
      System.clearProperty(STALL_TIME);
    }
  }

  /**
   * A flush that its thread took out of the queue and lost has no turn, whatever the other threads
   * do.
   */
  @Test
  void aLostFlushIsNotTakenForOneThatWaitsForItsTurn(@TempDir final Path root) throws Exception {
    final List<Boolean> writtenByThePool = commitBehindBusyThreads(root, _ -> executor.getQueue().clear());
    assertFalse(writtenByThePool.isEmpty());
    assertFalse(writtenByThePool.getFirst(), "the lost flush was written by the writer");
  }

  /**
   * Idle writers keep the places of their lost flushes until they go on. Another writer needs none of
   * them, whether the pool has lost its threads for good or has new ones.
   */
  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void aWriterDoesNotFailForThePlacesOfLostFlushes(final boolean poolRecovers, @TempDir final Path root)
      throws Exception {
    final Path healthyStore = create(Files.createDirectory(root.resolve("healthy")), VersioningType.SLIDING_SNAPSHOT);
    final List<AutoCloseable> open = new ArrayList<>();
    final List<JsonResourceSession> idleSessions = new ArrayList<>();
    final List<JsonNodeTrx> idle = new ArrayList<>();
    replaceThreads("every-one-dies");
    try {
      while (executor.availableAdmissions() > 0) {
        final Path store =
            create(Files.createDirectory(root.resolve("idle-" + idle.size())), VersioningType.SLIDING_SNAPSHOT);
        final var database = FaultedStore.open(store, Flavor.JSON);
        open.add(database);
        final var session = (JsonResourceSession) database.beginResourceSession(FaultedStore.RESOURCE);
        open.add(session);
        idleSessions.add(session);
        final JsonNodeTrx writer = session.beginNodeTrx(1_000, AfterCommitState.KEEP_OPEN_ASYNC_FLUSH);
        open.add(writer);
        idle.add(writer);
        FlushSerializerFailureTest.insert(writer, FIRST_FLUSH_VALUES);
      }
      assertEquals(admissions, idle.size(), "each idle writer holds one place");
      if (poolRecovers) {
        executor.getQueue().clear();
        replaceThreads(healthy);
      }
      try (final var database = FaultedStore.open(healthyStore, Flavor.JSON);
          final var session = (JsonResourceSession) database.beginResourceSession(FaultedStore.RESOURCE)) {
        commit(session);
      }
      assertEquals(0, executor.availableAdmissions(), "the idle writers still have their places");
      for (int i = 0; i < idle.size(); i++) {
        idle.get(i).commit();
        FlushSerializerFailureTest.assertValues(idleSessions.get(i), FIRST_FLUSH_VALUES);
      }
    } finally {
      for (final AutoCloseable resource : open.reversed()) {
        resource.close();
      }
    }
  }

  /**
   * Every place is taken by threads at work that stand still and by the work behind them. The writer
   * waits the stall time for one, since the pool may go on, and then writes its flush itself.
   */
  @Test
  void aWriterWithoutAPlaceOutlastsThreadsThatStandStill(@TempDir final Path root) throws Exception {
    final Path store = create(root, VersioningType.SLIDING_SNAPSHOT);
    final long stallMillis = 700L;
    final List<Boolean> writtenByThePool = new CopyOnWriteArrayList<>();
    final CountDownLatch release = new CountDownLatch(1);
    System.setProperty(STALL_TIME, Long.toString(stallMillis));
    try (final var database = FaultedStore.open(store, Flavor.JSON);
        final var session = (JsonResourceSession) database.beginResourceSession(FaultedStore.RESOURCE)) {
      occupyThePool(admissions, release);
      NodeStorageEngineWriter.asyncFlushFaultHook = (_, site) -> {
        if ("write".equals(site)) {
          writtenByThePool.add(NodeStorageEngineWriter.isSnapshotAppendWorkerThread());
        }
      };
      final long start = System.nanoTime();
      try (final JsonNodeTrx writer = session.beginNodeTrx(1_000, AfterCommitState.KEEP_OPEN_ASYNC_FLUSH)) {
        FlushSerializerFailureTest.insert(writer, FIRST_FLUSH_VALUES);
        writer.commit();
      }
      assertTrue(System.nanoTime() - start >= TimeUnit.MILLISECONDS.toNanos(stallMillis),
          "the writer took the place of threads that were at work");
      assertEquals(List.of(false), writtenByThePool);
      FlushSerializerFailureTest.assertValues(session, FIRST_FLUSH_VALUES);
    } finally {
      System.clearProperty(STALL_TIME);
      NodeStorageEngineWriter.asyncFlushFaultHook = null;
      release.countDown();
      awaitEveryPlace();
    }
  }

  /**
   * A failure in a flush that its writer writes itself ends the transaction as one in the pool does.
   */
  @Test
  void aFailedFlushWithoutAPlaceIsReported(@TempDir final Path root) throws Exception {
    final Path store = create(root, VersioningType.SLIDING_SNAPSHOT);
    for (int i = 0; i < admissions; i++) {
      assertTrue(executor.acquireAdmissionUntilProgressStalls(TimeUnit.SECONDS.toNanos(5L)));
    }
    final IllegalStateException injected = new IllegalStateException("injected: the write fails");
    try (final var database = FaultedStore.open(store, Flavor.JSON);
        final var session = (JsonResourceSession) database.beginResourceSession(FaultedStore.RESOURCE)) {
      final int before = session.getMostRecentRevisionNumber();
      NodeStorageEngineWriter.asyncFlushFaultHook = (_, site) -> {
        if ("before-flush".equals(site)) {
          throw injected;
        }
      };
      final JsonNodeTrx writer = session.beginNodeTrx(1_000, AfterCommitState.KEEP_OPEN_ASYNC_FLUSH);
      Throwable reported = assertThrows(RuntimeException.class, () -> {
        FlushSerializerFailureTest.insert(writer, LOST_VALUES);
        writer.commit();
      });
      while (reported.getCause() != null) {
        reported = reported.getCause();
      }
      assertSame(injected, reported);
      NodeStorageEngineWriter.asyncFlushFaultHook = null;
      writer.rollback();
      writer.close();
      assertEquals(before, session.getMostRecentRevisionNumber(), "nothing was committed");
      FlushSerializerFailureTest.assertValues(session, 0);
      commit(session);
    } finally {
      NodeStorageEngineWriter.asyncFlushFaultHook = null;
      for (int i = 0; i < admissions; i++) {
        executor.releaseUnassignedAdmission();
      }
    }
  }

  /**
   * The places are shared, so a writer that fails to start its flush leaves none taken. Here its task
   * has one already, which nothing but a fault of the writer itself can bring about.
   */
  @Test
  void aFlushThatCannotStartLeavesNoPlaceTaken(@TempDir final Path root) throws Exception {
    final Path store = create(root, VersioningType.SLIDING_SNAPSHOT);
    final AtomicReference<AdmittedSnapshotAppendTask> armed = new AtomicReference<>();
    NodeStorageEngineWriter.asyncFlushFaultHook = (flushing, site) -> {
      if ("prepare".equals(site) && armed.get() == null) {
        armed.set(taskOf(flushing));
        armed.get().armAdmission();
      }
    };
    try (final var database = FaultedStore.open(store, Flavor.JSON);
        final var session = (JsonResourceSession) database.beginResourceSession(FaultedStore.RESOURCE)) {
      final JsonNodeTrx writer = session.beginNodeTrx(1_000, AfterCommitState.KEEP_OPEN_ASYNC_FLUSH);
      assertThrows(RuntimeException.class, () -> FlushSerializerFailureTest.insert(writer, LOST_VALUES));
      assertTrue(armed.get().releaseAdmission(), "the place that the task had is its own still");
      assertEquals(admissions, executor.availableAdmissions());
      writer.rollback();
      writer.close();
      commit(session);
    } finally {
      NodeStorageEngineWriter.asyncFlushFaultHook = null;
      while (executor.availableAdmissions() < admissions) {
        executor.releaseUnassignedAdmission();
      }
    }
  }

  private static AdmittedSnapshotAppendTask taskOf(final NodeStorageEngineWriter writer) {
    try {
      final Field field = NodeStorageEngineWriter.class.getDeclaredField("asyncSnapshotWriteTask");
      field.setAccessible(true);
      return (AdmittedSnapshotAppendTask) field.get(writer);
    } catch (final ReflectiveOperationException absent) {
      throw new IllegalStateException(absent);
    }
  }

  /**
   * Gives every thread of the pool work that lasts until {@code release}, and queues the rest of it.
   */
  private void occupyThePool(final int tasks, final CountDownLatch release) throws InterruptedException {
    final CountDownLatch busy = new CountDownLatch(threads);
    for (int i = 0; i < tasks; i++) {
      assertTrue(executor.acquireAdmissionUntilProgressStalls(TimeUnit.SECONDS.toNanos(5L)));
      final var work = new AdmittedSnapshotAppendTask() {
        @Override
        public void run() {
          busy.countDown();
          awaitUninterrupted(release);
        }
      };
      work.armAdmission();
      executor.execute(work);
    }
    assertTrue(busy.await(10L, TimeUnit.SECONDS));
  }

  private void awaitEveryPlace() {
    final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10L);
    while (executor.availableAdmissions() < admissions && System.nanoTime() < deadline) {
      LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(1L));
    }
  }

  /**
   * Commits with flushes while every thread of the pool is at work for somebody else.
   *
   * @param whenTheFirstFlushWaits told when the first flush is in the queue; counting down ends the
   *        other work
   * @return for each flush whether a thread of the pool wrote it
   */
  private List<Boolean> commitBehindBusyThreads(final Path root, final Consumer<CountDownLatch> whenTheFirstFlushWaits)
      throws Exception {
    final Path store = create(root, VersioningType.SLIDING_SNAPSHOT);
    final List<Boolean> writtenByThePool = new CopyOnWriteArrayList<>();
    final CountDownLatch release = new CountDownLatch(1);
    try (final var database = FaultedStore.open(store, Flavor.JSON);
        final var session = (JsonResourceSession) database.beginResourceSession(FaultedStore.RESOURCE)) {
      occupyThePool(threads, release);
      NodeStorageEngineWriter.asyncFlushFaultHook = (_, site) -> {
        if ("write".equals(site)) {
          writtenByThePool.add(NodeStorageEngineWriter.isSnapshotAppendWorkerThread());
        }
      };
      try (final JsonNodeTrx writer = session.beginNodeTrx(1_000, AfterCommitState.KEEP_OPEN_ASYNC_FLUSH)) {
        FlushSerializerFailureTest.insert(writer, FIRST_FLUSH_VALUES);
        assertEquals(1, executor.getQueue().size(), "one flush waits");
        whenTheFirstFlushWaits.accept(release);
        writer.commit();
      }
      FlushSerializerFailureTest.assertValues(session, FIRST_FLUSH_VALUES);
    } finally {
      NodeStorageEngineWriter.asyncFlushFaultHook = null;
      release.countDown();
    }
    return writtenByThePool;
  }

  private static void awaitUninterrupted(final CountDownLatch latch) {
    try {
      latch.await();
    } catch (final InterruptedException e) {
      Thread.currentThread().interrupt();
    }
  }

  private void commitWith(final String fault, final VersioningType versioning, final Path root) throws Exception {
    final Path store = create(root, versioning);
    replaceThreads(fault);
    try (final var database = FaultedStore.open(store, Flavor.JSON);
        final var session = (JsonResourceSession) database.beginResourceSession(FaultedStore.RESOURCE)) {
      commit(session);
    }
  }

  private static void commit(final JsonResourceSession session) {
    final int before = session.getMostRecentRevisionNumber();
    try (final JsonNodeTrx writer = session.beginNodeTrx(1_000, AfterCommitState.KEEP_OPEN_ASYNC_FLUSH)) {
      FlushSerializerFailureTest.insert(writer, VALUES);
      writer.commit();
    }
    assertEquals(before + 1, session.getMostRecentRevisionNumber());
    FlushSerializerFailureTest.assertValues(session, VALUES);
  }

  private static Path create(final Path root, final VersioningType versioning) throws Exception {
    final Path store = root.toRealPath().resolve("db");
    FaultedStore.create(store, Flavor.JSON,
        ResourceConfiguration.newBuilder(FaultedStore.RESOURCE)
                             .storageType(StorageType.FILE_CHANNEL)
                             .versioningApproach(versioning));
    return store;
  }

  private void replaceThreads(final String fault) {
    final AtomicInteger requests = new AtomicInteger();
    replaceThreads(work -> thread(fault, requests.getAndIncrement(), work));
  }

  /** Ends the idle threads of the executor and lets the factory make the next ones. */
  private void replaceThreads(final ThreadFactory factory) {
    executor.setCorePoolSize(0);
    while (executor.getPoolSize() > LOST.get()) {
      Thread.onSpinWait();
    }
    executor.setThreadFactory(factory);
    executor.setMaximumPoolSize(threads + LOST.get());
    executor.setCorePoolSize(threads + LOST.get());
  }

  private @Nullable Thread thread(final String fault, final int request, final Runnable work) {
    return switch (fault) {
      // As after an OutOfMemoryError in the first allocation of the thread: its task is gone.
      case "every-one-dies" -> lost();
      case "the-first-dies" -> request == 0
          ? lost()
          : healthy.newThread(work);
      case "none-starts" -> null;
      // Longer than several flushes take: it finds its own flush written, and maybe the next one waiting.
      case "every-one-is-late" -> late(work, 700_000_000L);
      case "every-one-is-slow" -> late(work, 75_000_000L);
      default -> throw new IllegalArgumentException(fault);
    };
  }

  private Thread late(final Runnable work, final long nanos) {
    return healthy.newThread(() -> {
      LockSupport.parkNanos(nanos);
      work.run();
    });
  }

  private static Thread lost() {
    final Thread thread = new Thread(() -> {
    }, "lost");
    thread.setDaemon(true);
    LOST.incrementAndGet();
    return thread;
  }
}
