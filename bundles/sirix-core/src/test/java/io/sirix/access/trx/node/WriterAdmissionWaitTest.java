package io.sirix.access.trx.node;

import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.User;
import io.sirix.access.trx.node.json.JsonIndexController;
import io.sirix.api.Database;
import io.sirix.api.StorageEngineReader;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.backup.BackupManager;
import io.sirix.exception.SirixThreadedException;
import io.sirix.exception.SirixUsageException;
import io.sirix.index.IndexDef;
import io.sirix.index.IndexDefs;
import io.sirix.index.IndexType;
import io.sirix.index.aggregate.DerivedIndexMaintainer;
import io.sirix.index.aggregate.DerivedIndexTestSupport;
import io.sirix.index.aggregate.TemporalAggregateDeclarations;
import io.sirix.index.path.summary.PathSummaryReader;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.spec.Verifies;
import io.brackit.query.jdm.Type;
import io.brackit.query.util.path.PathParser;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static io.brackit.query.util.path.Path.parse;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * TXN-105: what a writer that waits for the permit holds, whose turn comes next, and what the ways
 * a wait ends leave behind. The threads are ordered by the permit's own queue: a step starts once
 * the writer it needs is seen waiting.
 */
@Timeout(120)
class WriterAdmissionWaitTest {

  private static final long LIVENESS_SECONDS = 60;

  private static final String RESOURCE = "resource";

  @TempDir
  Path directory;

  private Path path;
  private Database<JsonResourceSession> firstDatabase;
  private Database<JsonResourceSession> secondDatabase;
  private JsonResourceSession first;
  private JsonResourceSession second;
  private ExecutorService threads;

  @BeforeEach
  void setUp() {
    path = directory.resolve("database");
    Databases.createJsonDatabase(new DatabaseConfiguration(path));
    firstDatabase = Databases.openJsonDatabase(path, new User("first", UUID.randomUUID()));
    secondDatabase = Databases.openJsonDatabase(path, new User("second", UUID.randomUUID()));
    createResource(RESOURCE);
    first = firstDatabase.beginResourceSession(RESOURCE);
    second = secondDatabase.beginResourceSession(RESOURCE);
    threads = Executors.newCachedThreadPool();
  }

  @AfterEach
  void tearDown() throws Exception {
    threads.shutdownNow();
    assertTrue(threads.awaitTermination(LIVENESS_SECONDS, TimeUnit.SECONDS));
    first.close();
    second.close();
    secondDatabase.close();
    firstDatabase.close();
  }

  /** The two ways to ask for the resource's writer permit. */
  private enum Admission {
    NODE {
      @Override
      AutoCloseable begin(final JsonResourceSession session) {
        return session.beginNodeTrx();
      }
    },
    PAGE {
      @Override
      AutoCloseable begin(final JsonResourceSession session) {
        return ((AbstractResourceSession<?, ?>) session).beginStorageEngineWriter(
            session.getMostRecentRevisionNumber());
      }
    };

    abstract AutoCloseable begin(JsonResourceSession session);
  }

  // ---------------------------------------------------------------- clause 1: what a waiter holds

  @ParameterizedTest
  @EnumSource(Admission.class)
  @Verifies("TXN-105")
  void theOwnerCommitsWhileAWriterWaits(final Admission admission) throws Exception {
    try (JsonNodeTrx owner = first.beginNodeTrx()) {
      final Future<AutoCloseable> waiter = queue(admission, first);
      setValue(owner, 7);
      proceeds(waiter, () -> owner.commit());
      assertEquals(7, storedValue(second, second.getMostRecentRevisionNumber()));
      owner.close();
      admitted(waiter).close();
    }
  }

  /** Everything the permit's owner may do, on the session the writer waits on. */
  private enum OwnerCall {
    ROLLBACK {
      @Override
      void run(final JsonNodeTrx owner, final JsonResourceSession session) {
        setValue(owner, 5);
        owner.rollback();
        assertEquals(3, value(owner));
      }
    },
    REVERT {
      @Override
      void run(final JsonNodeTrx owner, final JsonResourceSession session) {
        owner.revertTo(1);
        owner.commit();
        assertEquals(1, storedValue(session, session.getMostRecentRevisionNumber()));
      }
    },
    TRUNCATE {
      @Override
      void run(final JsonNodeTrx owner, final JsonResourceSession session) {
        owner.truncateTo(1);
        assertEquals(1, session.getMostRecentRevisionNumber());
      }
    },
    CREATE_INDEX {
      @Override
      void run(final JsonNodeTrx owner, final JsonResourceSession session) {
        final IndexDef path = IndexDefs.createPathIdxDef(Set.of(), 0, IndexDef.DbType.JSON);
        session.getWtxIndexController(owner.getRevisionNumber()).createIndexes(Set.of(path), owner);
        owner.commit();
        assertEquals(1,
            session.getRtxIndexController(session.getMostRecentRevisionNumber())
                   .getIndexes()
                   .getNrOfIndexDefsWithType(IndexType.PATH));
      }
    };

    abstract void run(JsonNodeTrx owner, JsonResourceSession session);
  }

  @ParameterizedTest
  @EnumSource(OwnerCall.class)
  @Verifies("TXN-105")
  void theOwnersCallsProceedWhileAWriterWaits(final OwnerCall call) throws Exception {
    commitValues(2, 3);
    try (JsonNodeTrx owner = first.beginNodeTrx()) {
      // A page writer names the revision it starts from, which a truncation can remove.
      final Future<AutoCloseable> waiter = queue(call == OwnerCall.TRUNCATE
          ? Admission.NODE
          : Admission.PAGE, first);
      proceeds(waiter, () -> call.run(owner, first));
      owner.close();
      admitted(waiter).close();
    }
  }

  @Test
  @Verifies("TXN-105")
  void readersSessionsAndOtherResourcesProceedWhileWritersWait() throws Exception {
    createResource("other");
    try (JsonNodeTrx owner = first.beginNodeTrx()) {
      final Future<AutoCloseable> onFirst = queue(Admission.PAGE, first);
      final Future<AutoCloseable> onSecond = queue(Admission.PAGE, second);
      proceeds(onFirst, () -> {
        for (final JsonResourceSession session : List.of(first, second)) {
          assertEquals(1, storedValue(session, 1));
          try (StorageEngineReader reader = session.beginStorageEngineReader(1);
              PathSummaryReader summary = session.openPathSummary(1)) {
            assertEquals(1, reader.getRevisionNumber());
            assertTrue(summary.moveToDocumentRoot());
          }
          assertTrue(session.hasRunningNodeWriteTrx());
          assertTrue(session.getHistory().size() == 1);
        }
        try (Database<JsonResourceSession> third = Databases.openJsonDatabase(path);
            JsonResourceSession session = third.beginResourceSession(RESOURCE)) {
          assertEquals(1, storedValue(session, 1));
        }
        try (JsonResourceSession other = secondDatabase.beginResourceSession("other");
            JsonNodeTrx writer = other.beginNodeTrx()) {
          setValue(writer, 9);
          writer.commit();
        }
        createResource("created");
        firstDatabase.removeResource("created");
      });
      assertFalse(onSecond.isDone());
      owner.close();
      admitted(onFirst).close();
      admitted(onSecond).close();
    }
  }

  @Test
  @Verifies("TXN-105")
  void theDerivedIndexWorkerProceedsWhileAWriterWaits() throws Exception {
    firstDatabase.createResource(ResourceConfiguration.newBuilder("temporal").validTimePaths("lo", "hi").build());
    try (JsonResourceSession session = firstDatabase.beginResourceSession("temporal")) {
      try (JsonNodeTrx writer = session.beginNodeTrx()) {
        writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader("""
            [{"g":1,"n":10,"lo":"2024-01-01T00:00:00Z","hi":"2025-01-01T00:00:00Z"}]
            """), JsonNodeTrx.Commit.NO);
        final JsonIndexController indexes = session.getWtxIndexController(writer.getRevisionNumber());
        indexes.createIndexes(Set.of(IndexDefs.createProjectionIdxDef(parse("/[]", PathParser.Type.JSON),
            List.of(parse("/[]/g", PathParser.Type.JSON), parse("/[]/n", PathParser.Type.JSON),
                parse("/[]/lo", PathParser.Type.JSON), parse("/[]/hi", PathParser.Type.JSON)),
            List.of(Type.LON, Type.LON, Type.STR, Type.STR), 0, IndexDef.DbType.JSON)), writer);
        TemporalAggregateDeclarations.declare(indexes, writer, "/[]", List.of("g"), List.of("sum(n)"));
        writer.commit();
      }
      DerivedIndexTestSupport.await(session);
      final DerivedIndexMaintainer.Resource derived =
          Objects.requireNonNull(((AbstractResourceSession<?, ?>) session).getDerivedResource());
      try (JsonNodeTrx owner = session.beginNodeTrx()) {
        final Future<AutoCloseable> waiter = queue(Admission.PAGE, session);
        proceeds(waiter, () -> {
          owner.moveToDocumentRoot();
          owner.moveToFirstChild();
          owner.insertSubtreeAsFirstChild(JsonShredder.createStringReader("""
              {"g":1,"n":20,"lo":"2024-01-01T00:00:00Z","hi":"2025-01-01T00:00:00Z"}
              """), JsonNodeTrx.Commit.NO);
          owner.commit();
          DerivedIndexTestSupport.await(session);
          assertEquals(2, derived.maintainedRevision());
        });
        owner.close();
        admitted(waiter).close();
      }
    }
  }

  @Test
  @Verifies("TXN-105")
  void theOwnerCommitsWhileABackupWaitsForItsWriter() throws Exception {
    final Path target = directory.resolve("backup");
    try (JsonNodeTrx owner = first.beginNodeTrx()) {
      final Future<BackupManager.BackupSummary> backup =
          threads.submit(() -> BackupManager.backupDatabase(path, target));
      awaitQueued(first, 1, backup);
      setValue(owner, 7);
      owner.commit();
      assertFalse(backup.isDone(), "the backup copies only once the writer has finished");
      owner.close();
      assertEquals(1, backup.get(LIVENESS_SECONDS, TimeUnit.SECONDS).resourcesCopied());
    }
  }

  // ------------------------------------------------------------------- clause 2: the order of turns

  @ParameterizedTest
  @EnumSource(Admission.class)
  @Verifies("TXN-105")
  void aWriterThatClosesAndBeginsAgainQueuesBehindTheWriterThatWaits(final Admission admission) throws Exception {
    for (int round = 0; round < 25; round++) {
      final List<String> turns = Collections.synchronizedList(new ArrayList<>());
      final JsonNodeTrx owner = first.beginNodeTrx();
      final Future<?> waiter = threads.submit(() -> {
        try (AutoCloseable writer = admission.begin(second)) {
          turns.add("waited");
        }
        return null;
      });
      awaitQueued(first, 1, waiter);
      owner.close();
      try (AutoCloseable again = admission.begin(first)) {
        turns.add("again");
      }
      waiter.get(LIVENESS_SECONDS, TimeUnit.SECONDS);
      assertEquals(List.of("waited", "again"), turns, "round " + round);
    }
  }

  @Test
  @Verifies("TXN-105")
  void everyOneOfManyWritersThatTryAgainGetsItsTurn() throws Exception {
    final int writers = 6;
    final int turnsEach = 5;
    final List<Integer> turns = Collections.synchronizedList(new ArrayList<>());
    final AtomicInteger writing = new AtomicInteger(writers);
    final List<Future<?>> running = new ArrayList<>();
    final JsonNodeTrx owner = first.beginNodeTrx();
    for (int index = 0; index < writers; index++) {
      final int writer = index;
      final JsonResourceSession session = index % 2 == 0
          ? first
          : second;
      running.add(threads.submit(() -> {
        for (int turn = 0; turn < turnsEach; turn++) {
          try (JsonNodeTrx transaction = beginAgainUntilAdmitted(session)) {
            turns.add(writer);
            final boolean lastTurn = turn == turnsEach - 1;
            final int others = (lastTurn
                ? writing.decrementAndGet()
                : writing.get() - 1);
            // The others have to wait before this turn ends, so whose turn is next is decided.
            awaitQueueLength(session, others);
            setValue(transaction, value(transaction) + 1);
            transaction.commit();
          }
        }
        return null;
      }));
      awaitQueued(first, index + 1, running.get(index));
    }
    owner.close();
    for (final Future<?> writer : running) {
      writer.get(LIVENESS_SECONDS, TimeUnit.SECONDS);
    }
    final List<Integer> expected = new ArrayList<>();
    for (int turn = 0; turn < turnsEach; turn++) {
      for (int writer = 0; writer < writers; writer++) {
        expected.add(writer);
      }
    }
    assertEquals(expected, turns);
    assertEquals(1 + writers * turnsEach, storedValue(first, first.getMostRecentRevisionNumber()),
        "no writer's change is lost");
  }

  // ------------------------------------------------- clauses 3 and 4: waits that end without a turn

  /**
   * One owner and three waits: on a session that closes, on one that stays open, and one with a
   * longer bound behind both. The first two reach their bound of TXN-102, so this test lasts that
   * long.
   */
  @Test
  @Verifies("TXN-105")
  void aTimeoutTellsTheClosedSessionAndLeavesTheOthersTheirTurn() throws Exception {
    final Database<JsonResourceSession> thirdDatabase = Databases.openJsonDatabase(path);
    try (thirdDatabase; JsonNodeTrx owner = second.beginNodeTrx()) {
      final JsonResourceSession closing = thirdDatabase.beginResourceSession(RESOURCE);
      final Future<AutoCloseable> onClosing = queue(Admission.NODE, closing);
      final Future<AutoCloseable> onOpen = queue(Admission.NODE, first);
      final Future<AutoCloseable> patient = queue(Admission.PAGE, first);
      proceeds(onClosing, closing::close);
      assertTrue(closing.isClosed());

      assertInstanceOf(IllegalStateException.class, failureOf(onClosing));
      final Throwable timeout = assertInstanceOf(SirixUsageException.class, failureOf(onOpen));
      assertTrue(timeout.getMessage().contains("No read-write transaction available"), timeout.getMessage());

      assertFalse(patient.isDone(), "the longer bound still runs");
      setValue(owner, 7);
      owner.commit();
      owner.close();
      admitted(patient).close();
    }
    assertPermitIsFree();
  }

  /**
   * The close waits for a listener that still runs, so the session is closing for longer than the
   * bound.
   */
  @Test
  @Verifies("TXN-105")
  void aTimeoutTellsThatTheSessionIsClosing() throws Exception {
    final AbstractResourceSession<?, ?> closing = (AbstractResourceSession<?, ?>) first;
    closing.getNotifications().setCloseTimeout(Duration.ofSeconds(LIVENESS_SECONDS));
    final CountDownLatch notified = new CountDownLatch(1);
    final CountDownLatch endOfNotification = new CountDownLatch(1);
    closing.addRevisionListener(revision -> {
      notified.countDown();
      try {
        endOfNotification.await();
      } catch (final InterruptedException e) {
        Thread.currentThread().interrupt();
      }
    });
    try (JsonNodeTrx writer = first.beginNodeTrx()) {
      setValue(writer, 7);
      writer.commit();
    }
    try (JsonNodeTrx owner = second.beginNodeTrx()) {
      assertTrue(notified.await(LIVENESS_SECONDS, TimeUnit.SECONDS));
      final Future<AutoCloseable> onClosing = queue(Admission.NODE, first);
      final CompletableFuture<Thread> closer = new CompletableFuture<>();
      final Future<?> close = threads.submit(() -> {
        closer.complete(Thread.currentThread());
        first.close();
      });
      while (closer.get().getState() == Thread.State.RUNNABLE) {
        Thread.onSpinWait();
      }

      assertInstanceOf(IllegalStateException.class, failureOf(onClosing));
      assertFalse(first.isClosed(), "test setup: the session was still closing");
      endOfNotification.countDown();
      close.get(LIVENESS_SECONDS, TimeUnit.SECONDS);
      assertTrue(first.isClosed());
    } finally {
      endOfNotification.countDown();
    }
    assertPermitIsFree();
  }

  @ParameterizedTest
  @EnumSource(Admission.class)
  @Verifies("TXN-105")
  void aWriterOfAClosedSessionPassesItsTurnOn(final Admission admission) throws Exception {
    try (JsonNodeTrx owner = second.beginNodeTrx()) {
      final Future<AutoCloseable> onClosing = queue(admission, first);
      final Future<AutoCloseable> behind = queue(Admission.PAGE, second);
      proceeds(onClosing, first::close);
      owner.close();
      assertInstanceOf(IllegalStateException.class, failureOf(onClosing));
      admitted(behind).close();
    }
    assertPermitIsFree();
  }

  @ParameterizedTest
  @EnumSource(Admission.class)
  @Verifies("TXN-105")
  void anInterruptedWriterReportsItAndCanStillCloseItsSession(final Admission admission) throws Exception {
    try (JsonNodeTrx owner = second.beginNodeTrx()) {
      final CompletableFuture<Thread> caller = new CompletableFuture<>();
      final Future<Boolean> interrupted = threads.submit(() -> {
        caller.complete(Thread.currentThread());
        final SirixThreadedException report = assertThrows(SirixThreadedException.class, () -> admission.begin(first));
        assertInstanceOf(InterruptedException.class, report.getCause());
        final boolean status = Thread.currentThread().isInterrupted();
        first.close();
        return status;
      });
      awaitQueued(second, 1, interrupted);
      final Future<AutoCloseable> behind = queue(Admission.PAGE, second);
      caller.get(LIVENESS_SECONDS, TimeUnit.SECONDS).interrupt();
      assertFalse(interrupted.get(LIVENESS_SECONDS, TimeUnit.SECONDS));
      assertTrue(first.isClosed());
      assertFalse(behind.isDone(), "an interruption hands nobody the permit");
      owner.close();
      admitted(behind).close();
    }
    assertPermitIsFree();
  }

  @Test
  @Verifies("TXN-105")
  void aBackupInterruptedWhileItWaitsStaysInterruptedAndCanBeRepeated() throws Exception {
    final Path target = directory.resolve("backup");
    try (JsonNodeTrx owner = first.beginNodeTrx()) {
      final CompletableFuture<Thread> caller = new CompletableFuture<>();
      final Future<Boolean> backup = threads.submit(() -> {
        caller.complete(Thread.currentThread());
        assertThrows(SirixThreadedException.class, () -> BackupManager.backupDatabase(path, target));
        return Thread.interrupted();
      });
      awaitQueued(first, 1, backup);
      caller.get(LIVENESS_SECONDS, TimeUnit.SECONDS).interrupt();
      assertTrue(backup.get(LIVENESS_SECONDS, TimeUnit.SECONDS), "the caller must learn of the interruption");
      assertFalse(Files.exists(target), "an interrupted backup removes its partial target");
      setValue(owner, 7);
      owner.commit();
    }
    assertEquals(1, BackupManager.backupDatabase(path, target).resourcesCopied());
  }

  // ------------------------------------------------------------------ clause 5: asking is not taking

  @Test
  @Verifies("TXN-105")
  void askingWhetherAWriterRunsNeverReportsAnotherCallThatAsks() throws Exception {
    final CountDownLatch start = new CountDownLatch(1);
    final List<Future<Integer>> asking = new ArrayList<>();
    for (int thread = 0; thread < 4; thread++) {
      final JsonResourceSession session = thread % 2 == 0
          ? first
          : second;
      asking.add(threads.submit(() -> {
        start.await();
        int reported = 0;
        for (int call = 0; call < 100_000; call++) {
          if (session.hasRunningNodeWriteTrx()) {
            reported++;
          }
        }
        return reported;
      }));
    }
    start.countDown();
    for (final Future<Integer> calls : asking) {
      assertEquals(0, calls.get(LIVENESS_SECONDS, TimeUnit.SECONDS), "no writer ran");
    }
    try (JsonNodeTrx owner = first.beginNodeTrx()) {
      assertTrue(second.hasRunningNodeWriteTrx());
    }
    assertFalse(second.hasRunningNodeWriteTrx());
  }

  // --------------------------------------------------------------------------------------- support

  private interface Call {
    void run() throws Exception;
  }

  /** Runs {@code call}, which must finish while {@code waiter} is still waiting. */
  private static void proceeds(final Future<?> waiter, final Call call) throws Exception {
    assertFalse(waiter.isDone(), "test setup: the writer waits");
    call.run();
    assertFalse(waiter.isDone(), "the call finished only once the waiting writer had given up");
  }

  private Future<AutoCloseable> queue(final Admission admission, final JsonResourceSession session) {
    final int before = queueLength(session);
    final Future<AutoCloseable> waiter = threads.submit(() -> admission.begin(session));
    awaitQueued(session, before + 1, waiter);
    return waiter;
  }

  private static int queueLength(final JsonResourceSession session) {
    return ((AbstractResourceSession<?, ?>) session).writeLock.getQueueLength();
  }

  private static void awaitQueued(final JsonResourceSession session, final int expected, final Future<?> waiter) {
    while (queueLength(session) != expected) {
      assertFalse(waiter.isDone(), "the call did not wait for the writer permit");
      Thread.onSpinWait();
    }
  }

  private static void awaitQueueLength(final JsonResourceSession session, final int expected) {
    final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(LIVENESS_SECONDS);
    while (queueLength(session) != expected) {
      assertTrue(System.nanoTime() < deadline, "the other writers never waited");
      Thread.onSpinWait();
    }
  }

  private static JsonNodeTrx beginAgainUntilAdmitted(final JsonResourceSession session) {
    while (true) {
      try {
        return session.beginNodeTrx();
      } catch (final SirixUsageException refused) {
        assertTrue(refused.getMessage().contains("No read-write transaction available"), refused.getMessage());
      }
    }
  }

  private static AutoCloseable admitted(final Future<AutoCloseable> waiter) throws Exception {
    return waiter.get(LIVENESS_SECONDS, TimeUnit.SECONDS);
  }

  private static Throwable failureOf(final Future<AutoCloseable> waiter) {
    return assertThrows(ExecutionException.class, () -> waiter.get(LIVENESS_SECONDS, TimeUnit.SECONDS)).getCause();
  }

  private void assertPermitIsFree() {
    assertEquals(0, queueLength(second), "no wait leaves its place behind");
    try (JsonNodeTrx writer = second.beginNodeTrx()) {
      setValue(writer, 11);
      writer.commit();
    }
    assertEquals(11, storedValue(second, second.getMostRecentRevisionNumber()));
  }

  private void createResource(final String name) {
    firstDatabase.createResource(ResourceConfiguration.newBuilder(name).build());
    try (JsonResourceSession session = firstDatabase.beginResourceSession(name);
        JsonNodeTrx writer = session.beginNodeTrx()) {
      writer.insertNumberValueAsFirstChild(1);
      writer.commit();
    }
  }

  private void commitValues(final int... values) {
    try (JsonNodeTrx writer = first.beginNodeTrx()) {
      for (final int value : values) {
        setValue(writer, value);
        writer.commit();
      }
    }
  }

  private static void setValue(final JsonNodeTrx writer, final int value) {
    writer.moveToDocumentRoot();
    writer.moveToFirstChild();
    writer.setNumberValue(value);
  }

  private static int value(final JsonNodeReadOnlyTrx reader) {
    reader.moveToDocumentRoot();
    reader.moveToFirstChild();
    return reader.getNumberValue().intValue();
  }

  private static int storedValue(final JsonResourceSession session, final int revision) {
    try (JsonNodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx(revision)) {
      return value(reader);
    }
  }
}
