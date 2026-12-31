package io.sirix.access;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import io.sirix.JsonTestHelper;
import io.sirix.JsonTestHelper.PATHS;
import io.sirix.api.Database;
import io.sirix.api.StorageEngineReader;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.axis.temporal.PrefetchedAllTimeAxis;
import io.sirix.spec.Verifies;
import java.lang.reflect.Proxy;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Supplier;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.slf4j.LoggerFactory;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** QRY-802 and QRY-806: which read transactions the release of a failed query closes, and when. */
final class ReadTransactionScopeTest {
  private static final Duration HANG = Duration.ofSeconds(30);

  private final RuntimeException failure = new IllegalStateException("query failed");
  private Database<JsonResourceSession> database;
  private JsonResourceSession session;

  @BeforeEach
  void setUp() {
    JsonTestHelper.deleteEverything();
    database = JsonTestHelper.getDatabase(PATHS.PATH1.getFile());
    session = database.beginResourceSession(JsonTestHelper.RESOURCE);
    try (final var writer = session.beginNodeTrx()) {
      writer.insertArrayAsFirstChild();
      writer.commit();
      writer.moveToDocumentRoot();
      writer.moveToFirstChild();
      writer.insertNumberValueAsFirstChild(1);
      writer.commit();
    }
  }

  @AfterEach
  void tearDown() {
    JsonTestHelper.deleteEverything();
  }

  @Test
  void releaseClosesWhatTheScopeStillHoldsAndNothingElse() {
    final JsonNodeReadOnlyTrx earlier = session.beginNodeReadOnlyTrx();
    final ReadTransactionScope scope = new ReadTransactionScope(HANG);
    final AtomicReference<JsonNodeReadOnlyTrx> opened = new AtomicReference<>();
    final AtomicReference<JsonNodeReadOnlyTrx> atInstant = new AtomicReference<>();
    final AtomicReference<JsonNodeReadOnlyTrx> longLived = new AtomicReference<>();
    final AtomicReference<JsonNodeReadOnlyTrx> shared = new AtomicReference<>();
    scope.run(() -> {
      session.beginNodeReadOnlyTrx().close();
      opened.set(session.beginNodeReadOnlyTrx(1));
      atInstant.set(session.beginNodeReadOnlyTrx(earlier.getRevisionTimestamp()));
      longLived.set(ReadTransactionScope.outside(() -> session.beginNodeReadOnlyTrx()));
      shared.set(session.getOrCreateSharedReadOnlyTrx(2));
    });
    final JsonNodeReadOnlyTrx later = session.beginNodeReadOnlyTrx();
    assertFalse(opened.get().isClosed());

    scope.release(failure);

    assertTrue(opened.get().isClosed());
    assertTrue(atInstant.get().isClosed());
    for (final JsonNodeReadOnlyTrx survivor : new JsonNodeReadOnlyTrx[] {earlier, longLived.get(), shared.get(),
        later}) {
      assertFalse(survivor.isClosed());
      assertTrue(survivor.moveToFirstChild());
    }
    assertEquals(4, session.activeTrxCount());
    assertSame(shared.get(), session.getOrCreateSharedReadOnlyTrx(2));
    assertEquals(0, failure.getSuppressed().length);
    assertFalse(session.isClosed());
  }

  @Test
  void aScopeThatIsNotReleasedLeavesItsTransactionsOpen() {
    final AtomicReference<JsonNodeReadOnlyTrx> succeeded = new AtomicReference<>();
    new ReadTransactionScope(HANG).run(() -> succeeded.set(session.beginNodeReadOnlyTrx()));
    final ReadTransactionScope failed = new ReadTransactionScope(HANG);
    failed.run(() -> session.beginNodeReadOnlyTrx());
    failed.release(failure);
    assertFalse(succeeded.get().isClosed());
    assertEquals(1, session.activeTrxCount());
  }

  @Test
  void aWriterBegunInTheScopeStaysWithItsOwner() {
    final ReadTransactionScope scope = new ReadTransactionScope(HANG);
    scope.run(() -> session.beginNodeTrx());
    scope.release(failure);
    assertTrue(session.hasRunningNodeWriteTrx());
    session.getNodeTrx().orElseThrow().close();
  }

  /** The query context's derived-aggregate readers are of this kind and serve later queries. */
  @Test
  void aPageLevelReaderBegunInTheScopeStaysWithItsHolder() {
    final ReadTransactionScope scope = new ReadTransactionScope(HANG);
    final AtomicReference<StorageEngineReader> held = new AtomicReference<>();
    scope.run(() -> {
      held.set(session.beginStorageEngineReader());
      session.beginNodeReadOnlyTrx();
    });
    scope.release(failure);
    assertFalse(held.get().isClosed());
    assertEquals(2, held.get().getRevisionNumber());
    held.get().close();
  }

  @Test
  void releaseIgnoresASessionClosedByTheFailureItself() {
    final ReadTransactionScope scope = new ReadTransactionScope(HANG);
    scope.run(() -> {
      session.beginNodeReadOnlyTrx();
      session.close();
    });
    scope.release(failure);
    assertEquals(0, failure.getSuppressed().length);
  }

  @Test
  void releaseWaitsForARunningTaskAndThenClosesWhatItOpened() throws Exception {
    final ReadTransactionScope scope = new ReadTransactionScope(HANG);
    final CountDownLatch running = new CountDownLatch(1);
    final CountDownLatch proceed = new CountDownLatch(1);
    final AtomicBoolean usableInTask = new AtomicBoolean();
    final AtomicReference<CompletableFuture<JsonNodeReadOnlyTrx>> task = new AtomicReference<>();
    scope.run(() -> task.set(
        CompletableFuture.supplyAsync(ReadTransactionScope.carry("read", 2, session.getResourceConfig(), () -> {
          final JsonNodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx();
          running.countDown();
          await(proceed);
          usableInTask.set(!reader.isClosed() && reader.moveToFirstChild());
          return reader;
        }), Thread::startVirtualThread)));
    await(running);

    final Thread releasing = Thread.ofPlatform().start(() -> scope.release(failure));
    assertTimeoutPreemptively(HANG, () -> {
      while (releasing.getState() != Thread.State.TIMED_WAITING) {
        assertTrue(releasing.isAlive(), "The release must wait for the running task");
        Thread.onSpinWait();
      }
    });
    // An interrupt neither abandons the wait nor gets lost.
    final AtomicBoolean stillWaiting = new AtomicBoolean();
    releasing.interrupt();
    stillWaiting.set(!releasing.join(Duration.ofMillis(100)));
    proceed.countDown();
    assertTrue(releasing.join(HANG));

    assertTrue(stillWaiting.get());
    assertTrue(usableInTask.get());
    assertTrue(task.get().get(30, TimeUnit.SECONDS).isClosed());
    assertEquals(0, session.activeTrxCount());
  }

  @Test
  void anInterruptDuringTheWaitIsRestored() throws Exception {
    final ReadTransactionScope scope = new ReadTransactionScope(HANG);
    final CountDownLatch running = new CountDownLatch(1);
    final CountDownLatch proceed = new CountDownLatch(1);
    scope.run(() -> Thread.startVirtualThread(ReadTransactionScope.carry("read", 2, session.getResourceConfig(), () -> {
      running.countDown();
      await(proceed);
    })));
    await(running);
    final AtomicBoolean interrupted = new AtomicBoolean();
    final Thread releasing = Thread.ofPlatform().start(() -> {
      Thread.currentThread().interrupt();
      scope.release(failure);
      interrupted.set(Thread.currentThread().isInterrupted());
    });
    assertFalse(releasing.join(Duration.ofMillis(100)));
    proceed.countDown();
    assertTrue(releasing.join(HANG));
    assertTrue(interrupted.get());
  }

  @Test
  void aTaskThatStartsAfterTheReleaseOpensNothing() {
    final ReadTransactionScope scope = new ReadTransactionScope(HANG);
    final AtomicReference<Supplier<JsonNodeReadOnlyTrx>> task = new AtomicReference<>();
    scope.run(() -> task.set(
        ReadTransactionScope.carry("read", 2, session.getResourceConfig(), () -> session.beginNodeReadOnlyTrx())));
    scope.release(failure);
    assertThrows(IllegalStateException.class, () -> task.get().get());
    assertEquals(0, session.activeTrxCount());
  }

  @Test
  void aFailedTaskDoesNotBlockTheRelease() {
    final ReadTransactionScope scope = new ReadTransactionScope(HANG);
    final RuntimeException taskFailure = new IllegalArgumentException("task");
    final Runnable task = () -> {
      session.beginNodeReadOnlyTrx();
      throw taskFailure;
    };
    scope.run(() -> {
      final Runnable carried = ReadTransactionScope.carry("read", 2, session.getResourceConfig(), task);
      assertSame(taskFailure, assertThrows(IllegalArgumentException.class, carried::run));
    });
    assertTimeoutPreemptively(HANG, () -> scope.release(failure));
    assertEquals(0, session.activeTrxCount());
  }

  @Test
  void lookAheadOfAnAbandonedTemporalAxisIsReleased() {
    final ReadTransactionScope scope = new ReadTransactionScope(HANG);
    scope.run(() -> {
      final JsonNodeReadOnlyTrx start = session.beginNodeReadOnlyTrx();
      final var axis = new PrefetchedAllTimeAxis<>(session, start);
      assertNotNull(axis.next());
    });
    scope.release(failure);
    assertEquals(0, session.activeTrxCount());
  }

  @Test
  void transactionsOnEverySessionAreReleased() {
    final ReadTransactionScope scope = new ReadTransactionScope(HANG);
    final var databaseTwo = JsonTestHelper.getDatabase(PATHS.PATH2.getFile());
    final JsonResourceSession second = databaseTwo.beginResourceSession(JsonTestHelper.RESOURCE);
    scope.run(() -> {
      session.beginNodeReadOnlyTrx();
      second.beginNodeReadOnlyTrx();
      session.beginNodeReadOnlyTrx();
    });
    scope.release(failure);
    assertEquals(0, session.activeTrxCount());
    assertEquals(0, second.activeTrxCount());
    assertEquals(0, failure.getSuppressed().length);
  }

  @Test
  void codeOutsideAnyScopeIsUnaffected() {
    assertNull(ReadTransactionScope.current());
    final Supplier<String> task = () -> "result";
    assertSame(task, ReadTransactionScope.carry("read", 2, session.getResourceConfig(), task));
    assertEquals("result", ReadTransactionScope.outside(task));
    final ReadTransactionScope scope = new ReadTransactionScope(HANG);
    scope.run(() -> {
      assertSame(scope, ReadTransactionScope.current());
      ReadTransactionScope.outside(() -> {
        assertNull(ReadTransactionScope.current());
        return "";
      });
      assertSame(scope, ReadTransactionScope.current());
      assertEquals("result", ReadTransactionScope.carry("read", 2, session.getResourceConfig(), task).get());
    });
    assertNull(ReadTransactionScope.current());
  }

  @Test
  @Verifies("QRY-806")
  void aTaskThatOutlastsTheBoundIsNamedAndTheLastOneClosesEverything() throws Exception {
    final ReadTransactionScope scope = new ReadTransactionScope(Duration.ofMillis(20));
    final AtomicReference<JsonNodeReadOnlyTrx> ofTheQuery = new AtomicReference<>();
    scope.run(() -> ofTheQuery.set(session.beginNodeReadOnlyTrx()));
    final Stalled first = new Stalled(scope, "first read", 1);
    final Stalled second = new Stalled(scope, "second read", 2);

    final String resource = " of resource '" + JsonTestHelper.RESOURCE + "'";
    assertEquals(List.of("first read of revision 1" + resource, "second read of revision 2" + resource),
        scope.release(failure));
    assertFalse(ofTheQuery.get().isClosed());

    final JsonNodeReadOnlyTrx openedLate = first.finish();
    assertEquals(List.of("second read of revision 2" + resource), scope.awaitTasks(0));
    assertFalse(openedLate.isClosed());
    assertTrue(ofTheQuery.get().moveToFirstChild());

    final JsonNodeReadOnlyTrx openedLast = second.finish();
    assertEquals(List.of(), scope.awaitTasks(HANG.toNanos()));
    for (final JsonNodeReadOnlyTrx reader : List.of(ofTheQuery.get(), openedLate, openedLast)) {
      assertTrue(reader.isClosed());
    }
    assertEquals(0, session.activeTrxCount());
    assertEquals(0, failure.getSuppressed().length);
  }

  /**
   * The end of the shell closes the stores when no task runs, so the closing must be over by then.
   */
  @Test
  @Verifies("QRY-806")
  void theLastTaskRunsUntilTheTransactionsAreClosed() {
    final ReadTransactionScope scope = new ReadTransactionScope(Duration.ZERO);
    final CountDownLatch closing = new CountDownLatch(1);
    final CountDownLatch proceed = new CountDownLatch(1);
    final AtomicReference<Throwable> reported = new AtomicReference<>();
    scope.enlist((closed, ended) -> {
      reported.set(ended);
      closing.countDown();
      await(proceed);
      throw new IllegalArgumentException("close failed");
    });
    final Stalled task = new Stalled(scope, "read", 2);
    assertEquals(1, scope.release(failure).size());
    task.proceed.countDown();
    await(closing);
    assertSame(failure, reported.get());
    assertEquals(1, scope.awaitTasks(TimeUnit.MILLISECONDS.toNanos(20)).size());
    proceed.countDown();
    assertEquals(List.of(), scope.awaitTasks(HANG.toNanos()));
  }

  @Test
  @Verifies("QRY-806")
  void onceAWaitReachedTheBoundNoOtherFollowsUntilTheTasksEnd() throws Exception {
    final ReadTransactionScope scope = new ReadTransactionScope(HANG);
    assertEquals(HANG.toNanos(), scope.remainingWaitNanos());
    scope.waitExpired();
    assertEquals(HANG.toNanos(), scope.remainingWaitNanos(), "The tasks had ended when the wait gave up");

    final Stalled task = new Stalled(scope, "read", 2);
    scope.waitExpired();
    assertEquals(0, scope.remainingWaitNanos());
    task.finish();
    assertEquals(List.of(), scope.awaitTasks(HANG.toNanos()));
    assertEquals(HANG.toNanos(), scope.remainingWaitNanos());
  }

  @Test
  @Verifies("QRY-806")
  void anInterruptDoesNotShortenAWaitThatExpires() {
    final Duration bound = Duration.ofMillis(200);
    final ReadTransactionScope scope = new ReadTransactionScope(bound);
    final Stalled task = new Stalled(scope, "read", 2);
    Thread.currentThread().interrupt();
    final long started = System.nanoTime();
    assertEquals(1, scope.release(failure).size());
    final long waited = System.nanoTime() - started;
    assertTrue(Thread.interrupted());
    assertTrue(waited >= bound.toNanos(), "waited " + waited);
    task.proceed.countDown();
    assertEquals(List.of(), scope.awaitTasks(HANG.toNanos()));
  }

  @SuppressWarnings("java:S2093") // the finally block detaches a log appender, which is no resource
  @Test
  @Verifies("QRY-806")
  void aStalledLookAheadHoldsNeitherTheAxisNorTheReleaseBeyondTheBound() {
    final ReadTransactionScope scope = new ReadTransactionScope(Duration.ofMillis(20));
    final CountDownLatch stalled = new CountDownLatch(1);
    final CountDownLatch proceed = new CountDownLatch(1);
    final JsonResourceSession stalling = (JsonResourceSession) Proxy.newProxyInstance(getClass().getClassLoader(),
        new Class<?>[] {JsonResourceSession.class}, (proxy, method, arguments) -> {
          if (method.getName().equals("beginNodeReadOnlyTrx") && arguments != null
              && Integer.valueOf(2).equals(arguments[0])) {
            stalled.countDown();
            await(proceed);
          }
          return method.invoke(session, arguments);
        });
    final ListAppender<ILoggingEvent> log = new ListAppender<>();
    log.start();
    final Logger logger = (Logger) LoggerFactory.getLogger("io.sirix.axis.temporal.RevisionPrefetcher");
    logger.addAppender(log);
    try {
      // The axis itself would wait for 30 seconds.
      assertTimeoutPreemptively(Duration.ofSeconds(20), () -> scope.run(() -> {
        final JsonNodeReadOnlyTrx start = session.beginNodeReadOnlyTrx();
        final var axis = new PrefetchedAllTimeAxis<>(stalling, start);
        assertNotNull(axis.next());
        await(stalled);
        axis.close();
        assertEquals(0, scope.remainingWaitNanos());
      }));
    } finally {
      logger.detachAppender(log);
    }
    assertEquals(1, log.list.size());
    assertEquals(Level.WARN, log.list.getFirst().getLevel());
    assertTrue(log.list.getFirst().getFormattedMessage().contains("within 20ms"), log.list.toString());
    assertEquals(List.of("look-ahead read of revision 2 of resource '" + JsonTestHelper.RESOURCE + "'"),
        scope.release(failure));
    proceed.countDown();
    assertEquals(List.of(), scope.awaitTasks(HANG.toNanos()));
    assertEquals(0, session.activeTrxCount());
  }

  @Test
  void aNegativeBoundIsRejected() {
    final Duration negative = Duration.ofNanos(-1);
    assertThrows(IllegalArgumentException.class, () -> new ReadTransactionScope(negative));
  }

  /** A running task of {@code scope} that opens a reader once the test lets it. */
  private final class Stalled {
    private final CountDownLatch proceed = new CountDownLatch(1);
    private final CompletableFuture<JsonNodeReadOnlyTrx> opened;

    Stalled(final ReadTransactionScope scope, final String purpose, final int revision) {
      final CountDownLatch running = new CountDownLatch(1);
      final AtomicReference<Supplier<JsonNodeReadOnlyTrx>> task = new AtomicReference<>();
      scope.run(() -> task.set(ReadTransactionScope.carry(purpose, revision, session.getResourceConfig(), () -> {
        running.countDown();
        ReadTransactionScopeTest.await(proceed);
        return session.beginNodeReadOnlyTrx(revision);
      })));
      opened = CompletableFuture.supplyAsync(task.get(), Thread::startVirtualThread);
      ReadTransactionScopeTest.await(running);
    }

    JsonNodeReadOnlyTrx finish() throws Exception {
      proceed.countDown();
      return opened.get(HANG.toSeconds(), TimeUnit.SECONDS);
    }
  }

  private static void await(final CountDownLatch latch) {
    try {
      assertTrue(latch.await(30, TimeUnit.SECONDS));
    } catch (final InterruptedException e) {
      throw new AssertionError(e);
    }
  }
}
