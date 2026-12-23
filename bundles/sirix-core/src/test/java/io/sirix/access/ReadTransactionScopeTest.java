package io.sirix.access;

import io.sirix.JsonTestHelper;
import io.sirix.JsonTestHelper.PATHS;
import io.sirix.api.Database;
import io.sirix.api.StorageEngineReader;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.axis.temporal.PrefetchedAllTimeAxis;
import java.time.Duration;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Supplier;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** QRY-802: which read transactions the release of a failed query closes, and when. */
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
    final ReadTransactionScope scope = new ReadTransactionScope();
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
    new ReadTransactionScope().run(() -> succeeded.set(session.beginNodeReadOnlyTrx()));
    final ReadTransactionScope failed = new ReadTransactionScope();
    failed.run(() -> session.beginNodeReadOnlyTrx());
    failed.release(failure);
    assertFalse(succeeded.get().isClosed());
    assertEquals(1, session.activeTrxCount());
  }

  @Test
  void aWriterBegunInTheScopeStaysWithItsOwner() {
    final ReadTransactionScope scope = new ReadTransactionScope();
    scope.run(() -> session.beginNodeTrx());
    scope.release(failure);
    assertTrue(session.hasRunningNodeWriteTrx());
    session.getNodeTrx().orElseThrow().close();
  }

  /** The query context's derived-aggregate readers are of this kind and serve later queries. */
  @Test
  void aPageLevelReaderBegunInTheScopeStaysWithItsHolder() {
    final ReadTransactionScope scope = new ReadTransactionScope();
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
    final ReadTransactionScope scope = new ReadTransactionScope();
    scope.run(() -> {
      session.beginNodeReadOnlyTrx();
      session.close();
    });
    scope.release(failure);
    assertEquals(0, failure.getSuppressed().length);
  }

  @Test
  void releaseWaitsForARunningTaskAndThenClosesWhatItOpened() throws Exception {
    final ReadTransactionScope scope = new ReadTransactionScope();
    final CountDownLatch running = new CountDownLatch(1);
    final CountDownLatch proceed = new CountDownLatch(1);
    final AtomicBoolean usableInTask = new AtomicBoolean();
    final AtomicReference<CompletableFuture<JsonNodeReadOnlyTrx>> task = new AtomicReference<>();
    scope.run(() -> task.set(CompletableFuture.supplyAsync(ReadTransactionScope.carry(() -> {
      final JsonNodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx();
      running.countDown();
      await(proceed);
      usableInTask.set(!reader.isClosed() && reader.moveToFirstChild());
      return reader;
    }), Thread::startVirtualThread)));
    await(running);

    final Thread releasing = Thread.ofPlatform().start(() -> scope.release(failure));
    assertTimeoutPreemptively(HANG, () -> {
      while (releasing.getState() != Thread.State.WAITING) {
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
    final ReadTransactionScope scope = new ReadTransactionScope();
    final CountDownLatch running = new CountDownLatch(1);
    final CountDownLatch proceed = new CountDownLatch(1);
    scope.run(() -> Thread.startVirtualThread(ReadTransactionScope.carry(() -> {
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
    final ReadTransactionScope scope = new ReadTransactionScope();
    final AtomicReference<Supplier<JsonNodeReadOnlyTrx>> task = new AtomicReference<>();
    scope.run(() -> task.set(ReadTransactionScope.carry(() -> session.beginNodeReadOnlyTrx())));
    scope.release(failure);
    assertThrows(IllegalStateException.class, () -> task.get().get());
    assertEquals(0, session.activeTrxCount());
  }

  @Test
  void aFailedTaskDoesNotBlockTheRelease() {
    final ReadTransactionScope scope = new ReadTransactionScope();
    final RuntimeException taskFailure = new IllegalArgumentException("task");
    final Runnable task = () -> {
      session.beginNodeReadOnlyTrx();
      throw taskFailure;
    };
    scope.run(() -> {
      final Runnable carried = ReadTransactionScope.carry(task);
      assertSame(taskFailure, assertThrows(IllegalArgumentException.class, carried::run));
    });
    assertTimeoutPreemptively(HANG, () -> scope.release(failure));
    assertEquals(0, session.activeTrxCount());
  }

  @Test
  void lookAheadOfAnAbandonedTemporalAxisIsReleased() {
    final ReadTransactionScope scope = new ReadTransactionScope();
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
    final ReadTransactionScope scope = new ReadTransactionScope();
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
    assertSame(task, ReadTransactionScope.carry(task));
    assertEquals("result", ReadTransactionScope.outside(task));
    final ReadTransactionScope scope = new ReadTransactionScope();
    scope.run(() -> {
      assertSame(scope, ReadTransactionScope.current());
      ReadTransactionScope.outside(() -> {
        assertNull(ReadTransactionScope.current());
        return "";
      });
      assertSame(scope, ReadTransactionScope.current());
      assertEquals("result", ReadTransactionScope.carry(task).get());
    });
    assertNull(ReadTransactionScope.current());
  }

  private static void await(final CountDownLatch latch) {
    try {
      assertTrue(latch.await(30, TimeUnit.SECONDS));
    } catch (final InterruptedException e) {
      throw new AssertionError(e);
    }
  }
}
