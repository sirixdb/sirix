package io.sirix.access.trx;

import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.Database;
import io.sirix.api.Transaction;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.exception.SirixException;
import io.sirix.exception.SirixUsageException;
import io.sirix.exception.TransactionCommitException;
import io.sirix.exception.TransactionCommitException.Outcome;
import io.sirix.io.StorageType;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.AdditionalAnswers.delegatesTo;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;

/** JAPI-108: the caller's receipt and independent resource histories agree. */
final class TransactionFailureConformanceTest {
  @Test
  void cleanupFailuresDoNotPreventOtherCleanupOrReplay(@TempDir final Path root) {
    final Path path = root.resolve("db");
    try (final var db = createDatabase(path, 5); final var manager = new TransactionManagerImpl()) {
      final List<JsonNodeTrx> writers = pendingWriters(db, 5);
      final var truncateFailure = new IllegalStateException("truncate failed");
      final var rollbackFailure = new IllegalStateException("rollback failed");
      final var cause = new IllegalStateException("veto");
      final var earlier = mock(JsonNodeTrx.class, delegatesTo(writers.get(1)));
      final var later = mock(JsonNodeTrx.class, delegatesTo(writers.get(3)));
      doThrow(truncateFailure).when(earlier).truncateTo(0);
      doThrow(rollbackFailure).when(later).rollback();
      veto(writers.get(2), cause);
      final Transaction transaction = manager.beginTransaction()
                                             .add(writers.get(0))
                                             .add(earlier)
                                             .add(writers.get(2))
                                             .add(later)
                                             .add(writers.get(4));
      final TransactionCommitException failure = assertFailure(transaction, 2, Outcome.INCOMPLETE, cause);
      assertEquals(2, failure.getSuppressed().length);
      assertCleanup(failure.getSuppressed()[0], 3, "rollback", rollbackFailure);
      assertCleanup(failure.getSuppressed()[1], 1, "truncate", truncateFailure);
      for (final int i : new int[] {2, 4}) {
        final var writer = writers.get(i);
        writer.moveToDocumentRoot();
        assertFalse(writer.moveToFirstChild());
      }
      assertDoesNotThrow(transaction::close);
      assertDoesNotThrow(manager::close);
      assertDoesNotThrow(manager::close);
      verify(earlier).commit();
      verify(earlier).truncateTo(0);
      verify(later).rollback();
      verify(later, never()).commit();
      // The failed cleanup belongs to the resource owner. Discard its remaining pending changes.
      writers.get(3).rollback();
    }
    assertReopenedHeads(path, 0, 1, 0, 0, 0);
  }

  @Test
  void ambiguousFailureTakesPrecedenceOverCleanupFailure(@TempDir final Path root) {
    final Path path = root.resolve("db");
    try (final var db = createDatabase(path, 4); final var manager = new TransactionManagerImpl()) {
      final var writers = pendingWriters(db, 4);
      final var uncertain = mock(JsonNodeTrx.class, delegatesTo(writers.get(1)));
      // The same exception as a pre-hook veto can occur after publication. The coordinator
      // has no reliable phase information for this decorated writer.
      final var cause = new IllegalStateException("veto");
      doAnswer(invocation -> {
        writers.get(1).commit();
        throw cause;
      }).when(uncertain).commit();
      final var rollbackFailure = new IllegalStateException("rollback failed");
      final var later = mock(JsonNodeTrx.class, delegatesTo(writers.get(2)));
      doThrow(rollbackFailure).when(later).rollback();
      final Transaction transaction =
          manager.beginTransaction().add(writers.get(0)).add(uncertain).add(later).add(writers.get(3));
      final var failure = assertFailure(transaction, 1, Outcome.UNKNOWN, cause);
      assertEquals(1, failure.getSuppressed().length);
      assertCleanup(failure.getSuppressed()[0], 2, "rollback", rollbackFailure);
      writers.get(3).moveToDocumentRoot();
      assertFalse(writers.get(3).moveToFirstChild());
      assertDoesNotThrow(transaction::close);
      assertDoesNotThrow(manager::close);
      verify(uncertain).commit();
      verify(uncertain, never()).rollback();
      verify(later).rollback();
      writers.get(2).rollback();
    }
    assertReopenedHeads(path, 0, 1, 0, 0);
  }

  @Test
  void managerAttemptsEveryPendingTransactionAndAggregatesFailures(@TempDir final Path root) {
    final Path path = root.resolve("db");
    try (final var db = createDatabase(path, 3); final var manager = new TransactionManagerImpl()) {
      final var writers = pendingWriters(db, 3);
      final List<RuntimeException> failuresInOrder = new ArrayList<>();
      final var first = new IllegalStateException("first veto");
      final var second = new IllegalStateException("second veto");
      writers.get(0).addPreCommitHook(view -> {
        failuresInOrder.add(first);
        throw first;
      });
      writers.get(2).addPreCommitHook(view -> {
        failuresInOrder.add(second);
        throw second;
      });
      manager.beginTransaction().add(writers.get(0));
      manager.beginTransaction().add(writers.get(1));
      manager.beginTransaction().add(writers.get(2));
      final var failure = assertThrows(TransactionCommitException.class, manager::close);
      assertEquals(2, failuresInOrder.size());
      assertSame(failuresInOrder.get(0), failure.getCause());
      assertEquals(Outcome.COMPENSATED, failure.getOutcome());
      assertEquals(0, failure.getFailedParticipantIndex());
      assertEquals(1, failure.getSuppressed().length);
      final var secondary = assertInstanceOf(TransactionCommitException.class, failure.getSuppressed()[0]);
      assertSame(failuresInOrder.get(1), secondary.getCause());
      assertEquals(Outcome.COMPENSATED, secondary.getOutcome());
      assertEquals(0, secondary.getFailedParticipantIndex());
      assertDoesNotThrow(manager::close);
      assertEquals(2, failuresInOrder.size());
    }
    assertReopenedHeads(path, 0, 1, 0);
  }

  @Test
  void fatalCommitFailureIsUnwrappedAndDoesNotReplay(@TempDir final Path root) {
    final Path path = root.resolve("db");
    try (final var db = createDatabase(path, 3); final var manager = new TransactionManagerImpl()) {
      final var writers = pendingWriters(db, 3);
      final var fatal = new AssertionError("fatal veto");
      writers.get(1).addPreCommitHook(view -> {
        throw fatal;
      });
      final Transaction transaction =
          manager.beginTransaction().add(writers.get(0)).add(writers.get(1)).add(writers.get(2));
      assertSame(fatal, assertThrows(AssertionError.class, transaction::commit));
      assertEquals(1, fatal.getSuppressed().length);
      final var failure = assertInstanceOf(TransactionCommitException.class, fatal.getSuppressed()[0]);
      assertEquals(1, failure.getFailedParticipantIndex());
      assertEquals(Outcome.COMPENSATED, failure.getOutcome());
      assertSame(fatal, failure.getCause());
      assertEquals(0, failure.getSuppressed().length);
      for (final int i : new int[] {1, 2}) {
        final var writer = writers.get(i);
        writer.moveToDocumentRoot();
        assertFalse(writer.moveToFirstChild());
      }
      assertDoesNotThrow(transaction::close);
      assertDoesNotThrow(manager::close);
    }
    assertReopenedHeads(path, 0, 0, 0);
  }

  @Test
  void fatalCleanupFailureIsUnwrappedAndRetainsVeto(@TempDir final Path root) {
    final Path path = root.resolve("db");
    try (final var db = createDatabase(path, 4); final var manager = new TransactionManagerImpl()) {
      final var writers = pendingWriters(db, 4);
      final var cause = new IllegalStateException("veto");
      final var fatal = new AssertionError("fatal rollback");
      final var later = mock(JsonNodeTrx.class, delegatesTo(writers.get(2)));
      doThrow(fatal).when(later).rollback();
      veto(writers.get(1), cause);
      final Transaction transaction =
          manager.beginTransaction().add(writers.get(0)).add(writers.get(1)).add(later).add(writers.get(3));
      assertSame(fatal, assertThrows(AssertionError.class, transaction::commit));
      final var failure = assertInstanceOf(TransactionCommitException.class, fatal.getSuppressed()[0]);
      assertEquals(1, failure.getFailedParticipantIndex());
      assertEquals(Outcome.INCOMPLETE, failure.getOutcome());
      assertSame(cause, failure.getCause());
      assertTrue(fatal.getSuppressed()[1].getMessage().contains("2"));
      assertTrue(fatal.getSuppressed()[1].getMessage().contains("rollback"));
      writers.get(3).moveToDocumentRoot();
      assertFalse(writers.get(3).moveToFirstChild());
      assertDoesNotThrow(manager::close);
      assertDoesNotThrow(transaction::close);
      verify(later).rollback();
      writers.get(2).rollback();
    }
    assertReopenedHeads(path, 0, 0, 0, 0);
  }

  @Test
  void managerDoesNotSuppressAnErrorOntoItself(@TempDir final Path root) {
    final Path path = root.resolve("db");
    try (final var db = createDatabase(path, 3); final var manager = new TransactionManagerImpl()) {
      final var writers = pendingWriters(db, 3);
      final var fatal = new AssertionError("shared fatal failure");
      for (final int i : new int[] {0, 2}) {
        final var writer = writers.get(i);
        writer.addPreCommitHook(view -> {
          throw fatal;
        });
        manager.beginTransaction().add(writer);
      }
      manager.beginTransaction().add(writers.get(1));
      assertSame(fatal, assertThrows(AssertionError.class, manager::close));
      assertDoesNotThrow(manager::close);
    }
    assertReopenedHeads(path, 0, 1, 0);
  }

  @Test
  void preparationFailureLeavesTheFacadePending() {
    try (final var manager = new TransactionManagerImpl()) {
      final var writer = mock(JsonNodeTrx.class);
      final var cause = new IllegalStateException("cannot read head");
      doThrow(cause).when(writer).getRevisionNumber();
      final Transaction transaction = manager.beginTransaction().add(writer);
      assertSame(cause, assertThrows(IllegalStateException.class, transaction::commit));
      assertDoesNotThrow(transaction::close);
      assertDoesNotThrow(manager::close);
      verify(writer).getRevisionNumber();
      verify(writer, never()).commit();
      verify(writer).rollback();
    }
  }

  @Test
  void preparationFailureLeavesEveryParticipantEnlistedAndUncommitted(@TempDir final Path root) {
    final Path path = root.resolve("db");
    final var manager = new TransactionManagerImpl();
    try (final var db = createDatabase(path, 2)) {
      final var writers = pendingWriters(db, 2);
      final var cause = new IllegalStateException("Transaction is already closed.");
      final var unreadable = mock(JsonNodeTrx.class, delegatesTo(writers.get(1)));
      doThrow(cause).when(unreadable).getRevisionNumber();
      final Transaction transaction = manager.beginTransaction().add(writers.get(0)).add(unreadable);
      assertSame(cause, assertThrows(IllegalStateException.class, transaction::commit));
      verify(unreadable, never()).commit();
      // Still registered, so shutdown attempts the pending transaction again and refuses again.
      assertSame(cause, assertThrows(IllegalStateException.class, manager::close));
      verify(unreadable, never()).commit();
      for (final var writer : writers) {
        writer.moveToDocumentRoot();
        assertTrue(writer.moveToFirstChild());
        assertTrue(writer.isArray());
      }
      writers.forEach(JsonNodeTrx::rollback);
    }
    assertReopenedHeads(path, 0, 0);
  }

  @Test
  void rollbackOnlyRefusalPrecedesPublication(@TempDir final Path root) {
    final Path path = root.resolve("db");
    try (final var db = createDatabase(path, 1); final var manager = new TransactionManagerImpl()) {
      final var writer = pendingWriters(db, 1).getFirst();
      writer.markRollbackOnly(new IllegalStateException("atomic mutation failed"));
      final Transaction transaction = manager.beginTransaction().add(writer);
      final var failure = assertThrows(TransactionCommitException.class, transaction::commit);
      assertInstanceOf(SirixUsageException.class, failure.getCause());
      assertEquals(Outcome.COMPENSATED, failure.getOutcome());
      assertEquals(0, failure.getFailedParticipantIndex());
      assertEquals(0, failure.getSuppressed().length);
      writer.moveToDocumentRoot();
      assertFalse(writer.moveToFirstChild());
      assertDoesNotThrow(manager::close);
    }
    assertReopenedHeads(path, 0);
  }

  /**
   * An abort never turns into a commit, so an idle participant publishes no empty revision
   * (JAPI-107).
   */
  @Test
  void managerCloseCommitsNoParticipantOfAnAbortedFacade(@TempDir final Path root) {
    final Path path = root.resolve("db");
    try (final var db = createDatabase(path, 3); final var manager = new TransactionManagerImpl()) {
      final var writers = pendingWriters(db, 2);
      final var idle = db.beginResourceSession(resource(2)).beginNodeTrx();
      final var failing = failingRollback(writers.get(0), new IllegalStateException("rollback failed"));
      final Transaction aborted = manager.beginTransaction().add(failing).add(idle);
      manager.beginTransaction().add(writers.get(1));
      assertThrows(RuntimeException.class, aborted::rollback);
      assertDoesNotThrow(manager::close);
      assertDoesNotThrow(manager::close);
      assertDoesNotThrow(aborted::close);
      verify(failing).rollback();
      verify(failing, never()).commit();
      writers.get(0).rollback();
    }
    // The independent pending facade keeps commit-on-close; the aborted one publishes nothing.
    assertReopenedHeads(path, 0, 1, 0);
  }

  @ParameterizedTest(name = "rollback fails at participant {0}")
  @ValueSource(ints = {0, 1, 2})
  void rollbackContinuesPastAFailingParticipant(final int failed, @TempDir final Path root) {
    final Path path = root.resolve("db");
    try (final var db = createDatabase(path, 3); final var manager = new TransactionManagerImpl()) {
      final var writers = pendingWriters(db, 3);
      final var cause = new IllegalStateException("rollback failed");
      final var failing = failingRollback(writers.get(failed), cause);
      final Transaction transaction = manager.beginTransaction();
      for (int i = 0; i < 3; i++) {
        transaction.add(i == failed
            ? failing
            : writers.get(i));
      }
      final var failure = assertThrows(SirixException.class, transaction::rollback);
      assertCleanup(failure, failed, "rollback", cause);
      assertEquals(0, failure.getSuppressed().length);
      for (int i = 0; i < 3; i++) {
        assertEquals(i == failed, hasPendingChange(writers.get(i)), resource(i));
      }
      assertDoesNotThrow(transaction::close);
      assertDoesNotThrow(manager::close);
      verify(failing).rollback();
      verify(failing, never()).commit();
      writers.get(failed).rollback();
    }
    assertReopenedHeads(path, 0, 0, 0);
  }

  @ParameterizedTest(name = "participant {0} is closed")
  @ValueSource(ints = {0, 1, 2})
  void closeRollsBackTheSiblingsOfAClosedParticipant(final int closed, @TempDir final Path root) {
    final Path path = root.resolve("db");
    try (final var db = createDatabase(path, 3); final var manager = new TransactionManagerImpl()) {
      final var writers = pendingWriters(db, 3);
      final Transaction transaction = manager.beginTransaction();
      writers.forEach(transaction::add);
      closeClean(writers.get(closed));
      final var failure = assertThrows(SirixException.class, transaction::close);
      assertCleanup(failure, closed, "rollback", failure.getCause());
      assertInstanceOf(IllegalStateException.class, failure.getCause());
      assertEquals(0, failure.getSuppressed().length);
      for (int i = 0; i < 3; i++) {
        if (i != closed) {
          assertFalse(hasPendingChange(writers.get(i)), resource(i));
        }
      }
      assertDoesNotThrow(transaction::close);
      assertDoesNotThrow(manager::close);
      assertDoesNotThrow(manager::close);
    }
    assertReopenedHeads(path, 0, 0, 0);
  }

  /**
   * Reading the pre-commit heads precedes the first participant commit, so a closed participant is
   * reported there and never as a callback refusal: no sibling commits and the facade stays pending,
   * which keeps manager shutdown refusing it.
   */
  @ParameterizedTest(name = "commit refuses closed participant {0}")
  @ValueSource(ints = {0, 1, 2})
  void commitRefusesAClosedParticipantAndLeavesTheFacadePending(final int closed, @TempDir final Path root) {
    final Path path = root.resolve("db");
    try (final var db = createDatabase(path, 3); final var manager = new TransactionManagerImpl()) {
      final var writers = pendingWriters(db, 3);
      final Transaction transaction = manager.beginTransaction();
      writers.forEach(transaction::add);
      closeClean(writers.get(closed));
      final var refusal = assertThrows(IllegalStateException.class, transaction::commit);
      assertTrue(refusal.getMessage().contains("closed"), refusal.getMessage());
      assertFalse(refusal.getMessage().contains("callback"), refusal.getMessage());
      // Still registered, so shutdown attempts the pending transaction again and refuses again.
      assertThrows(IllegalStateException.class, manager::close);
      for (int i = 0; i < 3; i++) {
        if (i != closed) {
          assertTrue(hasPendingChange(writers.get(i)), resource(i));
        }
      }
      // The abort outside any callback still reaches every sibling and ends the facade.
      assertThrows(SirixException.class, transaction::rollback);
      assertDoesNotThrow(manager::close);
    }
    assertReopenedHeads(path, 0, 0, 0);
  }

  @Test
  void rollbackRetainsEveryLaterFailure(@TempDir final Path root) {
    final Path path = root.resolve("db");
    try (final var db = createDatabase(path, 4); final var manager = new TransactionManagerImpl()) {
      final var writers = pendingWriters(db, 4);
      // The same instance may fail two participants; each report still names its own.
      final var shared = new IllegalStateException("shared failure");
      final var other = new IllegalStateException("other failure");
      final Transaction transaction = manager.beginTransaction()
                                             .add(failingRollback(writers.get(0), shared))
                                             .add(failingRollback(writers.get(1), other))
                                             .add(writers.get(2))
                                             .add(failingRollback(writers.get(3), shared));
      final var failure = assertThrows(SirixException.class, transaction::rollback);
      assertCleanup(failure, 0, "rollback", shared);
      assertEquals(2, failure.getSuppressed().length);
      assertCleanup(failure.getSuppressed()[0], 1, "rollback", other);
      assertCleanup(failure.getSuppressed()[1], 3, "rollback", shared);
      assertFalse(hasPendingChange(writers.get(2)));
      assertDoesNotThrow(manager::close);
      writers.forEach(JsonNodeTrx::rollback);
    }
    assertReopenedHeads(path, 0, 0, 0, 0);
  }

  @Test
  void fatalFirstRollbackFailureIsUnwrapped(@TempDir final Path root) {
    final Path path = root.resolve("db");
    try (final var db = createDatabase(path, 3); final var manager = new TransactionManagerImpl()) {
      final var writers = pendingWriters(db, 3);
      final var fatal = new AssertionError("fatal rollback");
      final var later = new IllegalStateException("rollback failed");
      final Transaction transaction = manager.beginTransaction()
                                             .add(failingRollback(writers.get(0), fatal))
                                             .add(failingRollback(writers.get(1), later))
                                             .add(writers.get(2));
      assertSame(fatal, assertThrows(AssertionError.class, transaction::rollback));
      assertEquals(1, fatal.getSuppressed().length);
      final var report = fatal.getSuppressed()[0];
      assertCleanup(report, 0, "rollback", fatal);
      assertEquals(1, report.getSuppressed().length);
      assertCleanup(report.getSuppressed()[0], 1, "rollback", later);
      assertFalse(hasPendingChange(writers.get(2)));
      assertDoesNotThrow(transaction::close);
      assertDoesNotThrow(manager::close);
      writers.forEach(JsonNodeTrx::rollback);
    }
    assertReopenedHeads(path, 0, 0, 0);
  }

  @Test
  void fatalLaterRollbackFailureIsUnwrappedAndRetainsTheFirst(@TempDir final Path root) {
    final Path path = root.resolve("db");
    try (final var db = createDatabase(path, 3); final var manager = new TransactionManagerImpl()) {
      final var writers = pendingWriters(db, 3);
      final var first = new IllegalStateException("rollback failed");
      final var fatal = new AssertionError("fatal rollback");
      final Transaction transaction = manager.beginTransaction()
                                             .add(failingRollback(writers.get(0), first))
                                             .add(failingRollback(writers.get(1), fatal))
                                             .add(writers.get(2));
      assertSame(fatal, assertThrows(AssertionError.class, transaction::rollback));
      assertCleanup(fatal.getSuppressed()[0], 0, "rollback", first);
      assertTrue(fatal.getSuppressed()[1].getMessage().contains("1"));
      assertTrue(fatal.getSuppressed()[1].getMessage().contains("rollback"));
      assertFalse(hasPendingChange(writers.get(2)));
      assertDoesNotThrow(manager::close);
      writers.forEach(JsonNodeTrx::rollback);
    }
    assertReopenedHeads(path, 0, 0, 0);
  }

  /** A closed participant neither hides a sibling's callback refusal nor counts as one. */
  @Test
  void callbackRefusalBehindAClosedParticipantLeavesTheFacadePending(@TempDir final Path root) {
    final Path path = root.resolve("db");
    try (final var db = createDatabase(path, 3); final var manager = new TransactionManagerImpl()) {
      final var writers = pendingWriters(db, 3);
      final Transaction transaction = manager.beginTransaction();
      writers.forEach(transaction::add);
      closeClean(writers.get(0));
      final List<IllegalStateException> refusals = new ArrayList<>();
      writers.get(1)
             .addPreCommitHook(view -> refusals.add(assertThrows(IllegalStateException.class, transaction::rollback)));
      writers.get(1).commit();
      assertEquals(1, refusals.size());
      assertTrue(refusals.getFirst().getMessage().contains("callback"));
      assertTrue(hasPendingChange(writers.get(2)));
      // Still pending: the abort outside the callback reaches the last participant.
      final var failure = assertThrows(SirixException.class, transaction::rollback);
      assertCleanup(failure, 0, "rollback", failure.getCause());
      assertInstanceOf(IllegalStateException.class, failure.getCause());
      assertFalse(hasPendingChange(writers.get(2)));
      assertDoesNotThrow(manager::close);
    }
    assertReopenedHeads(path, 0, 1, 0);
  }

  @Test
  void rollbackOfEveryParticipantReturnsTheSameTransaction(@TempDir final Path root) {
    final Path path = root.resolve("db");
    try (final var db = createDatabase(path, 2); final var manager = new TransactionManagerImpl()) {
      final var writers = pendingWriters(db, 2);
      final Transaction transaction = manager.beginTransaction();
      writers.forEach(transaction::add);
      assertSame(transaction, transaction.rollback());
      writers.forEach(writer -> assertFalse(hasPendingChange(writer)));
      assertDoesNotThrow(manager::close);
    }
    assertReopenedHeads(path, 0, 0);
  }

  @Test
  void exceptionRequiresAnIndexOutcomeAndCause() {
    final var cause = new IllegalStateException("veto");
    assertThrows(IllegalArgumentException.class, () -> new TransactionCommitException(-1, Outcome.UNKNOWN, cause));
    assertThrows(NullPointerException.class, () -> new TransactionCommitException(0, null, cause));
    assertThrows(NullPointerException.class, () -> new TransactionCommitException(0, Outcome.UNKNOWN, null));
  }

  private static TransactionCommitException assertFailure(final Transaction transaction, final int failed,
      final Outcome outcome, final Throwable cause) {
    final var failure = assertThrows(TransactionCommitException.class, transaction::commit);
    assertEquals(failed, failure.getFailedParticipantIndex());
    assertEquals(outcome, failure.getOutcome());
    assertSame(cause, failure.getCause());
    return failure;
  }

  private static void assertCleanup(final Throwable failure, final int participant, final String operation,
      final Throwable cause) {
    assertInstanceOf(SirixException.class, failure);
    assertTrue(failure.getMessage().contains(Integer.toString(participant)));
    assertTrue(failure.getMessage().contains(operation));
    assertSame(cause, failure.getCause());
  }

  private static JsonNodeTrx failingRollback(final JsonNodeTrx writer, final Throwable failure) {
    final var failing = mock(JsonNodeTrx.class, delegatesTo(writer));
    doThrow(failure).when(failing).rollback();
    return failing;
  }

  private static void closeClean(final JsonNodeTrx writer) {
    writer.rollback();
    writer.close();
  }

  private static boolean hasPendingChange(final JsonNodeTrx writer) {
    writer.moveToDocumentRoot();
    return writer.moveToFirstChild();
  }

  private static void veto(final JsonNodeTrx writer, final RuntimeException cause) {
    writer.addPreCommitHook(view -> {
      throw cause;
    });
  }

  private static Database<JsonResourceSession> createDatabase(final Path path, final int count) {
    Databases.createJsonDatabase(new DatabaseConfiguration(path));
    final var database = Databases.openJsonDatabase(path);
    for (int i = 0; i < count; i++) {
      database.createResource(
          ResourceConfiguration.newBuilder(resource(i)).storageType(StorageType.FILE_CHANNEL).build());
    }
    return database;
  }

  private static List<JsonNodeTrx> pendingWriters(final Database<JsonResourceSession> database, final int count) {
    final List<JsonNodeTrx> writers = new ArrayList<>(count);
    for (int i = 0; i < count; i++) {
      final var writer = database.beginResourceSession(resource(i)).beginNodeTrx();
      writer.insertArrayAsFirstChild();
      writers.add(writer);
    }
    return writers;
  }

  private static String resource(final int index) {
    return "participant-" + index;
  }

  private static void assertReopenedHeads(final Path path, final int... heads) {
    Databases.clearGlobalCaches();
    try (final var db = Databases.openJsonDatabase(path)) {
      for (int i = 0; i < heads.length; i++) {
        try (final var session = db.beginResourceSession(resource(i));
            final var reader = session.beginNodeReadOnlyTrx()) {
          assertEquals(heads[i], reader.getRevisionNumber(), resource(i));
          if (heads[i] == 0) {
            assertFalse(reader.moveToFirstChild(), resource(i));
          } else {
            assertTrue(reader.moveToFirstChild(), resource(i));
            assertFalse(reader.moveToFirstChild(), resource(i));
          }
        }
      }
    }
  }
}
