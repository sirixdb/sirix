package io.sirix.property;

import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.TransactionManagerImpl;
import io.sirix.api.Database;
import io.sirix.api.Transaction;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.exception.SirixException;
import io.sirix.exception.TransactionCommitException;
import io.sirix.exception.TransactionCommitException.Outcome;
import io.sirix.io.StorageType;
import net.jqwik.api.ForAll;
import net.jqwik.api.Property;
import net.jqwik.api.constraints.IntRange;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.AdditionalAnswers.delegatesTo;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;

/** JAPI-108: generated participant counts and failure positions over the sequential coordinator. */
final class TransactionCompensationPropertyTest {
  @Property(tries = 30)
  void compensationRestoresEveryHeadAndReportsFailure(@ForAll @IntRange(min = 1, max = 5) final int count,
      @ForAll @IntRange(min = 0, max = 19) final int position) throws IOException {
    final int failed = position % count;
    final Path root = Files.createTempDirectory("sirix-facade-");
    final Path path = root.resolve("db");
    final int[] heads = new int[count];
    try {
      try (final var db = createDatabase(path, count); final var manager = new TransactionManagerImpl()) {
        final Transaction transaction = manager.beginTransaction();
        final var cause = new IllegalStateException("veto");
        for (int i = 0; i < count; i++) {
          final var writer = db.beginResourceSession(resource(i)).beginNodeTrx();
          writer.insertArrayAsFirstChild();
          if (i % 2 == 0) {
            writer.commit();
            heads[i] = 1;
            writer.moveToDocumentRoot();
            assertTrue(writer.moveToFirstChild());
            writer.insertNumberValueAsFirstChild(i);
          }
          if (i == failed) {
            veto(writer, cause);
          }
          transaction.add(writer);
        }
        final var failure = assertFailure(transaction, failed, Outcome.COMPENSATED, cause);
        assertEquals(0, failure.getSuppressed().length);
        assertDoesNotThrow(transaction::close);
      }
      assertReopenedHeads(path, heads);
    } finally {
      Databases.removeDatabase(path);
      Files.delete(root);
    }
  }

  enum RollbackFault {
    REFUSED, FATAL, CLOSED
  }

  /**
   * Every subset of failing participants, the empty one included: the abort is reported, complete and
   * final.
   */
  @Property(tries = 60)
  void rollbackReachesEveryParticipantAndNeverCommits(@ForAll @IntRange(min = 1, max = 5) final int count,
      @ForAll @IntRange(min = 0, max = 31) final int failingMask, @ForAll final RollbackFault fault)
      throws IOException {
    final Path root = Files.createTempDirectory("sirix-facade-");
    final Path path = root.resolve("db");
    final int[] heads = new int[count];
    final Throwable[] causes = new Throwable[count];
    try {
      try (final var db = createDatabase(path, count); final var manager = new TransactionManagerImpl()) {
        final Transaction transaction = manager.beginTransaction();
        final JsonNodeTrx[] writers = new JsonNodeTrx[count];
        for (int i = 0; i < count; i++) {
          // Three shapes: a pending change on revision 1, a pending change on revision 0, and idle.
          final var writer = db.beginResourceSession(resource(i)).beginNodeTrx();
          writers[i] = writer;
          if (i % 3 != 2) {
            writer.insertArrayAsFirstChild();
          }
          if (i % 3 == 0) {
            writer.commit();
            heads[i] = 1;
            writer.moveToDocumentRoot();
            assertTrue(writer.moveToFirstChild());
            writer.insertNumberValueAsFirstChild(i);
          }
          transaction.add((failingMask >> i & 1) == 0
              ? writer
              : failing(writer, fault, i, causes));
        }
        assertRollbackReport(transaction, fault, causes, failingMask & (1 << count) - 1);
        for (int i = 0; i < count; i++) {
          final boolean failed = (failingMask >> i & 1) != 0;
          if (!failed) {
            assertNothingPending(writers[i], heads[i]);
          }
        }
        assertDoesNotThrow(transaction::close);
        assertDoesNotThrow(manager::close);
        assertDoesNotThrow(manager::close);
        for (final var writer : writers) {
          if (!writer.isClosed()) {
            writer.rollback();
          }
        }
      }
      assertReopenedHeads(path, heads);
    } finally {
      Databases.removeDatabase(path);
      Files.delete(root);
    }
  }

  private static JsonNodeTrx failing(final JsonNodeTrx writer, final RollbackFault fault, final int index,
      final Throwable[] causes) {
    if (fault == RollbackFault.CLOSED) {
      writer.rollback();
      writer.close();
      return writer;
    }
    causes[index] = fault == RollbackFault.FATAL
        ? new AssertionError("fatal " + index)
        : new IllegalStateException("refused " + index);
    final var failing = mock(JsonNodeTrx.class, delegatesTo(writer));
    doThrow(causes[index]).when(failing).rollback();
    return failing;
  }

  private static void assertRollbackReport(final Transaction transaction, final RollbackFault fault,
      final Throwable[] causes, final int failing) {
    if (failing == 0) {
      assertSame(transaction, transaction.rollback());
      return;
    }
    final int first = Integer.numberOfTrailingZeros(failing);
    final Throwable report;
    if (fault == RollbackFault.FATAL) {
      final var fatal = assertThrows(AssertionError.class, transaction::rollback);
      assertSame(causes[first], fatal);
      assertEquals(1, fatal.getSuppressed().length);
      report = fatal.getSuppressed()[0];
    } else {
      report = assertThrows(SirixException.class, transaction::rollback);
    }
    assertParticipant(report, first, causes[first]);
    int next = 0;
    for (int rest = failing & failing - 1; rest != 0; rest &= rest - 1) {
      final int participant = Integer.numberOfTrailingZeros(rest);
      assertParticipant(report.getSuppressed()[next++], participant, causes[participant]);
    }
    assertEquals(next, report.getSuppressed().length);
  }

  private static void assertParticipant(final Throwable report, final int participant, final Throwable cause) {
    assertTrue(report.getMessage().contains(Integer.toString(participant)), report.getMessage());
    assertTrue(report.getMessage().contains("rollback"), report.getMessage());
    if (cause == null) {
      assertInstanceOf(IllegalStateException.class, report.getCause());
    } else {
      assertSame(cause, report.getCause());
    }
  }

  private static void assertNothingPending(final JsonNodeTrx writer, final int head) {
    writer.moveToDocumentRoot();
    if (head == 1) {
      assertTrue(writer.moveToFirstChild());
    }
    assertFalse(writer.moveToFirstChild());
  }

  private static TransactionCommitException assertFailure(final Transaction transaction, final int failed,
      final Outcome outcome, final Throwable cause) {
    final var failure = assertThrows(TransactionCommitException.class, transaction::commit);
    assertEquals(failed, failure.getFailedParticipantIndex());
    assertEquals(outcome, failure.getOutcome());
    assertSame(cause, failure.getCause());
    return failure;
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
