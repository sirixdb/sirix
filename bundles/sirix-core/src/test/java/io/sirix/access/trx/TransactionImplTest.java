package io.sirix.access.trx;

import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.Transaction;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.exception.TransactionCommitException;
import io.sirix.exception.TransactionCommitException.Outcome;
import io.sirix.io.StorageType;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.nio.file.Path;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;

/** JAPI-108 internal compensation with synchronous KEEP_OPEN writers. */
final class TransactionImplTest {
  @Test
  void withoutFailureEveryParticipantCommits(@TempDir final Path root) {
    final Path path = root.resolve("database");
    Databases.createJsonDatabase(new DatabaseConfiguration(path));
    try (final var database = Databases.openJsonDatabase(path)) {
      for (final String name : List.of("first", "second", "third")) {
        database.createResource(ResourceConfiguration.newBuilder(name).storageType(StorageType.FILE_CHANNEL).build());
      }
      try (final var first = database.beginResourceSession("first");
          final var second = database.beginResourceSession("second");
          final var third = database.beginResourceSession("third");
          final var a = first.beginNodeTrx();
          final var b = second.beginNodeTrx();
          final var c = third.beginNodeTrx();
          final var manager = new TransactionManagerImpl()) {
        a.insertArrayAsFirstChild();
        a.commit();
        a.moveToDocumentRoot();
        assertTrue(a.moveToFirstChild());
        a.insertNumberValueAsFirstChild(1);
        b.insertArrayAsFirstChild();
        c.insertArrayAsFirstChild();
        final Transaction transaction = manager.beginTransaction().add(a).add(b).add(c);
        assertSame(transaction, transaction.commit());
      }
    }
    Databases.clearGlobalCaches();
    try (final var database = Databases.openJsonDatabase(path);
        final var first = database.beginResourceSession("first");
        final var second = database.beginResourceSession("second");
        final var third = database.beginResourceSession("third");
        final var reader = first.beginNodeReadOnlyTrx()) {
      assertEquals(2, reader.getRevisionNumber());
      assertTrue(reader.moveToFirstChild());
      assertTrue(reader.moveToFirstChild());
      assertEquals(1, second.getMostRecentRevisionNumber());
      assertEquals(1, third.getMostRecentRevisionNumber());
    }
  }

  @ParameterizedTest(name = "veto at participant {0}")
  @ValueSource(ints = {3, 2, 1})
  void vetoRestoresEveryResourceToItsOwnHead(final int veto, @TempDir final Path root) {
    final Path path = root.resolve("database");
    Databases.createJsonDatabase(new DatabaseConfiguration(path));
    try (final var database = Databases.openJsonDatabase(path)) {
      for (final String name : List.of("first", "second", "third")) {
        database.createResource(ResourceConfiguration.newBuilder(name).storageType(StorageType.FILE_CHANNEL).build());
      }
      try (final var first = database.beginResourceSession("first");
          final var second = database.beginResourceSession("second");
          final var third = database.beginResourceSession("third");
          final var a = first.beginNodeTrx();
          final var b = second.beginNodeTrx();
          final var c = third.beginNodeTrx();
          final var manager = new TransactionManagerImpl()) {
        a.insertArrayAsFirstChild();
        a.commit();
        a.moveToDocumentRoot();
        assertTrue(a.moveToFirstChild());
        a.insertNumberValueAsFirstChild(1);
        b.insertArrayAsFirstChild();
        c.insertArrayAsFirstChild();
        final List<JsonNodeTrx> writers = List.of(a, b, c);
        final var cause = new IllegalStateException("veto");
        writers.get(veto - 1).addPreCommitHook(view -> {
          throw cause;
        });
        final Transaction transaction = manager.beginTransaction().add(a).add(b).add(c);
        final var failure = assertThrows(TransactionCommitException.class, transaction::commit);
        assertSame(cause, failure.getCause());
        assertEquals(veto - 1, failure.getFailedParticipantIndex());
        assertEquals(Outcome.COMPENSATED, failure.getOutcome());
        assertEquals(0, failure.getSuppressed().length);
        assertEquals(1, first.getMostRecentRevisionNumber());
        assertEquals(0, second.getMostRecentRevisionNumber());
        assertEquals(0, third.getMostRecentRevisionNumber());
        for (int i = veto - 1; i < writers.size(); i++) {
          final var writer = writers.get(i);
          writer.moveToDocumentRoot();
          if (i == 0) {
            assertTrue(writer.moveToFirstChild());
          }
          assertFalse(writer.moveToFirstChild(), "pending change on participant " + (i + 1));
        }
      }
    }
    Databases.clearGlobalCaches();
    try (final var database = Databases.openJsonDatabase(path);
        final var first = database.beginResourceSession("first");
        final var second = database.beginResourceSession("second");
        final var third = database.beginResourceSession("third");
        final var reader = first.beginNodeReadOnlyTrx()) {
      assertEquals(1, reader.getRevisionNumber());
      assertTrue(reader.moveToFirstChild());
      assertFalse(reader.moveToFirstChild());
      assertEquals(0, second.getMostRecentRevisionNumber());
      assertEquals(0, third.getMostRecentRevisionNumber());
    }
  }
}
